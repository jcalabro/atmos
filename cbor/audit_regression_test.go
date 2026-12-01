package cbor

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// Bug 1: ReadUvarint must reject 10-byte varints whose 10th byte overflows uint64 (b > 1).
func TestReadUvarint_10thByteOverflow(t *testing.T) {
	t.Parallel()
	// 9 continuation bytes + 0x02 at shift 63 overflows uint64 (2 << 63 == 0).
	overflow := []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02}
	_, _, err := ReadUvarint(overflow)
	require.Error(t, err, "10th byte > 1 overflows uint64 and must be rejected")

	// 0x7f at shift 63 also overflows uint64.
	overflowMax := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f}
	_, _, err = ReadUvarint(overflowMax)
	require.Error(t, err)

	// MaxUint64 (10th byte == 0x01) must still succeed.
	maxU64 := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}
	v, n, err := ReadUvarint(maxU64)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), v)
	require.Equal(t, 10, n)
}

// Bug 2: ParseCIDString must reject non-canonical base32 (embedded \r/\n and
// non-zero trailing padding bits in the final base32 character).
func TestParseCIDString_RejectsNonCanonicalBase32(t *testing.T) {
	t.Parallel()
	cid := ComputeCID(CodecDagCBOR, []byte("canonical-test"))
	s := cid.String()

	// Embedded newline / carriage return (Go's encoding/base32 silently ignores them).
	withLF := s[:10] + "\n" + s[10:]
	_, err := ParseCIDString(withLF)
	require.Error(t, err, "CID string with embedded LF must be rejected")

	withCRLF := s[:10] + "\r\n" + s[10:]
	_, err = ParseCIDString(withCRLF)
	require.Error(t, err, "CID string with embedded CRLF must be rejected")

	// Non-zero trailing padding bits: 36 bytes = 288 bits, 58 base32 chars = 290 bits,
	// so the last char's bottom 2 bits MUST be 0. Flipping them produces a distinct
	// string that base32.NoPadding would decode to the exact same 36 bytes.
	const alphabet = "abcdefghijklmnopqrstuvwxyz234567"
	lastChar := s[len(s)-1]
	idx := bytes.IndexByte([]byte(alphabet), lastChar)
	require.GreaterOrEqual(t, idx, 0)
	// Toggle bit 0 of the 5-bit symbol (one of the 2 unused trailing bits).
	malleated := s[:len(s)-1] + string(alphabet[idx^1])
	require.NotEqual(t, s, malleated)
	_, err = ParseCIDString(malleated)
	require.Error(t, err, "CID string with non-zero trailing base32 bits must be rejected")
}

// Bug 3: Decoder.ReadValue (streaming) must not allocate MaxSize bytes up front
// when a tiny truncated header declares a large byte string, text string, map key, or CID.
func TestUnmarshalReader_HugePayloadHeader_NoAmplification(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		data []byte
	}{
		{"byte string 1MiB", []byte{0x5a, 0x00, 0x10, 0x00, 0x00}},
		{"text string 1MiB", []byte{0x7a, 0x00, 0x10, 0x00, 0x00}},
		{"map key 1MiB", []byte{0xa1, 0x7a, 0x00, 0x10, 0x00, 0x00}},
		{"CID link 1MiB", []byte{0xd8, 0x2a, 0x5a, 0x00, 0x10, 0x00, 0x00}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var err error
			got := allocBytes(func() {
				_, err = UnmarshalReader(bytes.NewReader(tc.data))
			})
			require.Error(t, err)
			require.Less(t, got, uint64(64<<10), "reader allocated %d bytes for a %d-byte truncated input", got, len(tc.data))
		})
	}
}

// Bug 4: Passing negative pos to decode helpers must return an error (or false for IsNull),
// never panic with an out-of-bounds slice index.
func TestDecodeHelpers_NegativePos_NoPanic(t *testing.T) {
	t.Parallel()
	data := []byte{0xa1, 0x61, 'a', 0x01}

	_, _, _, err := ReadHeader(data, -1)
	require.Error(t, err)
	_, _, err = ReadMapHeader(data, -1)
	require.Error(t, err)
	_, _, err = ReadArrayHeader(data, -1)
	require.Error(t, err)
	_, _, err = ReadText(data, -1)
	require.Error(t, err)
	_, _, _, err = ReadTextKey(data, -1)
	require.Error(t, err)
	_, _, err = ReadBytes(data, -1)
	require.Error(t, err)
	_, _, err = ReadBytesNoCopy(data, -1)
	require.Error(t, err)
	_, _, err = ReadUint(data, -1)
	require.Error(t, err)
	_, _, err = ReadInt(data, -1)
	require.Error(t, err)
	_, _, err = ReadBool(data, -1)
	require.Error(t, err)
	_, _, err = ReadFloat64(data, -1)
	require.Error(t, err)
	_, _, err = ReadCIDLink(data, -1)
	require.Error(t, err)
	_, err = ReadNull(data, -1)
	require.Error(t, err)
	require.False(t, IsNull(data, -1))
	_, err = SkipValue(data, -1)
	require.Error(t, err)
	_, err = PeekTypeAt(data, -1)
	require.Error(t, err)
}

// Bug 5: Unmarshal must not panic from int(val) sign-wrap when MaxSize is raised
// and an input declares a uint64 length > math.MaxInt.
//
//nolint:paralleltest // mutates package-global MaxSize
func TestUnmarshal_Uint64LengthOverflow_NoPanic(t *testing.T) {
	orig := MaxSize
	MaxSize = math.MaxUint64
	t.Cleanup(func() { MaxSize = orig })

	cases := []struct {
		name string
		data []byte
	}{
		{"bytes MaxUint64", []byte{0x5b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
		{"text MaxUint64", []byte{0x7b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
		{"map key MaxUint64", []byte{0xa1, 0x7b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
		{"CID link MaxUint64", []byte{0xd8, 0x2a, 0x5b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Unmarshal(tc.data)
			require.Error(t, err)
		})
	}
}

// Bug 6: Encoder.WriteSortedMap must reject duplicate keys rather than emitting invalid DAG-CBOR.
func TestEncoder_WriteSortedMap_RejectsDuplicateKeys(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	err := enc.WriteSortedMap([]MapPair{
		{Key: "a", Value: int64(1)},
		{Key: "a", Value: int64(2)},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "duplicate")
}

// Bug 7: Marshal and Encoder.WriteLink must reject undefined (zero) CIDs.
func TestMarshalAndEncoder_RejectUndefinedCID(t *testing.T) {
	t.Parallel()
	var zero CID

	_, err := Marshal(zero)
	require.Error(t, err)

	var buf bytes.Buffer
	err = NewEncoder(&buf).WriteLink(zero)
	require.Error(t, err)
}

// Bug 8: PeekJSONType must handle JSON escape sequences in both the "$type" key
// and its string value, and must not accept corrupted true/false/null literals.
func TestPeekJSONType_EscapesAndLiterals(t *testing.T) {
	t.Parallel()

	// Escaped value.
	typ, err := PeekJSONType([]byte(`{"$type":"app.bsky.feed.\u0070ost"}`))
	require.NoError(t, err)
	require.Equal(t, "app.bsky.feed.post", typ)

	// Escaped key.
	typ, err = PeekJSONType([]byte(`{"\u0024type":"app.bsky.feed.post"}`))
	require.NoError(t, err)
	require.Equal(t, "app.bsky.feed.post", typ)

	// Malformed 't' literal must not skip arbitrary bytes.
	_, err = PeekJSONType([]byte(`{"a":t","x":1,"$type":"foo"}`))
	require.Error(t, err)
}

// Bug 9: ReadJSONString must reject unescaped control characters (< 0x20) per RFC 8259.
func TestReadJSONString_RejectsUnescapedControlChars(t *testing.T) {
	t.Parallel()
	for _, input := range []string{
		"\"hello\nworld\"",
		"\"hello\tworld\"",
		"\"a\x00b\"",
		"\"a\\\"b\nc\"", // also on slow path (after an escape)
	} {
		_, _, err := ReadJSONString([]byte(input), 0)
		require.Error(t, err, "input %q should be rejected", input)
	}
}
