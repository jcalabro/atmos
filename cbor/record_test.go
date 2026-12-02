package cbor

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadUvarintMinimalReader(t *testing.T) {
	t.Parallel()

	t.Run("roundtrip boundaries", func(t *testing.T) {
		t.Parallel()
		values := []uint64{
			0, 1, 127, 128, 255, 16383, 16384,
			(1 << 21) - 1, 1 << 21,
			(1 << 28) - 1, 1 << 28,
			(1 << 63) - 1,
		}
		for _, want := range values {
			enc := AppendUvarint(nil, want)
			got, n, err := ReadUvarintMinimalReader(bytes.NewReader(enc))
			require.NoError(t, err)
			require.Equal(t, want, got)
			require.Equal(t, len(enc), n)
		}
	})

	t.Run("invalid encodings", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name string
			in   []byte
			want error
		}{
			{"empty", []byte{}, io.EOF},
			{"truncated continuation", []byte{0x80}, io.ErrUnexpectedEOF},
			{"overlong zero", []byte{0x80, 0x00}, errVarintNonMinimal},
			{"overlong one", []byte{0x81, 0x00}, errVarintNonMinimal},
			{"overlong 3 bytes", []byte{0x81, 0x80, 0x00}, errVarintNonMinimal},
			{"10 byte varint", []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01}, errVarintTooLong},
			{"9 continuation bytes", []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, errVarintTooLong},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, _, err := ReadUvarintMinimalReader(bytes.NewReader(tc.in))
				require.ErrorIs(t, err, tc.want)
			})
		}
	})

	t.Run("reader error propagated", func(t *testing.T) {
		t.Parallel()
		boom := errors.New("boom")
		_, _, err := ReadUvarintMinimalReader(errByteReader{err: boom})
		require.ErrorIs(t, err, boom)
	})
}

type errByteReader struct{ err error }

func (e errByteReader) ReadByte() (byte, error) { return 0, e.err }

func TestValidateATProtoRecord(t *testing.T) {
	t.Parallel()

	cid := ComputeCID(CodecDagCBOR, []byte{0xa0})
	validRec, err := Marshal(map[string]any{
		"$type": "org.example.post",
		"text":  "hello world",
		"count": int64(42),
		"neg":   int64(-7),
		"ok":    true,
		"nil":   nil,
		"raw":   []byte{1, 2, 3},
		"link":  cid,
		"list":  []any{"a", int64(1), map[string]any{"nested": true}},
	})
	require.NoError(t, err)

	t.Run("valid record", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, ValidateATProtoRecord(validRec))
		require.NoError(t, ValidateATProtoRecord([]byte{0xa0}))
	})

	t.Run("rejects empty and non-map top level", func(t *testing.T) {
		t.Parallel()
		require.Error(t, ValidateATProtoRecord(nil))
		require.Error(t, ValidateATProtoRecord([]byte{}))
		for _, val := range []any{"hello", int64(1), true, nil, []any{}} {
			b, err := Marshal(val)
			require.NoError(t, err)
			require.Error(t, ValidateATProtoRecord(b))
		}
	})

	t.Run("rejects floats at any depth", func(t *testing.T) {
		t.Parallel()
		topFloat, err := Marshal(map[string]any{"x": 1.5})
		require.NoError(t, err)
		require.Error(t, ValidateATProtoRecord(topFloat))

		nestedFloat, err := Marshal(map[string]any{
			"arr": []any{map[string]any{"f": 0.0}},
		})
		require.NoError(t, err)
		require.Error(t, ValidateATProtoRecord(nestedFloat))

		// float16 (0xf9) and float32 (0xfa) inside a map.
		require.Error(t, ValidateATProtoRecord([]byte{0xa1, 0x61, 'a', 0xf9, 0x3c, 0x00}))
		require.Error(t, ValidateATProtoRecord([]byte{0xa1, 0x61, 'a', 0xfa, 0x3f, 0x80, 0x00, 0x00}))
	})

	t.Run("rejects trailing data and non-canonical encoding", func(t *testing.T) {
		t.Parallel()
		withTrailing := append(append([]byte(nil), validRec...), 0x00)
		require.Error(t, ValidateATProtoRecord(withTrailing))

		// Unsorted keys: "b" before "a".
		unsorted := []byte{0xa2, 0x61, 'b', 0x01, 0x61, 'a', 0x02}
		require.Error(t, ValidateATProtoRecord(unsorted))

		// Duplicate keys: "a", "a".
		dup := []byte{0xa2, 0x61, 'a', 0x01, 0x61, 'a', 0x02}
		require.Error(t, ValidateATProtoRecord(dup))

		// Non-minimal int (24 encoded as 0x18 0x01).
		nonMin := []byte{0xa1, 0x61, 'a', 0x18, 0x01}
		require.Error(t, ValidateATProtoRecord(nonMin))

		// Invalid UTF-8 in string value.
		badUTF8 := []byte{0xa1, 0x61, 'a', 0x61, 0xff}
		require.Error(t, ValidateATProtoRecord(badUTF8))
	})
}

//nolint:paralleltest // AllocsPerRun cannot run under t.Parallel
func TestValidateATProtoRecord_ZeroAllocs(t *testing.T) {
	cid := ComputeCID(CodecDagCBOR, []byte{0xa0})
	validRec, err := Marshal(map[string]any{
		"$type": "org.example.post",
		"text":  "hello world",
		"count": int64(42),
		"link":  cid,
		"list":  []any{"a", int64(1), map[string]any{"nested": true}},
	})
	require.NoError(t, err)

	allocs := testing.AllocsPerRun(100, func() {
		if err := ValidateATProtoRecord(validRec); err != nil {
			t.Fatal(err)
		}
	})
	require.Zero(t, allocs)
}

func BenchmarkValidateATProtoRecord(b *testing.B) {
	cid := ComputeCID(CodecDagCBOR, []byte{0xa0})
	validRec, err := Marshal(map[string]any{
		"$type": "org.example.post",
		"text":  "hello world",
		"count": int64(42),
		"link":  cid,
		"list":  []any{"a", int64(1), map[string]any{"nested": true}},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := ValidateATProtoRecord(validRec); err != nil {
			b.Fatal(err)
		}
	}
}
