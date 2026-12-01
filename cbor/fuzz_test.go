package cbor

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"math"
	"testing"
	"unicode/utf8"
)

// FuzzUnmarshal tests that the CBOR decoder never panics on arbitrary input
// and that any successfully decoded value can be re-encoded.
func FuzzUnmarshal(f *testing.F) {
	// Seed with valid CBOR values.
	seeds := [][]byte{
		{0xf6},                  // null
		{0xf4},                  // false
		{0xf5},                  // true
		{0x00},                  // 0
		{0x18, 0xff},            // 255
		{0x38, 0x00},            // -1
		{0x60},                  // ""
		{0x63, 'a', 'b', 'c'},   // "abc"
		{0x40},                  // h''
		{0x43, 1, 2, 3},         // h'010203'
		{0x80},                  // []
		{0x82, 0x01, 0x02},      // [1, 2]
		{0xa0},                  // {}
		{0xa1, 0x61, 'a', 0x01}, // {"a": 1}
		{0xfb, 0x40, 0x09, 0x21, 0xfb, 0x54, 0x44, 0x2d, 0x18}, // 3.141592653589793
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		val, err := Unmarshal(data)
		if err != nil {
			return
		}

		// If it decoded successfully, re-encoding should not panic.
		encoded, err := Marshal(val)
		if err != nil {
			return
		}

		// DAG-CBOR has exactly one valid encoding per value, so any input that
		// decodes successfully MUST re-encode to itself. A mismatch means the
		// decoder accepted a non-canonical encoding (trailing CID bytes,
		// non-minimal varints, etc.) — a malleability bug.
		if !bytes.Equal(encoded, data) {
			t.Fatalf("non-canonical input accepted: decoded %x re-encoded to %x", data, encoded)
		}

		// Re-decode the re-encoded value should produce the same result.
		val2, err := Unmarshal(encoded)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}

		// Re-encode again should be identical (deterministic).
		encoded2, err := Marshal(val2)
		if err != nil {
			t.Fatalf("re-encode failed: %v", err)
		}
		if !bytes.Equal(encoded, encoded2) {
			t.Fatalf("non-deterministic encoding")
		}
	})
}

// FuzzParseCIDBytes tests CID parsing never panics and round-trips.
func FuzzParseCIDBytes(f *testing.F) {
	// Valid CIDv1 dag-cbor SHA-256.
	c := ComputeCID(CodecDagCBOR, []byte("test"))
	f.Add(c.Bytes())
	f.Add(ComputeCID(CodecRaw, []byte("raw")).Bytes())

	f.Fuzz(func(t *testing.T, data []byte) {
		cid, err := ParseCIDBytes(data)
		if err != nil {
			return
		}
		// Canonicality: accepted bytes must match cid.Bytes() byte-for-byte.
		if !bytes.Equal(cid.Bytes(), data) {
			t.Fatalf("non-canonical CID bytes accepted: %x != %x", data, cid.Bytes())
		}
		// Round-trip: Bytes() should produce equivalent CID.
		rt, err := ParseCIDBytes(cid.Bytes())
		if err != nil {
			t.Fatalf("round-trip failed: %v", err)
		}
		if !cid.Equal(rt) {
			t.Fatalf("round-trip mismatch")
		}
	})
}

// FuzzParseCIDPrefix tests prefix CID parsing never panics and that the fast
// path (dag-cbor SHA-256) produces the same result as the slow path.
func FuzzParseCIDPrefix(f *testing.F) {
	c := ComputeCID(CodecDagCBOR, []byte("test"))
	buf := c.Bytes()
	buf = append(buf, []byte("trailing data")...)
	f.Add(buf)
	// Seed that hits the fast path: 0x01 0x71 0x12 0x20 + 32 hash bytes.
	f.Add(ComputeCID(CodecDagCBOR, []byte("fast-path seed")).Bytes())
	// Seed that hits the slow path: raw codec.
	f.Add(ComputeCID(CodecRaw, []byte("slow-path seed")).Bytes())

	f.Fuzz(func(t *testing.T, data []byte) {
		cid, n, err := ParseCIDPrefix(data)
		if err != nil {
			return
		}
		if n > len(data) {
			t.Fatalf("consumed %d bytes but input only has %d", n, len(data))
		}
		// Canonicality: consumed prefix must equal cid.Bytes().
		if !bytes.Equal(cid.Bytes(), data[:n]) {
			t.Fatalf("non-canonical CID prefix accepted: %x != %x", data[:n], cid.Bytes())
		}
		// Must agree with ParseCIDBytes on the consumed prefix.
		rt, err := ParseCIDBytes(data[:n])
		if err != nil {
			t.Fatalf("ParseCIDBytes rejected prefix accepted by ParseCIDPrefix: %v", err)
		}
		if !cid.Equal(rt) {
			t.Fatalf("ParseCIDPrefix vs ParseCIDBytes mismatch")
		}
	})
}

// FuzzReadText tests that ReadText never panics on arbitrary input, validates
// UTF-8, enforces canonicality, agrees with ReadTextKey, and round-trips.
func FuzzReadText(f *testing.F) {
	f.Add([]byte{0x60})                // ""
	f.Add([]byte{0x63, 'a', 'b', 'c'}) // "abc"
	f.Add([]byte{0x65, 'h', 'e', 'l', 'l', 'o'})
	f.Add(AppendText(nil, "$type"))
	f.Add(AppendText(nil, "app.bsky.feed.post"))

	f.Fuzz(func(t *testing.T, data []byte) {
		s, newPos, err := ReadText(data, 0)
		ks, ke, kp, kErr := ReadTextKey(data, 0)
		if (err == nil) != (kErr == nil) {
			t.Fatalf("ReadText err=%v but ReadTextKey err=%v", err, kErr)
		}
		if err != nil {
			return
		}
		if kp != newPos || string(data[ks:ke]) != s {
			t.Fatalf("ReadText=(%q, %d) vs ReadTextKey=(%q, %d)", s, newPos, string(data[ks:ke]), kp)
		}
		if !utf8.ValidString(s) {
			t.Fatalf("ReadText accepted invalid UTF-8: %x", s)
		}
		// Canonicality: re-encoded bytes must match consumed slice.
		encoded := AppendText(nil, s)
		if !bytes.Equal(encoded, data[:newPos]) {
			t.Fatalf("non-canonical text accepted: %x re-encoded to %x", data[:newPos], encoded)
		}
		// Round-trip: encode the string back and re-decode.
		s2, newPos2, err := ReadText(encoded, 0)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if s != s2 {
			t.Fatalf("round-trip mismatch: %q vs %q", s, s2)
		}
		if newPos2 != len(encoded) {
			t.Fatalf("round-trip consumed %d bytes, expected %d", newPos2, len(encoded))
		}
	})
}

// FuzzReadCIDLink tests that ReadCIDLink never panics on arbitrary input,
// enforces canonicality, and round-trips through AppendCIDLink.
func FuzzReadCIDLink(f *testing.F) {
	// Valid CID link.
	c := ComputeCID(CodecDagCBOR, []byte("test"))
	f.Add(AppendCIDLink(nil, &c))
	// Raw codec CID link.
	c2 := ComputeCID(CodecRaw, []byte("raw"))
	f.Add(AppendCIDLink(nil, &c2))

	f.Fuzz(func(t *testing.T, data []byte) {
		cid, end, err := ReadCIDLink(data, 0)
		if err != nil {
			return
		}
		if end > len(data) {
			t.Fatalf("consumed %d bytes but input only has %d", end, len(data))
		}
		encoded := AppendCIDLink(nil, &cid)
		if !bytes.Equal(encoded, data[:end]) {
			t.Fatalf("non-canonical CID link accepted: %x != %x", data[:end], encoded)
		}
		cid2, end2, err := ReadCIDLink(encoded, 0)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if !cid.Equal(cid2) {
			t.Fatalf("round-trip CID mismatch")
		}
		if end2 != len(encoded) {
			t.Fatalf("round-trip consumed %d bytes, expected %d", end2, len(encoded))
		}
	})
}

// FuzzReadUvarint tests that ReadUvarint matches encoding/binary.Uvarint on all
// inputs (including overflow rejection) and round-trips through AppendUvarint.
func FuzzReadUvarint(f *testing.F) {
	f.Add([]byte{0x00})
	f.Add([]byte{0x7f})
	f.Add([]byte{0x80, 0x01})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}) // max uint64
	f.Add([]byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02}) // overflow

	f.Fuzz(func(t *testing.T, data []byte) {
		val, n, err := ReadUvarint(data)
		stdVal, stdN := binary.Uvarint(data)
		if err != nil {
			if stdN > 0 {
				t.Fatalf("ReadUvarint rejected %x (%v) but binary.Uvarint returned (%d, %d)", data, err, stdVal, stdN)
			}
			return
		}
		if stdN <= 0 || stdVal != val || stdN != n {
			t.Fatalf("ReadUvarint(%x)=(%d,%d) disagrees with binary.Uvarint=(%d,%d)", data, val, n, stdVal, stdN)
		}
		// Round-trip.
		encoded := AppendUvarint(nil, val)
		val2, n2, err := ReadUvarint(encoded)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if val != val2 || n2 != len(encoded) {
			t.Fatalf("round-trip mismatch: (%d,%d) vs (%d,%d)", val, len(encoded), val2, n2)
		}
	})
}

// FuzzReadUvarintMinimal tests that ReadUvarintMinimal enforces canonical minimal
// encoding and the 9-byte (63-bit) multiformats cap.
func FuzzReadUvarintMinimal(f *testing.F) {
	f.Add([]byte{0x00})
	f.Add([]byte{0x7f})
	f.Add([]byte{0x80, 0x00}) // non-minimal
	f.Add([]byte{0x80, 0x01})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f}) // max 63-bit

	f.Fuzz(func(t *testing.T, data []byte) {
		val, n, err := ReadUvarintMinimal(data)
		if err != nil {
			return
		}
		if n < 1 || n > 9 || n > len(data) {
			t.Fatalf("invalid consumed length %d for len %d", n, len(data))
		}
		encoded := AppendUvarint(nil, val)
		if !bytes.Equal(encoded, data[:n]) {
			t.Fatalf("non-minimal varint accepted: %x != %x", data[:n], encoded)
		}
	})
}

// FuzzReadInt tests that ReadInt never panics, enforces canonicality, and
// round-trips through AppendInt.
func FuzzReadInt(f *testing.F) {
	f.Add([]byte{0x00})                                                 // 0
	f.Add([]byte{0x18, 0x18})                                           // 24
	f.Add([]byte{0x20})                                                 // -1
	f.Add([]byte{0x39, 0x01, 0x00})                                     // -257
	f.Add([]byte{0x1b, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}) // max int64

	f.Fuzz(func(t *testing.T, data []byte) {
		val, newPos, err := ReadInt(data, 0)
		if err != nil {
			return
		}
		encoded := AppendInt(nil, val)
		if !bytes.Equal(encoded, data[:newPos]) {
			t.Fatalf("non-canonical int accepted: %x != %x", data[:newPos], encoded)
		}
		val2, newPos2, err := ReadInt(encoded, 0)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if val != val2 || newPos2 != len(encoded) {
			t.Fatalf("round-trip mismatch: (%d,%d) vs (%d,%d)", val, len(encoded), val2, newPos2)
		}
	})
}

// FuzzReadFloat64 tests that ReadFloat64 never panics, rejects NaN/Infinity,
// enforces canonicality, and round-trips through AppendFloat64.
func FuzzReadFloat64(f *testing.F) {
	f.Add(AppendFloat64(nil, 0.0))
	f.Add(AppendFloat64(nil, 3.141592653589793))
	f.Add(AppendFloat64(nil, -1.0))
	f.Add([]byte{0xfb, 0x7f, 0xf0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}) // +Inf (must reject)
	f.Add([]byte{0xfb, 0x7f, 0xf8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}) // NaN (must reject)

	f.Fuzz(func(t *testing.T, data []byte) {
		val, newPos, err := ReadFloat64(data, 0)
		if err != nil {
			return
		}
		if math.IsNaN(val) || math.IsInf(val, 0) {
			t.Fatalf("ReadFloat64 accepted non-finite float: %g", val)
		}
		encoded := AppendFloat64(nil, val)
		if !bytes.Equal(encoded, data[:newPos]) {
			t.Fatalf("non-canonical float64 accepted: %x != %x", data[:newPos], encoded)
		}
		val2, newPos2, err := ReadFloat64(encoded, 0)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if math.Float64bits(val) != math.Float64bits(val2) || newPos2 != len(encoded) {
			t.Fatalf("round-trip mismatch: %g vs %g", val, val2)
		}
	})
}

// FuzzReadBytes tests that ReadBytes and ReadBytesNoCopy never panic on
// arbitrary input and produce consistent results.
func FuzzReadBytes(f *testing.F) {
	f.Add([]byte{0x40})          // h''
	f.Add([]byte{0x43, 1, 2, 3}) // h'010203'
	f.Add(AppendBytes(nil, []byte("hello")))
	f.Add(AppendBytes(nil, make([]byte, 256)))

	f.Fuzz(func(t *testing.T, data []byte) {
		b1, end1, err1 := ReadBytes(data, 0)
		b2, end2, err2 := ReadBytesNoCopy(data, 0)

		// Both must agree on success/failure.
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("ReadBytes err=%v but ReadBytesNoCopy err=%v", err1, err2)
		}
		if err1 != nil {
			return
		}
		if end1 != end2 {
			t.Fatalf("position mismatch: %d vs %d", end1, end2)
		}
		if !bytes.Equal(b1, b2) {
			t.Fatalf("content mismatch")
		}
		// Round-trip through AppendBytes.
		encoded := AppendBytes(nil, b1)
		b3, end3, err := ReadBytes(encoded, 0)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if !bytes.Equal(b1, b3) {
			t.Fatalf("round-trip content mismatch")
		}
		if end3 != len(encoded) {
			t.Fatalf("round-trip consumed %d bytes, expected %d", end3, len(encoded))
		}
	})
}

// FuzzParseCIDString tests that CID string parsing never panics and round-trips.
func FuzzParseCIDString(f *testing.F) {
	cid := ComputeCID(CodecDagCBOR, []byte("test"))
	f.Add(cid.String())
	f.Add("")
	f.Add("bafyreib")
	f.Add("QmTest") // CIDv0

	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseCIDString(s)
		if err != nil {
			return
		}
		// Canonicality: accepted string must match c.String() exactly.
		if c.String() != s {
			t.Fatalf("non-canonical CID string accepted: %q != %q", s, c.String())
		}
		rt, err := ParseCIDString(c.String())
		if err != nil {
			t.Fatalf("round-trip failed: %v", err)
		}
		if !c.Equal(rt) {
			t.Fatalf("round-trip CID mismatch")
		}
	})
}

// FuzzReadJSONString tests the hand-written JSON string parser never panics
// and round-trips through AppendJSONString. This parser handles escape sequences
// including UTF-16 surrogate pairs and is used by all generated UnmarshalJSON methods.
func FuzzReadJSONString(f *testing.F) {
	f.Add([]byte(`"hello"`))
	f.Add([]byte(`""`))
	f.Add([]byte(`"abc\ndef"`))
	f.Add([]byte(`"escaped\"quote"`))
	f.Add([]byte(`"\u0041"`))             // \uXXXX escape
	f.Add([]byte(`"\uD83D\uDE00"`))       // surrogate pair (😀)
	f.Add([]byte(`"\uD800"`))             // lone high surrogate
	f.Add([]byte(`"hello\tworld\n"`))     // tab + newline escapes
	f.Add([]byte(`"\u003c\u003e\u0026"`)) // HTML-unsafe chars
	f.Add([]byte(`""`))                   // empty
	f.Add([]byte{})                       // no data
	f.Add([]byte(`"unterminated`))        // missing close quote
	f.Add([]byte(`"\`))                   // truncated escape

	f.Fuzz(func(t *testing.T, data []byte) {
		s, end, err := ReadJSONString(data, 0)
		if err != nil {
			return
		}
		if end > len(data) {
			t.Fatalf("consumed %d bytes but input only has %d", end, len(data))
		}
		// AppendJSONString replaces invalid UTF-8 with U+FFFD, so direct
		// comparison may fail on the first pass. Instead, verify stability:
		// encode → decode → encode must be identical from the second pass onward.
		encoded1 := AppendJSONString(nil, s)
		s2, _, err := ReadJSONString(encoded1, 0)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		encoded2 := AppendJSONString(nil, s2)
		s3, end3, err := ReadJSONString(encoded2, 0)
		if err != nil {
			t.Fatalf("second round-trip decode failed: %v", err)
		}
		if s2 != s3 {
			t.Fatalf("round-trip not stable: %q vs %q", s2, s3)
		}
		if end3 != len(encoded2) {
			t.Fatalf("round-trip consumed %d bytes, expected %d", end3, len(encoded2))
		}
	})
}

// FuzzReadJSONInt tests the hand-written JSON integer parser never panics
// and round-trips through AppendJSONInt.
func FuzzReadJSONInt(f *testing.F) {
	f.Add([]byte("0"))
	f.Add([]byte("42"))
	f.Add([]byte("-1"))
	f.Add([]byte("9007199254740992"))  // max safe JS integer
	f.Add([]byte("-9007199254740992")) // min safe JS integer
	f.Add([]byte(""))
	f.Add([]byte("-"))
	f.Add([]byte("abc"))

	f.Fuzz(func(t *testing.T, data []byte) {
		val, end, err := ReadJSONInt(data, 0)
		if err != nil {
			return
		}
		if end > len(data) {
			t.Fatalf("consumed %d bytes but input only has %d", end, len(data))
		}
		// Round-trip.
		encoded := AppendJSONInt(nil, val)
		val2, end2, err := ReadJSONInt(encoded, 0)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if val != val2 {
			t.Fatalf("round-trip mismatch: %d vs %d", val, val2)
		}
		if end2 != len(encoded) {
			t.Fatalf("round-trip consumed %d bytes, expected %d", end2, len(encoded))
		}
	})
}

// FuzzReadJSONFloat tests the hand-written JSON float parser never panics.
func FuzzReadJSONFloat(f *testing.F) {
	f.Add([]byte("0.0"))
	f.Add([]byte("3.14"))
	f.Add([]byte("-1.5"))
	f.Add([]byte("1e10"))
	f.Add([]byte("1.5E-3"))
	f.Add([]byte(""))
	f.Add([]byte("."))
	f.Add([]byte("1e"))

	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _ = ReadJSONFloat(data, 0)
	})
}

// FuzzReadJSONBool tests the hand-written JSON boolean parser never panics.
func FuzzReadJSONBool(f *testing.F) {
	f.Add([]byte("true"))
	f.Add([]byte("false"))
	f.Add([]byte(""))
	f.Add([]byte("tru"))
	f.Add([]byte("fals"))
	f.Add([]byte("TRUE"))

	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _ = ReadJSONBool(data, 0)
	})
}

// FuzzPeekJSONType tests the hand-written JSON scanner for $type extraction.
// Compares results against encoding/json for correctness.
func FuzzPeekJSONType(f *testing.F) {
	f.Add([]byte(`{"$type":"app.bsky.feed.post"}`))
	f.Add([]byte(`{"other":"val","$type":"app.bsky.actor.profile"}`))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"$type":123}`)) // non-string $type
	f.Add([]byte(`{"nested":{"$type":"inner"}}`))
	f.Add([]byte(``))
	f.Add([]byte(`{`))
	f.Add([]byte(`not json`))
	f.Add([]byte(`{"key":"value"}`))
	f.Add([]byte(`{ "$type" : "with spaces" }`))

	f.Fuzz(func(t *testing.T, data []byte) {
		got, err := PeekJSONType(data)
		if err != nil {
			return
		}
		// Cross-check against encoding/json when input is valid JSON.
		// PeekJSONType returns raw bytes without UTF-8 normalization,
		// while encoding/json replaces invalid UTF-8 with U+FFFD, so
		// only compare when the result is valid UTF-8.
		if !utf8.ValidString(got) {
			return
		}
		var m map[string]any
		if json.Unmarshal(data, &m) == nil {
			if typeVal, ok := m["$type"].(string); ok {
				if got != typeVal {
					t.Fatalf("PeekJSONType=%q but encoding/json=$type=%q", got, typeVal)
				}
			}
		}
	})
}

// FuzzJSONCBORRoundTrip starts from arbitrary atproto JSON and crosses both
// format boundaries:
//
//	JSON → value → canonical CBOR → value → JSON → value → canonical CBOR
//
// The two canonical CBOR byte strings (and therefore their CIDs) must match.
// Comparing JSON bytes would be weaker and incorrect: object order and optional
// base64 padding may differ without changing the atproto data-model value.
func FuzzJSONCBORRoundTrip(f *testing.F) {
	f.Add([]byte(`null`))
	f.Add([]byte(`true`))
	f.Add([]byte(`42`))
	f.Add([]byte(`9007199254740993`))
	f.Add([]byte(`9223372036854775807`))
	f.Add([]byte(`-9223372036854775808`))
	f.Add([]byte(`3.14`)) // invalid atproto number; must reject without panic
	f.Add([]byte(`"hello"`))
	f.Add([]byte(`[1,2,3]`))
	f.Add([]byte(`{"key":"value"}`))
	f.Add([]byte(`{"$bytes":"aGVsbG8"}`))
	cid := ComputeCID(CodecDagCBOR, []byte("test"))
	f.Add([]byte(`{"$link":"` + cid.String() + `"}`))
	f.Add([]byte(`{"nested":{"$bytes":"YWJj"},"arr":[1,"two"]}`))
	f.Add([]byte(`{"nested":{"$bytes":"YWI="},"arr":[1,"two"]}`))
	f.Add([]byte(`{"duplicate":1,"duplicate":2}`))
	f.Add([]byte(``))
	f.Add([]byte(`{{{`))

	f.Fuzz(func(t *testing.T, data []byte) {
		fromJSON, err := FromJSON(data)
		if err != nil {
			return
		}
		canonical1, err := Marshal(fromJSON)
		if err != nil {
			t.Fatalf("FromJSON produced an unencodable value: %v", err)
		}
		fromCBOR, err := Unmarshal(canonical1)
		if err != nil {
			t.Fatalf("canonical CBOR failed to decode: %v", err)
		}
		jsonBytes, err := ToJSON(fromCBOR)
		if err != nil {
			t.Fatalf("CBOR value failed to encode as atproto JSON: %v", err)
		}
		fromJSON2, err := FromJSON(jsonBytes)
		if err != nil {
			t.Fatalf("generated atproto JSON failed to decode: %v", err)
		}
		canonical2, err := Marshal(fromJSON2)
		if err != nil {
			t.Fatalf("round-tripped JSON value failed to encode as CBOR: %v", err)
		}
		if !bytes.Equal(canonical1, canonical2) {
			t.Fatalf("JSON/CBOR semantic mismatch:\n  first:  %x\n  second: %x\n  JSON: %s", canonical1, canonical2, jsonBytes)
		}
		cid1 := ComputeCID(CodecDagCBOR, canonical1)
		cid2 := ComputeCID(CodecDagCBOR, canonical2)
		if !cid1.Equal(cid2) {
			t.Fatalf("JSON/CBOR CID mismatch: %s != %s", cid1.String(), cid2.String())
		}
	})
}

// FuzzCBORJSONRoundTrip starts from arbitrary bytes. When they are valid
// canonical DAG-CBOR and their value is representable by the atproto JSON data
// model, the full CBOR → JSON → CBOR path must reproduce the original bytes and
// CID. Valid DAG-CBOR floats are outside atproto and are intentionally skipped.
func FuzzCBORJSONRoundTrip(f *testing.F) {
	seeds := []any{
		nil,
		true,
		int64(9007199254740993),
		int64(9223372036854775807),
		int64(-9223372036854775808),
		"hello",
		[]byte{0, 1, 0xfe, 0xff},
		ComputeCID(CodecDagCBOR, []byte("linked record")),
		[]any{int64(1), "two", false, nil},
		map[string]any{"z": []byte{1, 2}, "a": int64(1)},
	}
	for _, seed := range seeds {
		encoded, err := Marshal(seed)
		if err != nil {
			f.Fatalf("marshal seed: %v", err)
		}
		f.Add(encoded)
	}
	f.Add([]byte{0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		value, err := Unmarshal(data)
		if err != nil {
			return
		}
		jsonBytes, err := ToJSON(value)
		if err != nil {
			return // valid DAG-CBOR value outside the atproto data model (e.g. float)
		}
		fromJSON, err := FromJSON(jsonBytes)
		if err != nil {
			t.Fatalf("generated atproto JSON failed to decode: %v", err)
		}
		roundTripped, err := Marshal(fromJSON)
		if err != nil {
			t.Fatalf("round-tripped JSON value failed to encode as CBOR: %v", err)
		}
		if !bytes.Equal(data, roundTripped) {
			t.Fatalf("CBOR/JSON semantic mismatch:\n  input:  %x\n  output: %x\n  JSON: %s", data, roundTripped, jsonBytes)
		}
		cid1 := ComputeCID(CodecDagCBOR, data)
		cid2 := ComputeCID(CodecDagCBOR, roundTripped)
		if !cid1.Equal(cid2) {
			t.Fatalf("CBOR/JSON CID mismatch: %s != %s", cid1.String(), cid2.String())
		}
	})
}

// FuzzUnmarshalReader tests that the io.Reader CBOR decoder agrees with the
// []byte decoder on all inputs. Both paths should accept/reject the same inputs
// and produce identical re-encoded output.
func FuzzUnmarshalReader(f *testing.F) {
	seeds := [][]byte{
		{0xf6},                  // null
		{0xf5},                  // true
		{0x00},                  // 0
		{0x63, 'a', 'b', 'c'},   // "abc"
		{0x82, 0x01, 0x02},      // [1, 2]
		{0xa1, 0x61, 'a', 0x01}, // {"a": 1}
	}
	for _, s := range seeds {
		f.Add(s)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		// UnmarshalReader is a streaming decoder — it reads one value and
		// stops without rejecting trailing bytes. Unmarshal rejects trailing
		// bytes. Compare bidirectionally whenever no trailing bytes remain.
		val1, err1 := Unmarshal(data)
		r := bytes.NewReader(data)
		val2, err2 := UnmarshalReader(r)

		if err1 == nil {
			if err2 != nil {
				t.Fatalf("Unmarshal succeeded but UnmarshalReader failed: %v", err2)
			}
			if r.Len() != 0 {
				t.Fatalf("Unmarshal consumed all bytes but UnmarshalReader left %d bytes", r.Len())
			}
		} else {
			if err2 == nil && r.Len() == 0 {
				t.Fatalf("UnmarshalReader accepted full input %x that Unmarshal rejected (%v)", data, err1)
			}
			return
		}

		// Both values should re-encode identically, and Encoder.WriteValue
		// must match Marshal byte-for-byte.
		enc1, e1 := Marshal(val1)
		enc2, e2 := Marshal(val2)
		if e1 != nil || e2 != nil {
			t.Fatalf("Marshal failed after decode: e1=%v e2=%v", e1, e2)
		}
		if !bytes.Equal(enc1, enc2) {
			t.Fatalf("Unmarshal and UnmarshalReader produced different values")
		}
		var encBuf bytes.Buffer
		if err := NewEncoder(&encBuf).WriteValue(val1); err != nil {
			t.Fatalf("Encoder.WriteValue failed: %v", err)
		}
		if !bytes.Equal(enc1, encBuf.Bytes()) {
			t.Fatalf("Encoder.WriteValue (%x) != Marshal (%x)", encBuf.Bytes(), enc1)
		}
	})
}

// FuzzReadJSONBytesObject tests the ATProto JSON {"$bytes":"..."} sentinel parser.
func FuzzReadJSONBytesObject(f *testing.F) {
	f.Add(AppendJSONBytes(nil, []byte{0xDE, 0xAD, 0xBE, 0xEF}))
	f.Add(AppendJSONBytes(nil, nil))
	f.Add([]byte(`{"$bytes":"aGVsbG8"}`))
	f.Add([]byte(`"aGVsbG8"`))
	f.Add([]byte(`{"$bytes":"aGVsbG8","extra":1}`))

	f.Fuzz(func(t *testing.T, data []byte) {
		decoded, end, err := ReadJSONBytesObject(data, 0)
		if err != nil {
			return
		}
		if end > len(data) {
			t.Fatalf("consumed %d bytes but input only has %d", end, len(data))
		}
		encoded := AppendJSONBytes(nil, decoded)
		rt, end2, err := ReadJSONBytesObject(encoded, 0)
		if err != nil {
			t.Fatalf("round-trip decode failed: %v", err)
		}
		if !bytes.Equal(decoded, rt) || end2 != len(encoded) {
			t.Fatalf("round-trip mismatch")
		}
	})
}
