package cbor

import (
	"crypto/sha256"
	"encoding/base32"
	"encoding/binary"
	"errors"
	"fmt"
	"unsafe"
)

// Multicodec constants for CID codec and hash function identifiers.
const (
	CodecDagCBOR uint64 = 0x71 // DAG-CBOR content codec
	CodecRaw     uint64 = 0x55 // Raw binary content codec
	HashSHA256   uint64 = 0x12 // SHA-256 multihash function code
)

const base32LowerAlphabet = "abcdefghijklmnopqrstuvwxyz234567"

var base32Lower = base32.NewEncoding(base32LowerAlphabet).WithPadding(base32.NoPadding)

// base32LowerDec maps ASCII byte -> 5-bit value (0..31), or -1 for invalid.
var base32LowerDec = func() [256]int8 {
	var t [256]int8
	for i := range t {
		t[i] = -1
	}
	for i := range len(base32LowerAlphabet) {
		t[base32LowerAlphabet[i]] = int8(i)
	}
	return t
}()

func encodeBase32Chunk8(dst []byte, w uint64) {
	_ = dst[7]
	dst[0] = base32LowerAlphabet[(w>>35)&0x1f]
	dst[1] = base32LowerAlphabet[(w>>30)&0x1f]
	dst[2] = base32LowerAlphabet[(w>>25)&0x1f]
	dst[3] = base32LowerAlphabet[(w>>20)&0x1f]
	dst[4] = base32LowerAlphabet[(w>>15)&0x1f]
	dst[5] = base32LowerAlphabet[(w>>10)&0x1f]
	dst[6] = base32LowerAlphabet[(w>>5)&0x1f]
	dst[7] = base32LowerAlphabet[w&0x1f]
}

// decodeBase32LowerStrict decodes unpadded RFC 4648 base32lower strictly:
// rejects any character outside [a-z2-7] (including \r and \n), rejects
// invalid unpadded lengths, and rejects non-zero trailing padding bits.
func decodeBase32LowerStrict(dst []byte, src string) (int, error) {
	n := len(src)
	rem := n & 7
	if rem == 1 || rem == 3 || rem == 6 {
		return 0, errors.New("invalid base32 length")
	}

	di := 0
	si := 0
	for si+8 <= n {
		v0 := base32LowerDec[src[si]]
		v1 := base32LowerDec[src[si+1]]
		v2 := base32LowerDec[src[si+2]]
		v3 := base32LowerDec[src[si+3]]
		v4 := base32LowerDec[src[si+4]]
		v5 := base32LowerDec[src[si+5]]
		v6 := base32LowerDec[src[si+6]]
		v7 := base32LowerDec[src[si+7]]
		if (v0 | v1 | v2 | v3 | v4 | v5 | v6 | v7) < 0 {
			return 0, errors.New("invalid base32 character")
		}
		dst[di] = byte(v0<<3) | byte(v1>>2)
		dst[di+1] = byte(v1<<6) | byte(v2<<1) | byte(v3>>4)
		dst[di+2] = byte(v3<<4) | byte(v4>>1)
		dst[di+3] = byte(v4<<7) | byte(v5<<2) | byte(v6>>3)
		dst[di+4] = byte(v6<<5) | byte(v7)
		di += 5
		si += 8
	}

	if rem == 0 {
		return di, nil
	}

	var v [7]int8
	for i := range rem {
		c := base32LowerDec[src[si+i]]
		if c < 0 {
			return 0, errors.New("invalid base32 character")
		}
		v[i] = c
	}

	switch rem {
	case 2:
		if v[1]&0x03 != 0 {
			return 0, errors.New("non-canonical base32 trailing bits")
		}
		dst[di] = byte(v[0]<<3) | byte(v[1]>>2)
		di++
	case 4:
		if v[3]&0x0f != 0 {
			return 0, errors.New("non-canonical base32 trailing bits")
		}
		dst[di] = byte(v[0]<<3) | byte(v[1]>>2)
		dst[di+1] = byte(v[1]<<6) | byte(v[2]<<1) | byte(v[3]>>4)
		di += 2
	case 5:
		if v[4]&0x01 != 0 {
			return 0, errors.New("non-canonical base32 trailing bits")
		}
		dst[di] = byte(v[0]<<3) | byte(v[1]>>2)
		dst[di+1] = byte(v[1]<<6) | byte(v[2]<<1) | byte(v[3]>>4)
		dst[di+2] = byte(v[3]<<4) | byte(v[4]>>1)
		di += 3
	case 7:
		if v[6]&0x07 != 0 {
			return 0, errors.New("non-canonical base32 trailing bits")
		}
		dst[di] = byte(v[0]<<3) | byte(v[1]>>2)
		dst[di+1] = byte(v[1]<<6) | byte(v[2]<<1) | byte(v[3]>>4)
		dst[di+2] = byte(v[3]<<4) | byte(v[4]>>1)
		dst[di+3] = byte(v[4]<<7) | byte(v[5]<<2) | byte(v[6]>>3)
		di += 4
	}
	return di, nil
}

// CID represents a Content Identifier (CIDv1).
// Only SHA-256 hashes with dag-cbor or raw codecs are supported.
// 33 bytes: 32-byte hash + 1-byte codec.
type CID struct {
	hash  [32]byte // SHA-256 hash
	codec uint8    // 0=undefined, 0x55=raw, 0x71=dag-cbor
}

// Version returns the CID version (always 1 for defined CIDs, 0 for undefined).
func (c CID) Version() uint64 {
	if c.codec == 0 {
		return 0
	}
	return 1
}

// Codec returns the content codec (e.g. CodecDagCBOR, CodecRaw).
func (c CID) Codec() uint64 {
	return uint64(c.codec)
}

// HashCode returns the multihash function code (always HashSHA256 for defined CIDs).
func (c CID) HashCode() uint64 {
	if c.codec == 0 {
		return 0
	}
	return HashSHA256
}

// HashLen returns the hash length (always 32 for defined CIDs).
func (c CID) HashLen() int {
	if c.codec == 0 {
		return 0
	}
	return 32
}

// Hash returns the SHA-256 hash bytes.
func (c CID) Hash() [32]byte {
	return c.hash
}

// ComputeCID computes a CIDv1 from data using SHA-256 and the given codec.
func ComputeCID(codec uint64, data []byte) CID {
	return CID{
		codec: uint8(codec),
		hash:  sha256.Sum256(data),
	}
}

// ParseCIDBytes parses a CID from raw bytes (no multibase prefix).
func ParseCIDBytes(buf []byte) (CID, error) {
	// Fast path: all valid CIDs in this package are 36 bytes:
	// 0x01 (CIDv1) + codec (0x71 dag-cbor or 0x55 raw) + 0x12 (SHA-256) + 0x20 (32) + 32-byte hash.
	if len(buf) == 36 {
		hdr := binary.BigEndian.Uint32(buf)
		if hdr == 0x01711220 || hdr == 0x01551220 {
			var c CID
			c.codec = byte(hdr >> 16)
			copy(c.hash[:], buf[4:36])
			return c, nil
		}
	}
	if len(buf) == 0 {
		return CID{}, errors.New("empty CID bytes")
	}

	// CIDv0: starts with 0x12 0x20 (sha2-256 multihash, 32 bytes).
	if buf[0] == 0x12 && len(buf) == 34 && buf[1] == 0x20 {
		return CID{}, errors.New("CIDv0 not supported")
	}

	var n int
	var err error

	version, n, err := ReadUvarintMinimal(buf)
	if err != nil {
		return CID{}, fmt.Errorf("CID version: %w", err)
	}
	buf = buf[n:]
	if version != 1 {
		return CID{}, fmt.Errorf("unsupported CID version %d", version)
	}

	codec, n, err := ReadUvarintMinimal(buf)
	if err != nil {
		return CID{}, fmt.Errorf("CID codec: %w", err)
	}
	buf = buf[n:]
	if codec != CodecDagCBOR && codec != CodecRaw {
		return CID{}, fmt.Errorf("unsupported CID codec 0x%x (only dag-cbor and raw allowed)", codec)
	}

	hashCode, n, err := ReadUvarintMinimal(buf)
	if err != nil {
		return CID{}, fmt.Errorf("CID hash code: %w", err)
	}
	buf = buf[n:]
	if hashCode != HashSHA256 {
		return CID{}, fmt.Errorf("unsupported CID hash 0x%x (only SHA-256 allowed)", hashCode)
	}

	hashLen, n, err := ReadUvarintMinimal(buf)
	if err != nil {
		return CID{}, fmt.Errorf("CID hash length: %w", err)
	}
	buf = buf[n:]
	if hashLen != 32 {
		return CID{}, fmt.Errorf("CID hash length must be 32, got %d", hashLen)
	}

	if len(buf) < 32 {
		return CID{}, fmt.Errorf("CID hash truncated: expected 32 bytes, got %d", len(buf))
	}
	if len(buf) > 32 {
		return CID{}, fmt.Errorf("CID has %d trailing bytes", len(buf)-32)
	}

	var c CID
	c.codec = uint8(codec)
	copy(c.hash[:], buf[:32])

	return c, nil
}

// ParseCIDString parses a CID from a multibase string (expects 'b' prefix for base32lower).
func ParseCIDString(s string) (CID, error) {
	if len(s) == 59 && s[0] == 'b' {
		if c, ok := parseCIDString59(s); ok {
			return c, nil
		}
	}
	if len(s) == 0 {
		return CID{}, errors.New("empty CID string")
	}
	if s[0] != 'b' {
		return CID{}, fmt.Errorf("unsupported multibase prefix %q, expected 'b'", s[0])
	}
	body := s[1:]
	decodedLen := (len(body) * 5) / 8
	var stackBuf [64]byte
	var raw []byte
	if decodedLen <= len(stackBuf) {
		raw = stackBuf[:decodedLen]
	} else {
		raw = make([]byte, decodedLen)
	}
	n, err := decodeBase32LowerStrict(raw, body)
	if err != nil {
		return CID{}, fmt.Errorf("base32 decode: %w", err)
	}
	return ParseCIDBytes(raw[:n])
}

// parseCIDString59 decodes a canonical 59-char 'b'-prefixed CIDv1 SHA-256 string
// (dag-cbor or raw) directly into a CID without intermediate stack copies.
func parseCIDString59(s string) (CID, bool) {
	_ = s[58]
	v0 := base32LowerDec[s[1]]
	v1 := base32LowerDec[s[2]]
	v2 := base32LowerDec[s[3]]
	v3 := base32LowerDec[s[4]]
	v4 := base32LowerDec[s[5]]
	v5 := base32LowerDec[s[6]]
	v6 := base32LowerDec[s[7]]
	v7 := base32LowerDec[s[8]]
	if (v0 | v1 | v2 | v3 | v4 | v5 | v6 | v7) < 0 {
		return CID{}, false
	}
	b0 := byte(v0<<3) | byte(v1>>2)
	codec := byte(v1<<6) | byte(v2<<1) | byte(v3>>4)
	b2 := byte(v3<<4) | byte(v4>>1)
	b3 := byte(v4<<7) | byte(v5<<2) | byte(v6>>3)
	if b0 != 0x01 || (codec != 0x71 && codec != 0x55) || b2 != 0x12 || b3 != 0x20 {
		return CID{}, false
	}

	var c CID
	c.codec = codec
	c.hash[0] = byte(v6<<5) | byte(v7)

	si := 9
	di := 1
	for range 6 {
		x0 := base32LowerDec[s[si]]
		x1 := base32LowerDec[s[si+1]]
		x2 := base32LowerDec[s[si+2]]
		x3 := base32LowerDec[s[si+3]]
		x4 := base32LowerDec[s[si+4]]
		x5 := base32LowerDec[s[si+5]]
		x6 := base32LowerDec[s[si+6]]
		x7 := base32LowerDec[s[si+7]]
		if (x0 | x1 | x2 | x3 | x4 | x5 | x6 | x7) < 0 {
			return CID{}, false
		}
		c.hash[di] = byte(x0<<3) | byte(x1>>2)
		c.hash[di+1] = byte(x1<<6) | byte(x2<<1) | byte(x3>>4)
		c.hash[di+2] = byte(x3<<4) | byte(x4>>1)
		c.hash[di+3] = byte(x4<<7) | byte(x5<<2) | byte(x6>>3)
		c.hash[di+4] = byte(x6<<5) | byte(x7)
		si += 8
		di += 5
	}

	t0 := base32LowerDec[s[57]]
	t1 := base32LowerDec[s[58]]
	if (t0|t1) < 0 || t1&0x03 != 0 {
		return CID{}, false
	}
	c.hash[31] = byte(t0<<3) | byte(t1>>2)
	return c, true
}

// ParseCIDPrefix parses a CID from the front of buf and returns the CID and the
// number of bytes consumed. Unlike ParseCIDBytes, this does not reject trailing bytes.
func ParseCIDPrefix(buf []byte) (CID, int, error) {
	if len(buf) == 0 {
		return CID{}, 0, errors.New("empty CID bytes")
	}

	// Fast path: CIDv1 with dag-cbor (0x71) or raw (0x55) + SHA-256 (0x12, 0x20)
	// Prefix bytes: 0x01, codec, 0x12, 0x20 followed by 32 hash bytes = 36 total.
	if len(buf) >= 36 {
		hdr := binary.BigEndian.Uint32(buf)
		if hdr == 0x01711220 || hdr == 0x01551220 {
			var c CID
			c.codec = byte(hdr >> 16)
			copy(c.hash[:], buf[4:36])
			return c, 36, nil
		}
	}

	var n, total int
	var err error

	version, n, err := ReadUvarintMinimal(buf)
	if err != nil {
		return CID{}, 0, fmt.Errorf("CID version: %w", err)
	}
	buf = buf[n:]
	total += n
	if version != 1 {
		return CID{}, 0, fmt.Errorf("unsupported CID version %d", version)
	}

	codec, n, err := ReadUvarintMinimal(buf)
	if err != nil {
		return CID{}, 0, fmt.Errorf("CID codec: %w", err)
	}
	buf = buf[n:]
	total += n
	if codec != CodecDagCBOR && codec != CodecRaw {
		return CID{}, 0, fmt.Errorf("unsupported CID codec 0x%x (only dag-cbor and raw allowed)", codec)
	}

	hashCode, n, err := ReadUvarintMinimal(buf)
	if err != nil {
		return CID{}, 0, fmt.Errorf("CID hash code: %w", err)
	}
	buf = buf[n:]
	total += n
	if hashCode != HashSHA256 {
		return CID{}, 0, fmt.Errorf("unsupported CID hash 0x%x (only SHA-256 allowed)", hashCode)
	}

	hashLen, n, err := ReadUvarintMinimal(buf)
	if err != nil {
		return CID{}, 0, fmt.Errorf("CID hash length: %w", err)
	}
	buf = buf[n:]
	total += n
	if hashLen != 32 {
		return CID{}, 0, fmt.Errorf("CID hash length must be 32, got %d", hashLen)
	}

	if len(buf) < 32 {
		return CID{}, 0, fmt.Errorf("CID hash truncated: expected 32 bytes, got %d", len(buf))
	}

	var c CID
	c.codec = uint8(codec)
	copy(c.hash[:], buf[:32])
	total += 32

	return c, total, nil
}

// Bytes returns the raw binary CID (version varint + codec varint + multihash).
func (c CID) Bytes() []byte {
	buf := make([]byte, 0, 36)
	return c.AppendBytes(buf)
}

// AppendBytes appends the raw binary CID to buf and returns the extended buffer.
// All varint values (version=1, codec, hash_code=0x12, hash_len=32) are single-byte,
// so we inline them directly instead of calling AppendUvarint 4 times.
func (c CID) AppendBytes(buf []byte) []byte {
	buf = append(buf, 0x01, c.codec, 0x12, 0x20)
	return append(buf, c.hash[:]...)
}

// String returns the base32lower multibase string representation (b-prefixed).
//
// It encodes in a single allocation. The naive form
// ("b" + base32Lower.EncodeToString(c.Bytes())) costs three allocations — the
// 36-byte Bytes() slice, the base32 result, and the "b"+ concatenation — and
// CID.String is on the per-record decode hot path (every commit's CID), where
// that was ~⅙ of all decode allocations downstream (bluesky-social/jetstream
// #142). Here we write the 'b' multibase prefix and the base32 of the fixed
// 36-byte CID body directly into one output buffer.
func (c CID) String() string {
	out := make([]byte, 59)
	out[0] = 'b'
	// 36-byte CID body: [0x01, codec, 0x12, 0x20, hash[0..31]].
	// Encode 7 chunks of 40 bits (35 bytes -> 56 chars) + 1 tail byte (2 chars).
	w0 := uint64(0x01)<<32 | uint64(c.codec)<<24 | 0x122000 | uint64(c.hash[0])
	encodeBase32Chunk8(out[1:9], w0)
	encodeBase32Chunk8(out[9:17], binary.BigEndian.Uint64(c.hash[1:9])>>24)
	encodeBase32Chunk8(out[17:25], binary.BigEndian.Uint64(c.hash[6:14])>>24)
	encodeBase32Chunk8(out[25:33], binary.BigEndian.Uint64(c.hash[11:19])>>24)
	encodeBase32Chunk8(out[33:41], binary.BigEndian.Uint64(c.hash[16:24])>>24)
	encodeBase32Chunk8(out[41:49], binary.BigEndian.Uint64(c.hash[21:29])>>24)
	wLast := binary.BigEndian.Uint64(c.hash[24:32])
	encodeBase32Chunk8(out[49:57], wLast>>8)
	b35 := byte(wLast)
	out[57] = base32LowerAlphabet[b35>>3]
	out[58] = base32LowerAlphabet[(b35<<2)&0x1f]

	// out is freshly allocated, fully written, and never mutated or aliased
	// after this point, so the zero-copy string view is safe — the same pattern
	// already used by aliasString/ReadText in this package.
	return unsafe.String(&out[0], 59)
}

// Defined returns true if this CID has been set.
func (c CID) Defined() bool {
	return c.codec != 0
}

// Equal returns true if two CIDs are identical.
func (c CID) Equal(other CID) bool {
	return c == other
}
