package cbor

import (
	"encoding/binary"
	"fmt"
	"math"
	"unicode/utf8"
	"unsafe"
)

// isValidUTF8 checks UTF-8 validity with a fast ASCII path. In ATProto/DAG-CBOR,
// the vast majority of map keys and string values are pure ASCII. Checking 8 bytes
// at a time via SWAR (and branchlessly OR-ing short tails) avoids utf8.Valid call
// overhead and byte-by-byte branching on the common ASCII path.
func isValidUTF8(b []byte) bool {
	n := len(b)
	i := 0
	for i+8 <= n {
		if binary.LittleEndian.Uint64(b[i:])&0x8080808080808080 != 0 {
			return utf8.Valid(b[i:])
		}
		i += 8
	}
	var hi byte
	for ; i < n; i++ {
		hi |= b[i]
	}
	if hi >= 0x80 {
		return utf8.Valid(b)
	}
	return true
}

// ReadHeader reads a CBOR item header at position pos, returning the major type,
// the argument value, and the new position. Validates minimal encoding.
// The fast path (info < 24, non-major-7) is inlinable.
func ReadHeader(data []byte, pos int) (byte, uint64, int, error) {
	if uint(pos) < uint(len(data)) && data[pos] < 0xe0 && data[pos]&0x1f < 24 {
		return data[pos] >> 5, uint64(data[pos] & 0x1f), pos + 1, nil
	}
	return readHeaderSlowAt(data, pos)
}

func readHeaderSlowAt(data []byte, pos int) (byte, uint64, int, error) {
	if uint(pos) >= uint(len(data)) {
		return 0, 0, 0, errUnexpectedEnd
	}
	return readHeaderSlow(data, pos, data[pos])
}

func readHeaderSlow(data []byte, pos int, b byte) (major byte, val uint64, newPos int, err error) {
	major = b >> 5
	info := b & 0x1f
	rem := len(data) - pos

	if major == 7 { // simple/float
		switch {
		case info < 24:
			return major, uint64(info), pos + 1, nil
		case info == 24:
			if rem < 2 {
				return 0, 0, 0, errTruncated
			}
			return major, uint64(data[pos+1]), pos + 2, nil
		case info == 25:
			return 0, 0, 0, fmt.Errorf("cbor: float16 not allowed in DAG-CBOR")
		case info == 26:
			return 0, 0, 0, fmt.Errorf("cbor: float32 not allowed in DAG-CBOR")
		case info == 27:
			if rem < 9 {
				return 0, 0, 0, errTruncated
			}
			return major, binary.BigEndian.Uint64(data[pos+1:]), pos + 9, nil
		case info == 31:
			return 0, 0, 0, fmt.Errorf("cbor: break stop code not allowed in DAG-CBOR")
		default:
			return 0, 0, 0, fmt.Errorf("cbor: unsupported simple value info %d", info)
		}
	}

	// For all other major types, validate minimal encoding (DAG-CBOR requirement).
	switch info {
	case 24:
		if rem < 2 {
			return 0, 0, 0, errTruncated
		}
		v := uint64(data[pos+1])
		if v < 24 {
			return 0, 0, 0, errNonMinimal
		}
		return major, v, pos + 2, nil
	case 25:
		if rem < 3 {
			return 0, 0, 0, errTruncated
		}
		v := uint64(binary.BigEndian.Uint16(data[pos+1:]))
		if v <= 0xFF {
			return 0, 0, 0, errNonMinimal
		}
		return major, v, pos + 3, nil
	case 26:
		if rem < 5 {
			return 0, 0, 0, errTruncated
		}
		v := uint64(binary.BigEndian.Uint32(data[pos+1:]))
		if v <= 0xFFFF {
			return 0, 0, 0, errNonMinimal
		}
		return major, v, pos + 5, nil
	case 27:
		if rem < 9 {
			return 0, 0, 0, errTruncated
		}
		v := binary.BigEndian.Uint64(data[pos+1:])
		if v <= 0xFFFFFFFF {
			return 0, 0, 0, errNonMinimal
		}
		return major, v, pos + 9, nil
	case 31:
		return 0, 0, 0, fmt.Errorf("cbor: indefinite length not allowed in DAG-CBOR")
	default:
		return 0, 0, 0, fmt.Errorf("cbor: unsupported additional info %d", info)
	}
}

var (
	errUnexpectedEnd   = fmt.Errorf("cbor: unexpected end of data")
	errTruncated       = fmt.Errorf("cbor: truncated")
	errNonMinimal      = fmt.Errorf("cbor: non-minimal integer encoding")
	errMapKeysUnsorted = fmt.Errorf("cbor: map keys not sorted (DAG-CBOR requires sorted keys)")
	errDuplicateMapKey = fmt.Errorf("cbor: duplicate map key")
)

// ReadMapHeader reads a CBOR map header at position pos, returns count and new position.
// The fast path for maps with 0-23 entries (single-byte header) is inlinable.
func ReadMapHeader(data []byte, pos int) (uint64, int, error) {
	if uint(pos) < uint(len(data)) && data[pos]-0xa0 < 24 {
		return uint64(data[pos] - 0xa0), pos + 1, nil
	}
	return readMapHeaderSlow(data, pos)
}

func readMapHeaderSlow(data []byte, pos int) (uint64, int, error) {
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return 0, 0, err
	}
	if major != 5 {
		return 0, 0, fmt.Errorf("cbor: expected map (major 5), got major %d", major)
	}
	return val, newPos, nil
}

// ReadArrayHeader reads a CBOR array header at position pos.
// The fast path for arrays with 0-23 elements (single-byte header) is inlinable.
func ReadArrayHeader(data []byte, pos int) (uint64, int, error) {
	if uint(pos) < uint(len(data)) && data[pos]-0x80 < 24 {
		return uint64(data[pos] - 0x80), pos + 1, nil
	}
	return readArrayHeaderSlow(data, pos)
}

func readArrayHeaderSlow(data []byte, pos int) (uint64, int, error) {
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return 0, 0, err
	}
	if major != 4 {
		return 0, 0, fmt.Errorf("cbor: expected array (major 4), got major %d", major)
	}
	return val, newPos, nil
}

// CheckArrayLen validates that an array of arrLen elements could plausibly be
// encoded in the bytes remaining after pos. Every CBOR data item occupies at
// least one byte, so an array header declaring more elements than there are
// remaining bytes is always malformed. Rejecting it before allocating the
// destination slice prevents an attacker-controlled length from triggering a
// multi-gigabyte makeslice (a fatal, unrecoverable out-of-memory) on the
// generated decode hot path. Mirrors the guard in car.NewReader.
func CheckArrayLen(arrLen uint64, data []byte, pos int) error {
	if pos <= len(data) && arrLen <= uint64(len(data)-pos) {
		return nil
	}
	return checkArrayLenSlow(arrLen, data, pos)
}

func checkArrayLenSlow(arrLen uint64, data []byte, pos int) error {
	remaining := max(len(data)-pos, 0)
	if arrLen > uint64(remaining) {
		return fmt.Errorf("cbor: array declares %d elements but only %d bytes remain", arrLen, remaining)
	}
	return nil
}

// ReadText reads a CBOR text string at position pos.
// The fast path for text strings with length 1-23 (single-byte header) avoids
// the ReadHeader call, which is the dominant cost for short string reads.
func ReadText(data []byte, pos int) (string, int, error) {
	if uint(pos) < uint(len(data)) {
		b := data[pos]
		if b >= 0x61 && b <= 0x77 { // major 3, length 1-23
			n := int(b - 0x60)
			if len(data)-pos-1 < n {
				return "", 0, fmt.Errorf("cbor: text data truncated")
			}
			end := pos + 1 + n
			if !isValidUTF8(data[pos+1 : end]) {
				return "", 0, fmt.Errorf("cbor: text string contains invalid UTF-8")
			}
			return unsafe.String(&data[pos+1], n), end, nil
		}
		if b == 0x60 { // empty text string
			return "", pos + 1, nil
		}
	}
	return readTextSlow(data, pos)
}

func readTextSlow(data []byte, pos int) (string, int, error) {
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return "", 0, err
	}
	if major != 3 {
		return "", 0, fmt.Errorf("cbor: expected text (major 3), got major %d", major)
	}
	if val > MaxSize {
		return "", 0, fmt.Errorf("cbor: text string length %d exceeds max size %d", val, MaxSize)
	}
	if val > uint64(len(data)-newPos) {
		return "", 0, fmt.Errorf("cbor: text data truncated")
	}
	n := int(val)
	end := newPos + n
	if n == 0 {
		return "", end, nil
	}
	if !isValidUTF8(data[newPos:end]) {
		return "", 0, fmt.Errorf("cbor: text string contains invalid UTF-8")
	}
	return unsafe.String(&data[newPos], n), end, nil
}

// ReadTextKey reads a CBOR text string header at position pos, returning the
// key's byte range and new position WITHOUT creating a string. UTF-8 is still
// validated because both known and unknown map keys must be valid DAG-CBOR.
func ReadTextKey(data []byte, pos int) (keyStart, keyEnd, newPos int, err error) {
	if uint(pos) < uint(len(data)) {
		b := data[pos]
		if b >= 0x60 && b <= 0x77 { // major 3, length 0-23
			n := int(b - 0x60)
			start := pos + 1
			if len(data)-start < n {
				return 0, 0, 0, fmt.Errorf("cbor: text data truncated")
			}
			end := start + n
			if !isValidUTF8(data[start:end]) {
				return 0, 0, 0, fmt.Errorf("cbor: text key contains invalid UTF-8")
			}
			return start, end, end, nil
		}
	}
	return readTextKeySlow(data, pos)
}

func readTextKeySlow(data []byte, pos int) (keyStart, keyEnd, newPos int, err error) {
	major, val, hdrEnd, err := ReadHeader(data, pos)
	if err != nil {
		return 0, 0, 0, err
	}
	if major != 3 {
		return 0, 0, 0, fmt.Errorf("cbor: expected text (major 3), got major %d", major)
	}
	if val > MaxSize {
		return 0, 0, 0, fmt.Errorf("cbor: map key length %d exceeds max size %d", val, MaxSize)
	}
	if val > uint64(len(data)-hdrEnd) {
		return 0, 0, 0, fmt.Errorf("cbor: text data truncated")
	}
	end := hdrEnd + int(val)
	if !isValidUTF8(data[hdrEnd:end]) {
		return 0, 0, 0, fmt.Errorf("cbor: text key contains invalid UTF-8")
	}
	return hdrEnd, end, end, nil
}

// CheckMapKeyOrder verifies that two consecutive DAG-CBOR text map keys are
// unique and in canonical order. The positions are byte ranges returned by
// ReadTextKey. Kept small and allocation-free so it inlines into generated decoders.
func CheckMapKeyOrder(data []byte, prevStart, prevEnd, keyStart, keyEnd int) error {
	prevLen := prevEnd - prevStart
	keyLen := keyEnd - keyStart
	if prevLen != keyLen {
		if prevLen > keyLen {
			return errMapKeysUnsorted
		}
		return nil
	}
	if string(data[prevStart:prevEnd]) < string(data[keyStart:keyEnd]) {
		return nil
	}
	if string(data[prevStart:prevEnd]) == string(data[keyStart:keyEnd]) {
		return errDuplicateMapKey
	}
	return errMapKeysUnsorted
}

// ReadBytes reads a CBOR byte string at position pos, returning a copy of the bytes.
func ReadBytes(data []byte, pos int) ([]byte, int, error) {
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return nil, 0, err
	}
	if major != 2 {
		return nil, 0, fmt.Errorf("cbor: expected bytes (major 2), got major %d", major)
	}
	if val > MaxSize {
		return nil, 0, fmt.Errorf("cbor: byte string length %d exceeds max size %d", val, MaxSize)
	}
	if val > uint64(len(data)-newPos) {
		return nil, 0, fmt.Errorf("cbor: bytes data truncated")
	}
	end := newPos + int(val)
	out := make([]byte, val)
	copy(out, data[newPos:end])
	return out, end, nil
}

// ReadBytesNoCopy reads a CBOR byte string at position pos, returning a sub-slice
// of data without copying. The caller must not modify the returned slice.
func ReadBytesNoCopy(data []byte, pos int) ([]byte, int, error) {
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return nil, 0, err
	}
	if major != 2 {
		return nil, 0, fmt.Errorf("cbor: expected bytes (major 2), got major %d", major)
	}
	if val > MaxSize {
		return nil, 0, fmt.Errorf("cbor: byte string length %d exceeds max size %d", val, MaxSize)
	}
	if val > uint64(len(data)-newPos) {
		return nil, 0, fmt.Errorf("cbor: bytes data truncated")
	}
	end := newPos + int(val)
	return data[newPos:end], end, nil
}

// ReadUint reads a CBOR unsigned integer at position pos.
func ReadUint(data []byte, pos int) (uint64, int, error) {
	if uint(pos) < uint(len(data)) && data[pos] < 24 {
		return uint64(data[pos]), pos + 1, nil
	}
	return readUintSlow(data, pos)
}

func readUintSlow(data []byte, pos int) (uint64, int, error) {
	if uint(pos) >= uint(len(data)) {
		return 0, 0, errUnexpectedEnd
	}
	b := data[pos]
	rem := len(data) - pos
	switch b {
	case 24:
		if rem < 2 {
			return 0, 0, errTruncated
		}
		v := uint64(data[pos+1])
		if v < 24 {
			return 0, 0, errNonMinimal
		}
		return v, pos + 2, nil
	case 25:
		if rem < 3 {
			return 0, 0, errTruncated
		}
		v := uint64(binary.BigEndian.Uint16(data[pos+1:]))
		if v <= 0xFF {
			return 0, 0, errNonMinimal
		}
		return v, pos + 3, nil
	case 26:
		if rem < 5 {
			return 0, 0, errTruncated
		}
		v := uint64(binary.BigEndian.Uint32(data[pos+1:]))
		if v <= 0xFFFF {
			return 0, 0, errNonMinimal
		}
		return v, pos + 5, nil
	case 27:
		if rem < 9 {
			return 0, 0, errTruncated
		}
		v := binary.BigEndian.Uint64(data[pos+1:])
		if v <= 0xFFFFFFFF {
			return 0, 0, errNonMinimal
		}
		return v, pos + 9, nil
	}
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return 0, 0, err
	}
	if major != 0 {
		return 0, 0, fmt.Errorf("cbor: expected uint (major 0), got major %d", major)
	}
	return val, newPos, nil
}

// ReadInt reads a CBOR integer (signed) at position pos.
func ReadInt(data []byte, pos int) (int64, int, error) {
	if uint(pos) < uint(len(data)) && data[pos] < 24 {
		return int64(data[pos]), pos + 1, nil
	}
	return readIntSlow(data, pos)
}

func readIntSlow(data []byte, pos int) (int64, int, error) {
	if uint(pos) >= uint(len(data)) {
		return 0, 0, errUnexpectedEnd
	}
	b := data[pos]
	if b-0x20 < 24 {
		return -1 - int64(b-0x20), pos + 1, nil
	}
	rem := len(data) - pos
	switch b {
	case 24:
		if rem < 2 {
			return 0, 0, errTruncated
		}
		v := uint64(data[pos+1])
		if v < 24 {
			return 0, 0, errNonMinimal
		}
		return int64(v), pos + 2, nil
	case 25:
		if rem < 3 {
			return 0, 0, errTruncated
		}
		v := uint64(binary.BigEndian.Uint16(data[pos+1:]))
		if v <= 0xFF {
			return 0, 0, errNonMinimal
		}
		return int64(v), pos + 3, nil
	case 26:
		if rem < 5 {
			return 0, 0, errTruncated
		}
		v := uint64(binary.BigEndian.Uint32(data[pos+1:]))
		if v <= 0xFFFF {
			return 0, 0, errNonMinimal
		}
		return int64(v), pos + 5, nil
	case 27:
		if rem < 9 {
			return 0, 0, errTruncated
		}
		v := binary.BigEndian.Uint64(data[pos+1:])
		if v <= 0xFFFFFFFF {
			return 0, 0, errNonMinimal
		}
		if v > math.MaxInt64 {
			return 0, 0, fmt.Errorf("cbor: uint %d overflows int64", v)
		}
		return int64(v), pos + 9, nil
	}
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return 0, 0, err
	}
	switch major {
	case 0: // unsigned
		if val > math.MaxInt64 {
			return 0, 0, fmt.Errorf("cbor: uint %d overflows int64", val)
		}
		return int64(val), newPos, nil
	case 1: // negative
		if val > math.MaxInt64 {
			return 0, 0, fmt.Errorf("cbor: negative int overflow")
		}
		return -1 - int64(val), newPos, nil
	default:
		return 0, 0, fmt.Errorf("cbor: expected int (major 0 or 1), got major %d", major)
	}
}

// ReadBool reads a CBOR boolean at position pos.
func ReadBool(data []byte, pos int) (bool, int, error) {
	if uint(pos) < uint(len(data)) && (data[pos]&^1) == 0xf4 {
		return data[pos] == 0xf5, pos + 1, nil
	}
	return readBoolSlow(data, pos)
}

func readBoolSlow(data []byte, pos int) (bool, int, error) {
	if uint(pos) >= uint(len(data)) {
		return false, 0, errUnexpectedEnd
	}
	return false, 0, fmt.Errorf("cbor: expected boolean, got 0x%02x", data[pos])
}

// ReadFloat64 reads a CBOR float64 at position pos.
// Only accepts float64 (additional info 27, 0xfb prefix). Rejects NaN and Infinity
// per DAG-CBOR rules.
func ReadFloat64(data []byte, pos int) (float64, int, error) {
	if uint(pos) >= uint(len(data)) {
		return 0, 0, fmt.Errorf("cbor: unexpected end of data")
	}
	if data[pos] != 0xfb { // major 7, additional info 27 (float64)
		return 0, 0, fmt.Errorf("cbor: expected float64 (0xfb), got 0x%02x", data[pos])
	}
	if len(data)-pos < 9 {
		return 0, 0, fmt.Errorf("cbor: truncated float64")
	}
	bits := binary.BigEndian.Uint64(data[pos+1:])
	f := math.Float64frombits(bits)
	if math.IsNaN(f) {
		return 0, 0, fmt.Errorf("cbor: NaN not allowed in DAG-CBOR")
	}
	if math.IsInf(f, 0) {
		return 0, 0, fmt.Errorf("cbor: Infinity not allowed in DAG-CBOR")
	}
	return f, pos + 9, nil
}

// ReadCIDLink reads a DAG-CBOR CID link (tag 42) at position pos.
func ReadCIDLink(data []byte, pos int) (CID, int, error) {
	// Fast path: standard CID link = 41 bytes total:
	//   0xd8, 0x2a (tag 42) + 0x58, 0x25 (bytes len 37) + 0x00 (prefix)
	//   + 0x01 (CIDv1) + codec + 0x12 (SHA-256) + 0x20 (32) + 32 hash bytes
	if uint(pos) < uint(len(data)) && len(data)-pos >= 41 {
		prefix := binary.BigEndian.Uint64(data[pos:])
		if prefix&^uint64(0xff00) == 0xd82a582500010012 && data[pos+8] == 0x20 {
			codec := byte(prefix >> 8)
			if codec == 0x71 || codec == 0x55 { // dag-cbor or raw
				end := pos + 41
				var c CID
				c.codec = codec
				copy(c.hash[:], data[pos+9:end])
				return c, end, nil
			}
		}
	}
	return readCIDLinkSlow(data, pos)
}

func readCIDLinkSlow(data []byte, pos int) (CID, int, error) {
	// Tag 42: 0xd8 0x2a
	if uint(pos) >= uint(len(data)) || len(data)-pos < 2 || data[pos] != 0xd8 || data[pos+1] != 0x2a {
		return CID{}, 0, fmt.Errorf("cbor: expected tag 42 at pos %d", pos)
	}
	pos += 2

	// Byte string header.
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return CID{}, 0, err
	}
	if major != 2 {
		return CID{}, 0, fmt.Errorf("cbor: expected bytes in CID link")
	}
	if val > uint64(len(data)-newPos) {
		return CID{}, 0, fmt.Errorf("cbor: CID link data truncated")
	}
	if val > MaxSize {
		return CID{}, 0, fmt.Errorf("cbor: CID byte string length %d exceeds max size %d", val, MaxSize)
	}
	if val > uint64(math.MaxInt) {
		return CID{}, 0, fmt.Errorf("cbor: CID byte string length exceeds platform int size")
	}
	n := int(val)
	end := newPos + n

	// First byte must be 0x00 (CID prefix).
	if n < 2 || data[newPos] != 0x00 {
		return CID{}, 0, fmt.Errorf("cbor: invalid CID link prefix")
	}

	cid, err := ParseCIDBytes(data[newPos+1 : end])
	if err != nil {
		return CID{}, 0, err
	}
	return cid, end, nil
}

// ReadNull checks for a CBOR null at position pos and returns the new position.
func ReadNull(data []byte, pos int) (int, error) {
	if uint(pos) < uint(len(data)) && data[pos] == 0xf6 {
		return pos + 1, nil
	}
	return readNullSlow(data, pos)
}

func readNullSlow(data []byte, pos int) (int, error) {
	if uint(pos) >= uint(len(data)) {
		return 0, errUnexpectedEnd
	}
	return 0, fmt.Errorf("cbor: expected null (0xf6), got 0x%02x", data[pos])
}

// IsNull returns true if the byte at pos is CBOR null (0xf6).
func IsNull(data []byte, pos int) bool {
	return uint(pos) < uint(len(data)) && data[pos] == 0xf6
}

// SkipValue skips one complete CBOR value at position pos, returns new position.
// Scalars are handled inline without allocating a container stack; nested
// containers use an iterative stack-allocated counter array.
func SkipValue(data []byte, pos int) (int, error) {
	if uint(pos) >= uint(len(data)) {
		return 0, fmt.Errorf("cbor: unexpected end of data")
	}

	// Fast path for top-level scalar values (avoids zeroing the container stack).
	b := data[pos]
	major := b >> 5
	if major != 4 && major != 5 {
		if MaxDepth < 1 || MaxDepth > 1024 {
			return 0, fmt.Errorf("cbor: invalid MaxDepth %d", MaxDepth)
		}
		return skipScalar(data, pos)
	}
	return skipContainer(data, pos, true)
}

func skipScalar(data []byte, pos int) (int, error) {
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return 0, err
	}
	switch major {
	case 0:
		if val > math.MaxInt64 {
			return 0, fmt.Errorf("cbor: unsigned integer exceeds int64 range")
		}
		return newPos, nil
	case 1:
		if val > math.MaxInt64 {
			return 0, fmt.Errorf("cbor: negative integer overflow")
		}
		return newPos, nil
	case 2, 3:
		if val > MaxSize {
			return 0, fmt.Errorf("cbor: %s length %d exceeds max size %d", cborTypeName(major), val, MaxSize)
		}
		if val > uint64(len(data)-newPos) {
			return 0, fmt.Errorf("cbor: %s truncated", cborTypeName(major))
		}
		end := newPos + int(val)
		if major == 3 && !isValidUTF8(data[newPos:end]) {
			return 0, fmt.Errorf("cbor: text string contains invalid UTF-8")
		}
		return end, nil
	case 6:
		if val != tagCIDLink {
			return 0, fmt.Errorf("cbor: unsupported tag %d, only tag 42 allowed in DAG-CBOR", val)
		}
		_, newPos, err = ReadCIDLink(data, pos)
		return newPos, err
	case 7:
		switch data[pos] & 0x1f {
		case 20, 21, 22:
			return newPos, nil
		case 27:
			_, newPos, err = ReadFloat64(data, pos)
			return newPos, err
		default:
			return 0, fmt.Errorf("cbor: unsupported simple value info %d", data[pos]&0x1f)
		}
	default:
		return 0, fmt.Errorf("cbor: unknown major type %d", major)
	}
}

func skipContainer(data []byte, pos int, allowFloats bool) (int, error) {
	type skipFrame struct {
		remaining uint64
		prevStart int
		prevEnd   int
		isMap     bool
	}

	// MaxDepth is mutable, so validate it and use a bounded parent stack.
	stackLen := MaxDepth
	if stackLen < 1 || stackLen > 1024 {
		return 0, fmt.Errorf("cbor: invalid MaxDepth %d", MaxDepth)
	}
	// Most real-world CBOR containers nest <= 16 levels deep; avoid zeroing a
	// 4 KB stack array unless nesting actually exceeds 16.
	var smallStack [16]skipFrame
	stack := smallStack[:min(stackLen, len(smallStack))]
	depth := 0
	current := skipFrame{remaining: 1}

	for {
		for current.remaining == 0 {
			if depth == 0 {
				return pos, nil
			}
			depth--
			current = stack[depth]
		}
		current.remaining--

		if uint(pos) >= uint(len(data)) {
			return 0, fmt.Errorf("cbor: unexpected end of data")
		}

		if current.isMap && current.remaining%2 == 1 {
			// Fast path for short text keys (length 0-23).
			b := data[pos]
			var newPos, end int
			if b >= 0x60 && b <= 0x77 {
				n := int(b - 0x60)
				if uint64(n) > MaxSize {
					return 0, fmt.Errorf("cbor: map key length %d exceeds max size %d", n, MaxSize)
				}
				newPos = pos + 1
				if len(data)-newPos < n {
					return 0, fmt.Errorf("cbor: map key truncated")
				}
				end = newPos + n
			} else {
				major, val, np, err := ReadHeader(data, pos)
				if err != nil {
					return 0, err
				}
				if major != 3 {
					return 0, fmt.Errorf("cbor: map key must be text string, got major type %d", major)
				}
				if val > MaxSize {
					return 0, fmt.Errorf("cbor: map key length %d exceeds max size %d", val, MaxSize)
				}
				if val > uint64(len(data)-np) {
					return 0, fmt.Errorf("cbor: map key truncated")
				}
				newPos = np
				end = np + int(val)
			}
			if !isValidUTF8(data[newPos:end]) {
				return 0, fmt.Errorf("cbor: map key contains invalid UTF-8")
			}
			// prevStart == 0 means "no previous key": a key payload always
			// sits after its map header, so a real key never starts at 0.
			if current.prevStart != 0 {
				if err := CheckMapKeyOrder(data, current.prevStart, current.prevEnd, newPos, end); err != nil {
					return 0, err
				}
			}
			current.prevStart, current.prevEnd = newPos, end
			pos = end
			continue
		}

		// ReadHeader validates minimal encoding and rejects indefinite lengths,
		// float16/32, and unsupported simple-value encodings.
		major, val, newPos, err := ReadHeader(data, pos)
		if err != nil {
			return 0, err
		}

		switch major {
		case 0:
			if val > math.MaxInt64 {
				return 0, fmt.Errorf("cbor: unsigned integer exceeds int64 range")
			}
			pos = newPos
		case 1:
			if val > math.MaxInt64 {
				return 0, fmt.Errorf("cbor: negative integer overflow")
			}
			pos = newPos
		case 2, 3: // bytes, text
			if val > MaxSize {
				return 0, fmt.Errorf("cbor: %s length %d exceeds max size %d", cborTypeName(major), val, MaxSize)
			}
			if val > uint64(len(data)-newPos) {
				return 0, fmt.Errorf("cbor: %s truncated", cborTypeName(major))
			}
			end := newPos + int(val)
			if major == 3 && !isValidUTF8(data[newPos:end]) {
				return 0, fmt.Errorf("cbor: text string contains invalid UTF-8")
			}
			pos = end
		case 4: // array
			if val > MaxSize {
				return 0, fmt.Errorf("cbor: array length %d exceeds max size %d", val, MaxSize)
			}
			if val > uint64(len(data)-newPos) {
				return 0, fmt.Errorf("cbor: array length exceeds remaining input")
			}
			if depth >= stackLen {
				return 0, fmt.Errorf("cbor: exceeded max nesting depth of %d", MaxDepth)
			}
			if depth >= len(stack) {
				grown := make([]skipFrame, stackLen)
				copy(grown, stack)
				stack = grown
			}
			stack[depth] = current
			depth++
			current = skipFrame{remaining: val}
			pos = newPos
		case 5: // map
			if val > MaxSize {
				return 0, fmt.Errorf("cbor: map length %d exceeds max size %d", val, MaxSize)
			}
			if val > uint64(len(data)-newPos)/2 {
				return 0, fmt.Errorf("cbor: map length exceeds remaining input")
			}
			if depth >= stackLen {
				return 0, fmt.Errorf("cbor: exceeded max nesting depth of %d", MaxDepth)
			}
			if depth >= len(stack) {
				grown := make([]skipFrame, stackLen)
				copy(grown, stack)
				stack = grown
			}
			stack[depth] = current
			depth++
			current = skipFrame{remaining: val * 2, isMap: true}
			pos = newPos
		case 6: // tag
			if val != tagCIDLink {
				return 0, fmt.Errorf("cbor: unsupported tag %d, only tag 42 allowed in DAG-CBOR", val)
			}
			_, pos, err = ReadCIDLink(data, pos)
			if err != nil {
				return 0, err
			}
		case 7:
			switch data[pos] & 0x1f {
			case 20, 21, 22:
				pos = newPos
			case 27:
				if !allowFloats {
					return 0, fmt.Errorf("cbor: floating-point values are not allowed in ATProto records")
				}
				_, pos, err = ReadFloat64(data, pos)
				if err != nil {
					return 0, err
				}
			default:
				return 0, fmt.Errorf("cbor: unsupported simple value info %d", data[pos]&0x1f)
			}
		default:
			return 0, fmt.Errorf("cbor: unknown major type %d", major)
		}
	}
}

func cborTypeName(major byte) string {
	switch major {
	case 2:
		return "byte string"
	case 3:
		return "text string"
	default:
		return "value"
	}
}

// PeekType reads a CBOR map, finds the "$type" key, and returns its string value.
// The map position is not advanced — this is meant for peeking into union data.
// Uses direct byte comparison to avoid allocating strings for non-matching keys.
func PeekType(data []byte) (string, error) {
	return PeekTypeAt(data, 0)
}

// PeekTypeAt reads a CBOR map starting at pos, finds the "$type" key, and
// returns its string value. Like PeekType but works at an arbitrary offset.
// Uses ReadTextKey to avoid ReadHeader overhead on the common path.
func PeekTypeAt(data []byte, pos int) (string, error) {
	count, pos, err := ReadMapHeader(data, pos)
	if err != nil {
		return "", err
	}
	for range count {
		keyStart, keyEnd, newPos, err := ReadTextKey(data, pos)
		if err != nil {
			return "", err
		}
		// Compare key bytes directly. Go optimizes string(b) == "literal"
		// to avoid allocation.
		if string(data[keyStart:keyEnd]) == "$type" {
			typ, _, err := ReadText(data, newPos)
			return typ, err
		}
		pos, err = SkipValue(data, newPos)
		if err != nil {
			return "", err
		}
	}
	return "", fmt.Errorf("cbor: no $type field in map")
}
