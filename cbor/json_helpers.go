package cbor

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"unicode/utf8"
)

// --- JSON Encoding Helpers ---

// jsonSafeASCII[b] is true for ASCII bytes that need no escaping in JSON
// (matching encoding/json HTML-safe rules: excludes <0x20, '"', '\\', '<', '>', '&').
var jsonSafeASCII = func() [256]bool {
	var t [256]bool
	for b := 0x20; b < 0x80; b++ {
		t[b] = true
	}
	t['"'] = false
	t['\\'] = false
	t['<'] = false
	t['>'] = false
	t['&'] = false
	return t
}()

// jsonStringFastChar[b] is true for bytes that can appear unescaped in a JSON
// string (everything >= 0x20 except '"' and '\\').
var jsonStringFastChar = func() [256]bool {
	var t [256]bool
	for b := 0x20; b < 256; b++ {
		t[b] = true
	}
	t['"'] = false
	t['\\'] = false
	return t
}()

// hexDecodeTable maps ASCII hex digits to 0..15, or -1 for invalid bytes.
var hexDecodeTable = func() [256]int8 {
	var t [256]int8
	for i := range t {
		t[i] = -1
	}
	for c := byte('0'); c <= '9'; c++ {
		t[c] = int8(c - '0')
	}
	for c := byte('a'); c <= 'f'; c++ {
		t[c] = int8(c - 'a' + 10)
	}
	for c := byte('A'); c <= 'F'; c++ {
		t[c] = int8(c - 'A' + 10)
	}
	return t
}()

// parseHex4 parses 4 ASCII hex digits into a uint16 without allocating.
func parseHex4(b []byte) (rune, bool) {
	h0 := hexDecodeTable[b[0]]
	h1 := hexDecodeTable[b[1]]
	h2 := hexDecodeTable[b[2]]
	h3 := hexDecodeTable[b[3]]
	if (h0 | h1 | h2 | h3) < 0 {
		return 0, false
	}
	return rune(h0)<<12 | rune(h1)<<8 | rune(h2)<<4 | rune(h3), true
}

// AppendJSONString appends a JSON-encoded string (with quotes and escaping) to buf.
// Matches encoding/json escaping: control chars, ", \, and HTML-unsafe <, >, &.
func AppendJSONString(buf []byte, s string) []byte {
	n := len(s)
	i := 0
	for i+4 <= n {
		if jsonSafeASCII[s[i]] && jsonSafeASCII[s[i+1]] && jsonSafeASCII[s[i+2]] && jsonSafeASCII[s[i+3]] {
			i += 4
			continue
		}
		break
	}
	for i < n && jsonSafeASCII[s[i]] {
		i++
	}
	if i == n {
		// Fast path: entire string is safe ASCII; grow once and copy in one shot.
		buf = slices.Grow(buf, n+2)
		start := len(buf)
		buf = buf[:start+n+2]
		buf[start] = '"'
		copy(buf[start+1:], s)
		buf[start+1+n] = '"'
		return buf
	}

	buf = append(buf, '"')
	start := 0
	for i < n {
		b := s[i]
		if jsonSafeASCII[b] {
			i++
			continue
		}
		if start < i {
			buf = append(buf, s[start:i]...)
		}
		switch {
		case b == '"':
			buf = append(buf, '\\', '"')
			i++
		case b == '\\':
			buf = append(buf, '\\', '\\')
			i++
		case b < 0x20:
			switch b {
			case '\b':
				buf = append(buf, '\\', 'b')
			case '\f':
				buf = append(buf, '\\', 'f')
			case '\n':
				buf = append(buf, '\\', 'n')
			case '\r':
				buf = append(buf, '\\', 'r')
			case '\t':
				buf = append(buf, '\\', 't')
			default:
				buf = append(buf, '\\', 'u', '0', '0', hexDigit(b>>4), hexDigit(b&0xf))
			}
			i++
		case b == '<' || b == '>' || b == '&':
			buf = append(buf, '\\', 'u', '0', '0', hexDigit(b>>4), hexDigit(b&0xf))
			i++
		default:
			r, size := utf8.DecodeRuneInString(s[i:])
			if r == utf8.RuneError && size == 1 {
				buf = append(buf, '\\', 'u', 'f', 'f', 'f', 'd')
			} else {
				buf = append(buf, s[i:i+size]...)
			}
			i += size
		}
		start = i
	}
	if start < n {
		buf = append(buf, s[start:]...)
	}
	buf = append(buf, '"')
	return buf
}

func hexDigit(b byte) byte {
	const hex = "0123456789abcdef"
	return hex[b&0xf]
}

// AppendJSONInt appends a JSON integer to buf.
func AppendJSONInt(buf []byte, n int64) []byte {
	return strconv.AppendInt(buf, n, 10)
}

// AppendJSONBool appends a JSON boolean to buf.
func AppendJSONBool(buf []byte, b bool) []byte {
	if b {
		return append(buf, "true"...)
	}
	return append(buf, "false"...)
}

// AppendJSONNull appends the JSON null literal to buf.
func AppendJSONNull(buf []byte) []byte {
	return append(buf, "null"...)
}

// AppendJSONBytes appends the AT Protocol JSON representation of a lexicon
// "bytes" value: the sentinel object {"$bytes":"<base64>"} with unpadded
// standard base64, matching the data-model spec and the generic ToJSON
// converter. A bare base64 string is NOT spec-compliant and is rejected by
// conformant decoders.
func AppendJSONBytes(buf []byte, data []byte) []byte {
	encLen := base64.RawStdEncoding.EncodedLen(len(data))
	buf = slices.Grow(buf, len(`{"$bytes":""}`)+encLen)
	buf = append(buf, `{"$bytes":"`...)
	start := len(buf)
	buf = buf[:start+encLen]
	base64.RawStdEncoding.Encode(buf[start:], data)
	buf = append(buf, '"', '}')
	return buf
}

// ReadJSONBytesObject reads the AT Protocol JSON representation of a lexicon
// "bytes" value: the sentinel object {"$bytes":"<base64>"}. It returns the
// decoded bytes and the position after the closing brace. Anything other than
// an object with exactly the single "$bytes" string key is rejected (no silent
// fallback to a bare string).
func ReadJSONBytesObject(data []byte, pos int) ([]byte, int, error) {
	pos, err := ReadJSONObjectStart(data, pos)
	if err != nil {
		return nil, 0, err
	}
	key, pos, err := ReadJSONKeyBytes(data, pos)
	if err != nil {
		return nil, 0, err
	}
	if string(key) != "$bytes" {
		return nil, 0, fmt.Errorf("json: expected $bytes key, got %q", key)
	}
	rawBytes, pos, err := readJSONStringBytes(data, pos)
	if err != nil {
		return nil, 0, err
	}
	decoded := make([]byte, base64.RawStdEncoding.DecodedLen(len(rawBytes)))
	n, err := base64.RawStdEncoding.Decode(decoded, rawBytes)
	if err != nil {
		return nil, 0, fmt.Errorf("json: invalid $bytes base64: %w", err)
	}
	decoded = decoded[:n]
	newPos, ok := ReadJSONObjectEnd(data, pos)
	if !ok {
		return nil, 0, fmt.Errorf("json: expected '}' after $bytes value at pos %d", pos)
	}
	return decoded, newPos, nil
}

// --- JSON Decoding Helpers ---

// SkipJSONWS skips whitespace in data starting at pos.
func SkipJSONWS(data []byte, pos int) int {
	return skipWS(data, pos)
}

// SkipJSONValue skips a JSON value starting at pos, returning the position after it.
func SkipJSONValue(data []byte, pos int) (int, error) {
	pos = skipWS(data, pos)
	return skipJSONValue(data, pos)
}

// SkipJSONComma skips an optional comma and whitespace.
func SkipJSONComma(data []byte, pos int) int {
	pos = skipWS(data, pos)
	if pos < len(data) && data[pos] == ',' {
		pos++
		pos = skipWS(data, pos)
	}
	return pos
}

// ReadJSONObjectStart reads '{' and returns position after it (with whitespace skipped).
func ReadJSONObjectStart(data []byte, pos int) (int, error) {
	pos = skipWS(data, pos)
	if pos >= len(data) || data[pos] != '{' {
		return 0, fmt.Errorf("json: expected '{' at pos %d", pos)
	}
	return skipWS(data, pos+1), nil
}

// ReadJSONObjectEnd checks if the current position is '}'. Returns (newPos, true) if found.
func ReadJSONObjectEnd(data []byte, pos int) (int, bool) {
	pos = skipWS(data, pos)
	if pos < len(data) && data[pos] == '}' {
		return pos + 1, true
	}
	return pos, false
}

// ReadJSONKey reads a JSON object key and the following colon.
// Returns the unescaped key string and position after the colon.
func ReadJSONKey(data []byte, pos int) (string, int, error) {
	pos = skipWS(data, pos)
	key, pos, err := ReadJSONString(data, pos)
	if err != nil {
		return "", 0, err
	}
	pos = skipWS(data, pos)
	if pos >= len(data) || data[pos] != ':' {
		return "", 0, fmt.Errorf("json: expected ':' after key at pos %d", pos)
	}
	return key, skipWS(data, pos+1), nil
}

// ReadJSONKeyBytes reads a JSON object key and the following colon without
// allocating a string when the key contains no escapes (returning a sub-slice
// of data). Callers may dispatch with `switch string(key)` at zero allocation cost.
func ReadJSONKeyBytes(data []byte, pos int) ([]byte, int, error) {
	key, pos, err := readJSONStringBytes(data, pos)
	if err != nil {
		return nil, 0, err
	}
	pos = skipWS(data, pos)
	if pos >= len(data) || data[pos] != ':' {
		return nil, 0, fmt.Errorf("json: expected ':' after key at pos %d", pos)
	}
	return key, skipWS(data, pos+1), nil
}

// ReadJSONArrayStart reads '[' and returns position after it.
func ReadJSONArrayStart(data []byte, pos int) (int, error) {
	pos = skipWS(data, pos)
	if pos >= len(data) || data[pos] != '[' {
		return 0, fmt.Errorf("json: expected '[' at pos %d", pos)
	}
	return skipWS(data, pos+1), nil
}

// ReadJSONArrayEnd checks if the current position is ']'. Returns (newPos, true) if found.
func ReadJSONArrayEnd(data []byte, pos int) (int, bool) {
	pos = skipWS(data, pos)
	if pos < len(data) && data[pos] == ']' {
		return pos + 1, true
	}
	return pos, false
}

// scanJSONStringFast advances pos past unescaped JSON string bytes (>= 0x20,
// excluding '"' and '\\') 8 bytes at a time via SWAR.
func scanJSONStringFast(data []byte, pos int) int {
	const (
		lo = 0x0101010101010101
		sp = 0x2020202020202020
		hi = 0x8080808080808080
	)
	for pos+8 <= len(data) {
		w := binary.LittleEndian.Uint64(data[pos:])
		xq := w ^ 0x2222222222222222
		xb := w ^ 0x5c5c5c5c5c5c5c5c
		mask := ((w-sp)&^w | (xq-lo)&^xq | (xb-lo)&^xb) & hi
		if mask != 0 {
			return pos + int(uint(bits.TrailingZeros64(mask))>>3)
		}
		pos += 8
	}
	for pos < len(data) && jsonStringFastChar[data[pos]] {
		pos++
	}
	return pos
}

func readJSONStringBytes(data []byte, pos int) ([]byte, int, error) {
	pos = skipWS(data, pos)
	if pos >= len(data) || data[pos] != '"' {
		return nil, 0, fmt.Errorf("json: expected '\"' at pos %d", pos)
	}
	pos++ // skip opening '"'
	start := pos
	pos = scanJSONStringFast(data, pos)
	if pos < len(data) {
		switch data[pos] {
		case '"':
			return data[start:pos], pos + 1, nil
		case '\\':
			s, end, err := readJSONStringSlow(data, start, pos)
			if err != nil {
				return nil, 0, err
			}
			return []byte(s), end, nil
		default:
			return nil, 0, fmt.Errorf("json: unescaped control character 0x%02x in string", data[pos])
		}
	}
	return nil, 0, fmt.Errorf("json: unterminated string")
}

// ReadJSONString reads a JSON string value starting at pos (which must be '"').
// Returns the unescaped string value and position after the closing '"'.
func ReadJSONString(data []byte, pos int) (string, int, error) {
	pos = skipWS(data, pos)
	if pos >= len(data) || data[pos] != '"' {
		return "", 0, fmt.Errorf("json: expected '\"' at pos %d", pos)
	}
	pos++ // skip opening '"'

	// Fast path: no escapes.
	start := pos
	pos = scanJSONStringFast(data, pos)
	if pos < len(data) {
		switch data[pos] {
		case '"':
			return string(data[start:pos]), pos + 1, nil
		case '\\':
			return readJSONStringSlow(data, start, pos)
		default:
			return "", 0, fmt.Errorf("json: unescaped control character 0x%02x in string", data[pos])
		}
	}
	return "", 0, fmt.Errorf("json: unterminated string")
}

func readJSONStringSlow(data []byte, start, pos int) (string, int, error) {
	// Slow path: has escapes. Kept in a separate function so the 128-byte
	// stack buffer is not zeroed on the fast (no-escape) path.
	var stackBuf [128]byte
	buf := append(stackBuf[:0], data[start:pos]...)
	for pos < len(data) {
		c := data[pos]
		if c == '"' {
			return string(buf), pos + 1, nil
		}
		if c < 0x20 {
			return "", 0, fmt.Errorf("json: unescaped control character 0x%02x in string", c)
		}
		if c == '\\' {
			pos++
			if pos >= len(data) {
				return "", 0, fmt.Errorf("json: unterminated escape")
			}
			switch data[pos] {
			case '"', '\\', '/':
				buf = append(buf, data[pos])
			case 'b':
				buf = append(buf, '\b')
			case 'f':
				buf = append(buf, '\f')
			case 'n':
				buf = append(buf, '\n')
			case 'r':
				buf = append(buf, '\r')
			case 't':
				buf = append(buf, '\t')
			case 'u':
				if pos+4 >= len(data) {
					return "", 0, fmt.Errorf("json: truncated \\u escape")
				}
				codepoint, ok := parseHex4(data[pos+1 : pos+5])
				if !ok {
					return "", 0, fmt.Errorf("json: invalid \\u escape")
				}
				pos += 4
				// Handle surrogate pairs.
				if codepoint >= 0xD800 && codepoint <= 0xDBFF {
					if pos+6 < len(data) && data[pos+1] == '\\' && data[pos+2] == 'u' {
						if r2, ok2 := parseHex4(data[pos+3 : pos+7]); ok2 && r2 >= 0xDC00 && r2 <= 0xDFFF {
							codepoint = 0x10000 + (codepoint-0xD800)*0x400 + (r2 - 0xDC00)
							pos += 6
						}
					}
				}
				buf = utf8.AppendRune(buf, codepoint)
			default:
				return "", 0, fmt.Errorf("json: invalid escape '\\%c'", data[pos])
			}
			pos++
			continue
		}
		buf = append(buf, c)
		pos++
	}
	return "", 0, fmt.Errorf("json: unterminated string")
}

// ReadJSONInt reads a JSON integer starting at pos.
func ReadJSONInt(data []byte, pos int) (int64, int, error) {
	pos = skipWS(data, pos)
	start := pos
	neg := false
	if pos < len(data) && data[pos] == '-' {
		neg = true
		pos++
	}
	digitStart := pos
	var acc uint64
	limit := uint64(math.MaxInt64)
	if neg {
		limit = math.MaxInt64 + 1 // 1 << 63
	}
	for pos < len(data) {
		d := data[pos] - '0'
		if d > 9 {
			break
		}
		if acc > (limit-uint64(d))/10 {
			return 0, 0, fmt.Errorf("json: invalid integer at pos %d: value out of range", start)
		}
		acc = acc*10 + uint64(d)
		pos++
	}
	if pos == digitStart {
		return 0, 0, fmt.Errorf("json: expected integer at pos %d", start)
	}
	if neg {
		return -int64(acc), pos, nil
	}
	return int64(acc), pos, nil
}

// ReadJSONFloat reads a JSON number (including decimals) starting at pos.
func ReadJSONFloat(data []byte, pos int) (float64, int, error) {
	pos = skipWS(data, pos)
	start := pos
	// Skip sign.
	if pos < len(data) && data[pos] == '-' {
		pos++
	}
	// Skip digits.
	for pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
		pos++
	}
	// Skip decimal.
	if pos < len(data) && data[pos] == '.' {
		pos++
		for pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
			pos++
		}
	}
	// Skip exponent.
	if pos < len(data) && (data[pos] == 'e' || data[pos] == 'E') {
		pos++
		if pos < len(data) && (data[pos] == '+' || data[pos] == '-') {
			pos++
		}
		for pos < len(data) && data[pos] >= '0' && data[pos] <= '9' {
			pos++
		}
	}
	if pos == start {
		return 0, 0, fmt.Errorf("json: expected number at pos %d", start)
	}
	f, err := strconv.ParseFloat(string(data[start:pos]), 64)
	if err != nil {
		return 0, 0, fmt.Errorf("json: invalid number at pos %d: %w", start, err)
	}
	return f, pos, nil
}

// ReadJSONBool reads a JSON boolean starting at pos.
func ReadJSONBool(data []byte, pos int) (bool, int, error) {
	pos = skipWS(data, pos)
	if pos+4 <= len(data) && string(data[pos:pos+4]) == "true" {
		return true, pos + 4, nil
	}
	if pos+5 <= len(data) && string(data[pos:pos+5]) == "false" {
		return false, pos + 5, nil
	}
	return false, 0, fmt.Errorf("json: expected boolean at pos %d", pos)
}

// IsJSONNull returns true if the value at pos is null.
func IsJSONNull(data []byte, pos int) bool {
	pos = skipWS(data, pos)
	return pos+4 <= len(data) && string(data[pos:pos+4]) == "null"
}

// SkipJSONNull skips a JSON null literal.
func SkipJSONNull(data []byte, pos int) (int, error) {
	pos = skipWS(data, pos)
	if pos+4 <= len(data) && string(data[pos:pos+4]) == "null" {
		return pos + 4, nil
	}
	return 0, fmt.Errorf("json: expected null at pos %d", pos)
}
