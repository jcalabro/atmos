package cbor

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"unsafe"
)

// CheckTrailingData returns an error when a complete CBOR value is followed
// by more bytes.
func CheckTrailingData(pos, dataLen int) error {
	if pos != dataLen {
		return errors.New("cbor: trailing data after value")
	}
	return nil
}

// Marshal encodes a Go value to DAG-CBOR bytes.
// Supported types: nil, bool, int64, int, float64, string, []byte, CID, []any, map[string]any.
func Marshal(v any) ([]byte, error) {
	return appendValue(make([]byte, 0, shallowCBORCap(v)), v)
}

// shallowCBORCap returns an O(1) buffer capacity hint without traversing maps or slices.
func shallowCBORCap(v any) int {
	switch val := v.(type) {
	case nil, bool:
		return 1
	case int64, int, float64:
		return 9
	case string:
		return 5 + len(val)
	case []byte:
		return 5 + len(val)
	case CID:
		return 41
	case []any:
		if len(val) == 0 {
			return 1
		}
		return 16 + len(val)*32
	case map[string]any:
		if len(val) == 0 {
			return 1
		}
		return 64 + len(val)*56
	default:
		return 64
	}
}

// appendValue encodes an arbitrary Go value as DAG-CBOR using buffer appending.
func appendValue(buf []byte, v any) ([]byte, error) {
	switch val := v.(type) {
	case nil:
		return AppendNull(buf), nil
	case bool:
		return AppendBool(buf, val), nil
	case int64:
		return AppendInt(buf, val), nil
	case int:
		return AppendInt(buf, int64(val)), nil
	case float64:
		if math.IsNaN(val) {
			return nil, errors.New("cbor: NaN not allowed in DAG-CBOR")
		}
		if math.IsInf(val, 0) {
			return nil, errors.New("cbor: Infinity not allowed in DAG-CBOR")
		}
		return AppendFloat64(buf, val), nil
	case string:
		return AppendText(buf, val), nil
	case []byte:
		return AppendBytes(buf, val), nil
	case CID:
		if !val.Defined() {
			return nil, errors.New("cbor: cannot encode undefined CID")
		}
		return AppendCIDLink(buf, &val), nil
	case []any:
		buf = AppendArrayHeader(buf, uint64(len(val)))
		for _, item := range val {
			var err error
			buf, err = appendValue(buf, item)
			if err != nil {
				return nil, err
			}
		}
		return buf, nil
	case map[string]any:
		return appendSortedMap(buf, val)
	default:
		return nil, errors.New("cbor: unsupported type")
	}
}

// appendSortedMap encodes a map with keys sorted by DAG-CBOR order.
func appendSortedMap(buf []byte, m map[string]any) ([]byte, error) {
	n := len(m)
	if n == 0 {
		return AppendMapHeader(buf, 0), nil
	}
	if n == 1 {
		buf = AppendMapHeader(buf, 1)
		for k, v := range m {
			buf = AppendText(buf, k)
			return appendValue(buf, v)
		}
	}

	var stackPairs [16]MapPair
	var pairs []MapPair
	if n <= len(stackPairs) {
		pairs = stackPairs[:0]
	} else {
		pairs = make([]MapPair, 0, n)
	}
	for k, v := range m {
		pairs = append(pairs, MapPair{Key: k, Value: v})
	}
	if n <= 16 {
		// Insertion sort is zero-allocation and faster than pdqsort for small maps.
		for i := 1; i < len(pairs); i++ {
			cur := pairs[i]
			j := i - 1
			for j >= 0 && compareCBORKeys(pairs[j].Key, cur.Key) > 0 {
				pairs[j+1] = pairs[j]
				j--
			}
			pairs[j+1] = cur
		}
	} else {
		slices.SortFunc(pairs, func(a, b MapPair) int {
			return compareCBORKeys(a.Key, b.Key)
		})
	}

	buf = AppendMapHeader(buf, uint64(n))
	for _, p := range pairs {
		buf = AppendText(buf, p.Key)
		var err error
		buf, err = appendValue(buf, p.Value)
		if err != nil {
			return nil, err
		}
	}
	return buf, nil
}

// Unmarshal decodes DAG-CBOR bytes to a Go value.
// Returns: nil, bool, int64, float64, string, []byte, CID, []any, map[string]any.
// Validates that the input contains exactly one CBOR value with no trailing bytes.
//
// The returned value owns its memory: text strings and byte strings are copied
// out of data, so the caller may reuse or free data afterwards. For a zero-copy
// decode when data outlives the result, see UnmarshalNoCopy.
// Pre-boxed any interface values for common ATProto string values, avoiding
// both string byte copies and runtime.convTstring interface-boxing allocations
// during Unmarshal.
var (
	anyStrEmpty        any = ""
	anyStrLangEn       any = "en"
	anyStrLangJa       any = "ja"
	anyStrLangPt       any = "pt"
	anyStrLangEs       any = "es"
	anyStrLangFr       any = "fr"
	anyStrLangDe       any = "de"
	anyStrLangKo       any = "ko"
	anyStrBlob         any = "blob"
	anyStrFeedPost     any = "app.bsky.feed.post"
	anyStrFeedLike     any = "app.bsky.feed.like"
	anyStrFeedRepost   any = "app.bsky.feed.repost"
	anyStrGraphFollow  any = "app.bsky.graph.follow"
	anyStrGraphBlock   any = "app.bsky.graph.block"
	anyStrActorProfile any = "app.bsky.actor.profile"
)

func internCommonAnyString(b []byte) (any, bool) {
	switch len(b) {
	case 0:
		return anyStrEmpty, true
	case 2:
		switch string(b) {
		case "en":
			return anyStrLangEn, true
		case "ja":
			return anyStrLangJa, true
		case "pt":
			return anyStrLangPt, true
		case "es":
			return anyStrLangEs, true
		case "fr":
			return anyStrLangFr, true
		case "de":
			return anyStrLangDe, true
		case "ko":
			return anyStrLangKo, true
		}
	case 4:
		if string(b) == "blob" {
			return anyStrBlob, true
		}
	case 18:
		switch string(b) {
		case "app.bsky.feed.post":
			return anyStrFeedPost, true
		case "app.bsky.feed.like":
			return anyStrFeedLike, true
		}
	case 19:
		if string(b) == "app.bsky.graph.block" {
			return anyStrGraphBlock, true
		}
	case 20:
		switch string(b) {
		case "app.bsky.feed.repost":
			return anyStrFeedRepost, true
		case "app.bsky.graph.follow":
			return anyStrGraphFollow, true
		}
	case 22:
		if string(b) == "app.bsky.actor.profile" {
			return anyStrActorProfile, true
		}
	}
	return nil, false
}

func Unmarshal(data []byte) (any, error) {
	if len(data) == 0 {
		return nil, errors.New("cbor: empty input")
	}
	// For typical record-sized payloads (<= 4 KiB) with multi-byte content,
	// clone data once up front and decode strings/3-index byte slices out of
	// the owned clone. This preserves 100% independence from the caller's
	// input buffer while collapsing dozens of per-string heap allocations into
	// a single contiguous allocation.
	if len(data) > 1 && len(data) <= 4096 {
		cloned := make([]byte, len(data))
		copy(cloned, data)
		return unmarshal(cloned, true, true)
	}
	return unmarshal(data, false, true)
}

// UnmarshalNoCopy is like Unmarshal but returns string and []byte values that
// ALIAS data instead of copying it: a decoded text string's bytes point into
// data, and a decoded byte string is a sub-slice of data. This eliminates the
// per-string allocation+copy that dominates Unmarshal's cost on string-heavy
// records (e.g. atproto records, which are mostly text).
//
// Aliasing contract (callers MUST honor): the returned value is only valid for
// as long as data is unchanged. data MUST NOT be mutated or freed/reused while
// any decoded string or []byte from it is still reachable, or those values will
// observe the mutation. Strings are immutable in Go so the text values cannot
// be used to mutate data; the returned []byte values, however, alias data
// directly — do not write through them. When in doubt, use Unmarshal.
//
// This mirrors the ReadBytesNoCopy / streaming buffer-aliasing pattern already
// used elsewhere in this package for hot decode paths over a stable buffer.
func UnmarshalNoCopy(data []byte) (any, error) {
	return unmarshal(data, true, false)
}

func unmarshal(data []byte, nocopy bool, intern bool) (any, error) {
	if len(data) == 0 {
		return nil, errors.New("cbor: empty input")
	}
	val, pos, err := unmarshalValue(data, 0, 0, nocopy, intern)
	if err != nil {
		return nil, err
	}
	if pos != len(data) {
		return nil, errors.New("cbor: trailing bytes after value")
	}
	return val, nil
}

// aliasString returns b as a string. When nocopy is true it returns a string
// header aliasing b's backing array (no allocation); otherwise it copies. b is
// always validated as UTF-8 by the caller before this is reached.
func aliasString(b []byte, nocopy bool) string {
	if nocopy {
		if len(b) == 0 {
			return ""
		}
		return unsafe.String(&b[0], len(b))
	}
	return string(b)
}

// unmarshalValue decodes a single DAG-CBOR value at position pos using
// position-tracking. When nocopy is true, text/byte strings alias data rather
// than being copied (see UnmarshalNoCopy).
func unmarshalValue(data []byte, pos int, depth int, nocopy bool, intern bool) (any, int, error) {
	depth++
	if depth > MaxDepth {
		return nil, 0, fmt.Errorf("cbor: exceeded max nesting depth of %d", MaxDepth)
	}

	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return nil, 0, err
	}

	switch major {
	case 0: // unsigned int
		if val > math.MaxInt64 {
			return nil, 0, errors.New("cbor: unsigned integer exceeds int64 range")
		}
		return int64(val), newPos, nil

	case 1: // negative int
		if val > math.MaxInt64 {
			return nil, 0, errors.New("cbor: negative integer overflow")
		}
		return -1 - int64(val), newPos, nil

	case 2: // byte string
		if val > MaxSize {
			return nil, 0, fmt.Errorf("cbor: byte string length %d exceeds max size %d", val, MaxSize)
		}
		if val > uint64(len(data)-newPos) {
			return nil, 0, errors.New("cbor: byte string truncated")
		}
		end := newPos + int(val)
		if nocopy {
			// Alias data directly. The caller must not write through this slice
			// (UnmarshalNoCopy contract).
			return data[newPos:end:end], end, nil
		}
		out := make([]byte, val)
		copy(out, data[newPos:end])
		return out, end, nil

	case 3: // text string
		if val > MaxSize {
			return nil, 0, fmt.Errorf("cbor: text string length %d exceeds max size %d", val, MaxSize)
		}
		if val > uint64(len(data)-newPos) {
			return nil, 0, errors.New("cbor: text string truncated")
		}
		end := newPos + int(val)
		b := data[newPos:end]
		if len(b) == 0 {
			return anyStrEmpty, end, nil
		}
		if !isValidUTF8(b) {
			return nil, 0, errors.New("cbor: text string contains invalid UTF-8")
		}
		if intern {
			if v, ok := internCommonAnyString(b); ok {
				return v, end, nil
			}
		}
		return aliasString(b, nocopy), end, nil

	case 4: // array
		if val > MaxSize {
			return nil, 0, fmt.Errorf("cbor: array length %d exceeds max size %d", val, MaxSize)
		}
		// Every element occupies at least one byte, so a declared count larger
		// than the remaining input is provably truncated. Checking this before
		// allocating prevents a tiny header from forcing a huge allocation.
		if val > uint64(len(data)-newPos) {
			return nil, 0, errors.New("cbor: array length exceeds remaining input")
		}
		arr := make([]any, val)
		p := newPos
		for i := range val {
			arr[i], p, err = unmarshalValue(data, p, depth, nocopy, intern)
			if err != nil {
				return nil, 0, err
			}
		}
		return arr, p, nil

	case 5: // map
		if val > MaxSize {
			return nil, 0, fmt.Errorf("cbor: map length %d exceeds max size %d", val, MaxSize)
		}
		// Each entry is at least a 1-byte key header plus a 1-byte value, so a
		// declared count exceeding half the remaining input is truncated. Reject
		// before the make(map, count) hint allocates buckets.
		if val > uint64(len(data)-newPos)/2 {
			return nil, 0, errors.New("cbor: map length exceeds remaining input")
		}
		return unmarshalMap(data, newPos, val, depth, nocopy, intern)

	case 6: // tag
		if val != tagCIDLink {
			return nil, 0, fmt.Errorf("cbor: unsupported tag %d, only tag 42 allowed in DAG-CBOR", val)
		}
		return unmarshalCIDLink(data, newPos)

	case 7: // simple/float
		return unmarshalSimple(data, pos, val)

	default:
		return nil, 0, fmt.Errorf("cbor: unknown major type %d", major)
	}
}

// unmarshalMap decodes a CBOR map with validation. When nocopy is true, map
// keys and string values alias data rather than being copied.
func unmarshalMap(data []byte, pos int, count uint64, depth int, nocopy bool, intern bool) (map[string]any, int, error) {
	m := make(map[string]any, count)
	var prevKey string
	for i := range count {
		var keyBytes []byte
		var end int
		if pos < len(data) && data[pos] >= 0x60 && data[pos] <= 0x77 {
			n := int(data[pos] - 0x60)
			if uint64(n) > MaxSize {
				return nil, 0, fmt.Errorf("cbor: map key length %d exceeds max size %d", n, MaxSize)
			}
			newPos := pos + 1
			if len(data)-newPos < n {
				return nil, 0, errors.New("cbor: map key truncated")
			}
			end = newPos + n
			keyBytes = data[newPos:end]
		} else {
			major, val, newPos, err := ReadHeader(data, pos)
			if err != nil {
				return nil, 0, err
			}
			if major != 3 {
				return nil, 0, fmt.Errorf("cbor: map key must be text string, got major type %d", major)
			}
			if val > MaxSize {
				return nil, 0, fmt.Errorf("cbor: map key length %d exceeds max size %d", val, MaxSize)
			}
			if val > uint64(len(data)-newPos) {
				return nil, 0, errors.New("cbor: map key truncated")
			}
			end = newPos + int(val)
			keyBytes = data[newPos:end]
		}
		if !isValidUTF8(keyBytes) {
			return nil, 0, errors.New("cbor: map key contains invalid UTF-8")
		}
		// In nocopy mode the key aliases data (Go stores a string's header, not a
		// copy of its bytes, when it is used as a map key), consistent with the
		// UnmarshalNoCopy contract that data outlives the result. The ordering and
		// duplicate-key comparisons below read the bytes and are valid either way.
		key := aliasString(keyBytes, nocopy)

		if i > 0 {
			cmp := compareCBORKeys(prevKey, key)
			if cmp == 0 {
				return nil, 0, fmt.Errorf("cbor: duplicate map key %q", key)
			}
			if cmp > 0 {
				return nil, 0, errors.New("cbor: map keys not sorted (DAG-CBOR requires sorted keys)")
			}
		}
		prevKey = key

		var v any
		var err error
		v, pos, err = unmarshalValue(data, end, depth, nocopy, intern)
		if err != nil {
			return nil, 0, err
		}
		m[key] = v
	}
	return m, pos, nil
}

// unmarshalCIDLink decodes a CID link (tag 42 already consumed).
func unmarshalCIDLink(data []byte, pos int) (CID, int, error) {
	// Fast path: 0x58 0x25 (bytes(37)) + 0x00 + 0x01 + codec + 0x12 + 0x20 + 32-byte hash = 39 bytes.
	if len(data)-pos >= 39 && data[pos] == 0x58 && data[pos+1] == 0x25 && data[pos+2] == 0x00 {
		hdr := binary.BigEndian.Uint32(data[pos+3:])
		if hdr == 0x01711220 || hdr == 0x01551220 {
			var c CID
			c.codec = byte(hdr >> 16)
			copy(c.hash[:], data[pos+7:pos+39])
			return c, pos + 39, nil
		}
	}
	major, val, newPos, err := ReadHeader(data, pos)
	if err != nil {
		return CID{}, 0, err
	}
	if major != 2 {
		return CID{}, 0, errors.New("cbor: tag 42 must wrap a byte string")
	}
	if val > MaxSize {
		return CID{}, 0, fmt.Errorf("cbor: CID byte string length %d exceeds max size %d", val, MaxSize)
	}
	if val > uint64(len(data)-newPos) {
		return CID{}, 0, errors.New("cbor: CID link data truncated")
	}
	end := newPos + int(val)
	payload := data[newPos:end]
	if len(payload) == 0 {
		return CID{}, 0, errors.New("cbor: tag 42 payload is empty")
	}
	if payload[0] != 0x00 {
		return CID{}, 0, fmt.Errorf("cbor: tag 42 payload must start with 0x00, got 0x%02x", payload[0])
	}
	// The tag-42 payload after the 0x00 prefix must be exactly one CID with no
	// trailing bytes. Use the strict parser (not the trailing-byte-tolerant
	// ParseCIDPrefix) so the slice path and the reader path accept the same
	// set of inputs and a non-canonical CID cannot round-trip to different bytes.
	cid, err := ParseCIDBytes(payload[1:])
	if err != nil {
		return CID{}, 0, err
	}
	return cid, end, nil
}

// unmarshalSimple handles major type 7 (simple values and floats).
func unmarshalSimple(data []byte, pos int, arg uint64) (any, int, error) {
	b := data[pos]
	additional := b & 0x1f
	switch additional {
	case 20: // false
		return false, pos + 1, nil
	case 21: // true
		return true, pos + 1, nil
	case 22: // null
		return nil, pos + 1, nil
	case 27: // float64
		f := math.Float64frombits(arg)
		if math.IsNaN(f) {
			return nil, 0, errors.New("cbor: NaN not allowed in DAG-CBOR")
		}
		if math.IsInf(f, 0) {
			return nil, 0, errors.New("cbor: Infinity not allowed in DAG-CBOR")
		}
		return f, pos + 9, nil
	default:
		return nil, 0, fmt.Errorf("cbor: unsupported simple value (additional info %d)", additional)
	}
}

// UnmarshalReader decodes a single DAG-CBOR value from a reader.
func UnmarshalReader(r io.Reader) (any, error) {
	dec := NewDecoder(r)
	return dec.ReadValue()
}
