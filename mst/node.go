package mst

import (
	"fmt"

	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/gt"
)

// maxKeyLen is the maximum byte length of an MST key per the repository spec.
// It also bounds an entry's prefix length, since a prefix can never be longer
// than the key it belongs to.
const maxKeyLen = 1024

// MaxDepth bounds recursion over an MST loaded from untrusted blocks. A real
// MST is O(log_16 N) deep — even a trillion keys is ~10 levels — so this limit
// is enormous slack for legitimate trees while preventing a maliciously deep
// block graph (e.g. a long chain of single-entry nodes from a hostile CAR/sync
// peer) from exhausting the goroutine stack with an unrecoverable fatal crash.
// Loading also requires each layer to sit one height below its parent, and
// key heights cap out at 128, so a tree that loads is never this deep;
// MaxDepth remains as a backstop.
const MaxDepth = 256

// ErrMaxDepthExceeded is returned when an MST traversal/load exceeds MaxDepth.
var ErrMaxDepthExceeded = fmt.Errorf("mst: tree depth exceeds maximum of %d", MaxDepth)

// NodeData is the on-disk CBOR representation of an MST node.
type NodeData struct {
	Left    gt.Option[cbor.CID]
	Entries []EntryData
}

// EntryData is a single entry in an MST node.
type EntryData struct {
	PrefixLen int
	KeySuffix []byte
	Value     cbor.CID
	Right     gt.Option[cbor.CID]
}

// Precomputed CBOR bytes for fixed tokens to avoid repeated encoding.
var (
	// Map header + "e" key: a2 6165
	cborMapHeader2E = []byte{0xa2, 0x61, 0x65}
	// "l" key: 616c
	cborKeyL = []byte{0x61, 0x6c}
	// Map header(4) + "k" key: a4 616b
	cborMapHeader4K = []byte{0xa4, 0x61, 0x6b}
	// "p" key: 6170
	cborKeyP = []byte{0x61, 0x70}
	// "t" key: 6174
	cborKeyT = []byte{0x61, 0x74}
	// "v" key: 6176
	cborKeyV = []byte{0x61, 0x76}
	// CBOR null: f6
	cborNull = []byte{0xf6}
)

// encodeNodeData encodes a NodeData to DAG-CBOR bytes using a specialized
// fast path that writes directly to a pre-sized buffer.
func encodeNodeData(nd *NodeData) ([]byte, error) {
	// Estimate size: header(3) + entries(~60 each) + left CID(~40) + padding
	buf := make([]byte, 0, 64+len(nd.Entries)*60)

	// Map(2) + "e" key
	buf = append(buf, cborMapHeader2E...)

	// Array header for entries
	buf = cbor.AppendArrayHeader(buf, uint64(len(nd.Entries)))

	for i := range nd.Entries {
		buf = appendEntryData(buf, &nd.Entries[i])
	}

	// "l" key
	buf = append(buf, cborKeyL...)

	// Left CID or null
	if nd.Left.HasVal() {
		left := nd.Left.Val()
		buf = cbor.AppendCIDLink(buf, &left)
	} else {
		buf = append(buf, cborNull...)
	}

	return buf, nil
}

// appendEntryData appends a CBOR-encoded EntryData to buf.
func appendEntryData(buf []byte, e *EntryData) []byte {
	// Map(4) + "k" key
	buf = append(buf, cborMapHeader4K...)

	// Key suffix as bytes
	buf = cbor.AppendBytes(buf, e.KeySuffix)

	// "p" key + prefix length as uint
	buf = append(buf, cborKeyP...)
	buf = cbor.AppendUint(buf, uint64(e.PrefixLen))

	// "t" key + right CID or null
	buf = append(buf, cborKeyT...)
	if e.Right.HasVal() {
		right := e.Right.Val()
		buf = cbor.AppendCIDLink(buf, &right)
	} else {
		buf = append(buf, cborNull...)
	}

	// "v" key + value CID
	buf = append(buf, cborKeyV...)
	buf = cbor.AppendCIDLink(buf, &e.Value)

	return buf
}

// DecodeNodeData decodes a NodeData from DAG-CBOR bytes using a specialized
// fast path that avoids the generic CBOR unmarshaler and its map allocations.
// Returns by value (not pointer) so the caller can keep it on the stack.
// KeySuffix slices point directly into data (no-copy) via ReadBytesNoCopy,
// so data must remain valid for the lifetime of the returned NodeData.
func DecodeNodeData(data []byte) (NodeData, error) {
	return DecodeNodeDataInto(data, nil)
}

// DecodeNodeDataInto is like DecodeNodeData but reuses entriesBuf's backing
// array when cap(entriesBuf) >= entryCount, avoiding a heap allocation per node.
func DecodeNodeDataInto(data []byte, entriesBuf []EntryData) (NodeData, error) {
	if len(data) < 3 {
		return NodeData{}, fmt.Errorf("mst: node data too short")
	}

	var nd NodeData
	pos := 0

	// Expect map(2): 0xa2
	if data[pos] != 0xa2 {
		return NodeData{}, fmt.Errorf("mst: expected map(2), got 0x%02x", data[pos])
	}
	pos++

	// Read exactly 2 map entries in canonical DAG-CBOR key order: "e" (0x65) then "l" (0x6c).
	expectedKeys := [2]byte{'e', 'l'}
	for i := range 2 {
		if pos >= len(data) {
			return NodeData{}, fmt.Errorf("mst: unexpected end of data")
		}

		keyByte := data[pos]
		if keyByte != 0x61 { // text(1)
			return NodeData{}, fmt.Errorf("mst: expected text(1) key, got 0x%02x", keyByte)
		}
		pos++
		if pos >= len(data) {
			return NodeData{}, fmt.Errorf("mst: unexpected end of data")
		}
		key := data[pos]
		pos++

		if key != expectedKeys[i] {
			return NodeData{}, fmt.Errorf("mst: non-canonical node map: expected key %q at position %d, got %q", string(expectedKeys[i]), i, string(key))
		}

		switch key {
		case 'e':
			count, newPos, err := cbor.ReadArrayHeader(data, pos)
			if err != nil {
				return NodeData{}, err
			}
			pos = newPos
			if count > 10000 {
				return NodeData{}, fmt.Errorf("mst: too many entries: %d", count)
			}
			nEntries := int(count)
			if nEntries <= cap(entriesBuf) {
				nd.Entries = entriesBuf[:nEntries]
			} else {
				nd.Entries = make([]EntryData, nEntries)
			}
			for j := range nEntries {
				pos, err = decodeEntryDataFast(data, pos, &nd.Entries[j])
				if err != nil {
					return NodeData{}, fmt.Errorf("mst: entry %d: %w", j, err)
				}
			}

		case 'l':
			if cbor.IsNull(data, pos) {
				pos++ // null
			} else {
				cid, newPos, err := cbor.ReadCIDLink(data, pos)
				if err != nil {
					return NodeData{}, fmt.Errorf("mst: 'l': %w", err)
				}
				nd.Left = gt.Some(cid)
				pos = newPos
			}
		}
	}

	if pos != len(data) {
		return NodeData{}, fmt.Errorf("mst: %d trailing bytes after node", len(data)-pos)
	}
	return nd, nil
}

// decodeEntryDataFast decodes a single entry from data at pos into ed.
func decodeEntryDataFast(data []byte, pos int, ed *EntryData) (int, error) {
	// Fast path for canonical entry layout:
	// 0xa4 (map(4)), 0x61 'k' (bytes), 0x61 'p' (uint), 0x61 't' (null or 41B CID), 0x61 'v' (41B CID).
	if pos+3 < len(data) && data[pos] == 0xa4 && data[pos+1] == 0x61 && data[pos+2] == 'k' {
		p := pos + 3
		// Read 'k' byte string (inline 1-byte and 2-byte length headers).
		var kBytes []byte
		kb := data[p]
		if kb-0x40 < 24 {
			kLen := int(kb - 0x40)
			if p+1+kLen <= len(data) {
				kBytes = data[p+1 : p+1+kLen]
				p += 1 + kLen
			} else {
				p = -1
			}
		} else if kb == 0x58 && p+2 <= len(data) && data[p+1] >= 24 {
			kLen := int(data[p+1])
			if p+2+kLen <= len(data) {
				kBytes = data[p+2 : p+2+kLen]
				p += 2 + kLen
			} else {
				p = -1
			}
		} else {
			var err error
			kBytes, p, err = cbor.ReadBytesNoCopy(data, p)
			if err != nil {
				return 0, err
			}
		}
		if p >= 0 && p+3 < len(data) && data[p] == 0x61 && data[p+1] == 'p' {
			p += 2
			var pfx uint64
			pb := data[p]
			if pb < 24 {
				pfx = uint64(pb)
				p++
			} else {
				var err error
				pfx, p, err = cbor.ReadUint(data, p)
				if err != nil {
					return 0, err
				}
			}
			if pfx > maxKeyLen {
				return 0, fmt.Errorf("prefix length %d exceeds max key length %d", pfx, maxKeyLen)
			}
			if p+3 < len(data) && data[p] == 0x61 && data[p+1] == 't' {
				p += 2
				var rightOpt gt.Option[cbor.CID]
				var err error
				if data[p] == 0xf6 {
					p++
				} else {
					var rcid cbor.CID
					rcid, p, err = cbor.ReadCIDLink(data, p)
					if err != nil {
						return 0, err
					}
					rightOpt = gt.Some(rcid)
				}
				if p+2 < len(data) && data[p] == 0x61 && data[p+1] == 'v' {
					p += 2
					vcid, nextPos, err := cbor.ReadCIDLink(data, p)
					if err != nil {
						return 0, err
					}
					ed.KeySuffix = kBytes
					ed.PrefixLen = int(pfx)
					ed.Right = rightOpt
					ed.Value = vcid
					return nextPos, nil
				}
			}
		}
	}

	return decodeEntryDataSlow(data, pos, ed)
}

func decodeEntryDataSlow(data []byte, pos int, ed *EntryData) (int, error) {
	if pos >= len(data) || data[pos] != 0xa4 { // map(4)
		return 0, fmt.Errorf("expected map(4)")
	}
	pos++

	entryKeys := [4]byte{'k', 'p', 't', 'v'}
	for fi := range 4 {
		if pos+1 >= len(data) || data[pos] != 0x61 {
			return 0, fmt.Errorf("expected text(1) key")
		}
		key := data[pos+1]
		pos += 2

		if key != entryKeys[fi] {
			return 0, fmt.Errorf("non-canonical entry: expected key %q at position %d, got %q", string(entryKeys[fi]), fi, string(key))
		}

		switch key {
		case 'k':
			b, newPos, err := cbor.ReadBytesNoCopy(data, pos)
			if err != nil {
				return 0, err
			}
			ed.KeySuffix = b
			pos = newPos

		case 'p':
			v, newPos, err := cbor.ReadUint(data, pos)
			if err != nil {
				return 0, err
			}
			if v > maxKeyLen {
				return 0, fmt.Errorf("prefix length %d exceeds max key length %d", v, maxKeyLen)
			}
			ed.PrefixLen = int(v)
			pos = newPos

		case 't':
			if cbor.IsNull(data, pos) {
				ed.Right = gt.None[cbor.CID]()
				pos++ // null
			} else {
				cid, newPos, err := cbor.ReadCIDLink(data, pos)
				if err != nil {
					return 0, err
				}
				ed.Right = gt.Some(cid)
				pos = newPos
			}

		case 'v':
			cid, newPos, err := cbor.ReadCIDLink(data, pos)
			if err != nil {
				return 0, err
			}
			ed.Value = cid
			pos = newPos

		default:
			return 0, fmt.Errorf("unexpected key %q", string(key))
		}
	}

	return pos, nil
}
