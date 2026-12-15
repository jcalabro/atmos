// Package car implements CAR v1 (Content Addressable aRchive) file I/O.
//
// CAR v1 is a sequential format: a varint-length-prefixed DAG-CBOR header
// followed by varint-length-prefixed blocks (CID + data).
package car

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/jcalabro/atmos/cbor"
)

// MaxBlockSize is the maximum block size allowed when reading CAR files.
var MaxBlockSize uint64 = 1 << 20 // 1 MiB

// Header is the CAR v1 header.
type Header struct {
	Version int
	Roots   []cbor.CID
}

// Block is a single block in a CAR file.
type Block struct {
	CID  cbor.CID
	Data []byte
}

// Reader reads blocks from a CAR v1 file.
type Reader struct {
	r      io.Reader
	header Header
	buf    []byte // reusable read buffer for NextInto
}

// NewReader creates a Reader by reading and validating the CAR v1 header.
func NewReader(r io.Reader) (*Reader, error) {
	header, err := readHeaderFromReader(r)
	if err != nil {
		return nil, err
	}
	return &Reader{
		r:      r,
		header: header,
	}, nil
}

func readHeaderFromReader(r io.Reader) (Header, error) {
	headerLen, err := readUvarintFromReader(r)
	if err != nil {
		return Header{}, fmt.Errorf("car: reading header length: %w", err)
	}
	if headerLen > MaxBlockSize {
		return Header{}, fmt.Errorf("car: header length %d exceeds max size", headerLen)
	}

	var stackHeader [128]byte
	var headerBuf []byte
	if headerLen <= uint64(len(stackHeader)) {
		headerBuf = stackHeader[:headerLen]
	} else {
		headerBuf = make([]byte, headerLen)
	}
	if _, err := io.ReadFull(r, headerBuf); err != nil {
		return Header{}, fmt.Errorf("car: reading header: %w", err)
	}
	return parseHeaderBytes(headerBuf)
}

func parseHeaderBytes(headerBuf []byte) (Header, error) {
	var (
		roots   []cbor.CID
		ver     uint64
		hasVer  bool
		hasRoot bool
	)

	count, pos, err := cbor.ReadMapHeader(headerBuf, 0)
	if err != nil {
		return Header{}, fmt.Errorf("car: header: %w", err)
	}

	for range count {
		keyStart, keyEnd, newPos, err := cbor.ReadTextKey(headerBuf, pos)
		if err != nil {
			return Header{}, fmt.Errorf("car: header key: %w", err)
		}
		pos = newPos

		switch string(headerBuf[keyStart:keyEnd]) {
		case "roots":
			if hasRoot {
				return Header{}, errors.New("car: header has duplicate 'roots' key")
			}
			hasRoot = true
			arrLen, newPos, err := cbor.ReadArrayHeader(headerBuf, pos)
			if err != nil {
				return Header{}, fmt.Errorf("car: header roots: %w", err)
			}
			pos = newPos
			if arrLen > uint64(len(headerBuf)-pos) {
				return Header{}, fmt.Errorf("car: header declares %d roots but only %d header bytes remain", arrLen, len(headerBuf)-pos)
			}
			roots = make([]cbor.CID, 0, arrLen)
			for range arrLen {
				var root cbor.CID
				root, pos, err = cbor.ReadCIDLink(headerBuf, pos)
				if err != nil {
					return Header{}, fmt.Errorf("car: root %d: %w", len(roots), err)
				}
				roots = append(roots, root)
			}
		case "version":
			if hasVer {
				return Header{}, errors.New("car: header has duplicate 'version' key")
			}
			hasVer = true
			ver, pos, err = cbor.ReadUint(headerBuf, pos)
			if err != nil {
				return Header{}, fmt.Errorf("car: header version: %w", err)
			}
		default:
			key := string(headerBuf[keyStart:keyEnd])
			pos, err = cbor.SkipValue(headerBuf, pos)
			if err != nil {
				return Header{}, fmt.Errorf("car: skipping header key %q: %w", key, err)
			}
		}
	}

	if pos != len(headerBuf) {
		return Header{}, fmt.Errorf("car: %d trailing bytes after header map", len(headerBuf)-pos)
	}
	if !hasVer {
		return Header{}, errors.New("car: header missing 'version'")
	}
	if ver != 1 {
		return Header{}, fmt.Errorf("car: unsupported version %d, expected 1", ver)
	}
	if !hasRoot {
		return Header{}, errors.New("car: header missing 'roots'")
	}
	if len(roots) == 0 {
		return Header{}, errors.New("car: header 'roots' must be non-empty")
	}

	return Header{
		Version: int(ver),
		Roots:   roots,
	}, nil
}

// Header returns the CAR header.
func (r *Reader) Header() Header {
	return r.header
}

// Next reads the next block. Returns io.EOF when there are no more blocks.
func (r *Reader) Next() (Block, error) {
	// Read block length varint.
	blockLen, err := readUvarintFromReader(r.r)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return Block{}, io.EOF
		}
		return Block{}, fmt.Errorf("car: reading block length: %w", err)
	}

	if blockLen == 0 {
		return Block{}, errors.New("car: zero-length block")
	}
	if blockLen > MaxBlockSize {
		return Block{}, fmt.Errorf("car: block length %d exceeds max size", blockLen)
	}

	// Read block bytes (CID + data).
	buf := make([]byte, blockLen)
	if _, err := io.ReadFull(r.r, buf); err != nil {
		// The block length was fully read, so any EOF here (including a clean
		// io.EOF when zero body bytes follow) is a stream truncated mid-block,
		// not a legitimate end-of-blocks. Surface it as a truncation so callers
		// never mistake a cut-off CAR for a complete one. The clean terminus is
		// detected earlier, at the block-length varint (a bare io.EOF there).
		if errors.Is(err, io.EOF) {
			return Block{}, errVarintTruncated
		}
		return Block{}, fmt.Errorf("car: reading block: %w", err)
	}

	// Parse CID from front of buffer.
	cid, cidLen, err := cbor.ParseCIDPrefix(buf)
	if err != nil {
		return Block{}, fmt.Errorf("car: parsing block CID: %w", err)
	}

	data := buf[cidLen:]

	// Verify the block data matches the claimed CID.
	expected := cbor.ComputeCID(cid.Codec(), data)
	if !expected.Equal(cid) {
		return Block{}, fmt.Errorf("car: block CID mismatch: claimed %s, computed %s", cid.String(), expected.String())
	}

	return Block{
		CID:  cid,
		Data: data,
	}, nil
}

// NextInto reads the next block, reusing the Reader's internal buffer to
// reduce allocations when reading many blocks sequentially. The returned
// Block.Data is valid only until the next call to NextInto — callers must
// copy it if they need to retain it.
func (r *Reader) NextInto() (Block, error) {
	// Read block length varint.
	blockLen, err := readUvarintFromReader(r.r)
	if err != nil {
		if errors.Is(err, io.EOF) {
			return Block{}, io.EOF
		}
		return Block{}, fmt.Errorf("car: reading block length: %w", err)
	}

	if blockLen == 0 {
		return Block{}, errors.New("car: zero-length block")
	}
	if blockLen > MaxBlockSize {
		return Block{}, fmt.Errorf("car: block length %d exceeds max size", blockLen)
	}

	// Grow the reusable buffer if needed, reusing the backing array.
	n := int(blockLen)
	if cap(r.buf) < n {
		r.buf = make([]byte, n)
	} else {
		r.buf = r.buf[:n]
	}

	if _, err := io.ReadFull(r.r, r.buf); err != nil {
		// See Next: a fully-read block length followed by an EOF mid-body is a
		// truncated stream, not a clean end-of-blocks.
		if errors.Is(err, io.EOF) {
			return Block{}, errVarintTruncated
		}
		return Block{}, fmt.Errorf("car: reading block: %w", err)
	}

	// Parse CID from front of buffer.
	cid, cidLen, err := cbor.ParseCIDPrefix(r.buf)
	if err != nil {
		return Block{}, fmt.Errorf("car: parsing block CID: %w", err)
	}

	data := r.buf[cidLen:]

	// Verify the block data matches the claimed CID.
	expected := cbor.ComputeCID(cid.Codec(), data)
	if !expected.Equal(cid) {
		return Block{}, fmt.Errorf("car: block CID mismatch: claimed %s, computed %s", cid.String(), expected.String())
	}

	return Block{
		CID:  cid,
		Data: data,
	}, nil
}

// Writer writes a CAR v1 file.
type Writer struct {
	w   io.Writer
	buf [46]byte // scratch: varint(≤10) + CID(36)
}

// NewWriter creates a Writer and writes the CAR v1 header.
func NewWriter(w io.Writer, roots []cbor.CID) (*Writer, error) {
	if err := writeHeader(w, roots); err != nil {
		return nil, err
	}
	return &Writer{w: w}, nil
}

func writeHeader(w io.Writer, roots []cbor.CID) error {
	if bb, ok := w.(*bytes.Buffer); ok {
		return writeHeaderBuffer(bb, roots)
	}
	if len(roots) == 0 {
		return errors.New("car: roots must be non-empty")
	}

	// Fast stack path for 1–2 roots (virtually all CAR v1 files).
	if len(roots) <= 2 {
		var hdrBuf [112]byte
		var outBuf [124]byte
		hdr := appendHeaderCBOR(hdrBuf[:0], roots)
		out := cbor.AppendUvarint(outBuf[:0], uint64(len(hdr)))
		out = append(out, hdr...)
		if _, err := w.Write(out); err != nil {
			return fmt.Errorf("car: writing header: %w", err)
		}
		return nil
	}

	headerBytes := appendHeaderCBOR(make([]byte, 0, 24+len(roots)*41), roots)
	out := make([]byte, 0, 10+len(headerBytes))
	out = cbor.AppendUvarint(out, uint64(len(headerBytes)))
	out = append(out, headerBytes...)
	if _, err := w.Write(out); err != nil {
		return fmt.Errorf("car: writing header: %w", err)
	}
	return nil
}

func writeHeaderBuffer(bb *bytes.Buffer, roots []cbor.CID) error {
	if len(roots) == 0 {
		return errors.New("car: roots must be non-empty")
	}
	if len(roots) <= 2 {
		var hdrBuf [112]byte
		var lenBuf [10]byte
		hdr := appendHeaderCBOR(hdrBuf[:0], roots)
		_, _ = bb.Write(cbor.AppendUvarint(lenBuf[:0], uint64(len(hdr))))
		_, _ = bb.Write(hdr)
		return nil
	}
	headerBytes := appendHeaderCBOR(make([]byte, 0, 24+len(roots)*41), roots)
	var lenBuf [10]byte
	_, _ = bb.Write(cbor.AppendUvarint(lenBuf[:0], uint64(len(headerBytes))))
	_, _ = bb.Write(headerBytes)
	return nil
}

func appendHeaderCBOR(buf []byte, roots []cbor.CID) []byte {
	// DAG-CBOR key sort: "roots" (5) before "version" (7).
	buf = cbor.AppendMapHeader(buf, 2)
	buf = cbor.AppendText(buf, "roots")
	buf = cbor.AppendArrayHeader(buf, uint64(len(roots)))
	for i := range roots {
		buf = cbor.AppendCIDLink(buf, &roots[i])
	}
	buf = cbor.AppendText(buf, "version")
	return cbor.AppendUint(buf, 1)
}

// WriteBlock writes a single block (CID + data) to the CAR file.
func (w *Writer) WriteBlock(cid cbor.CID, data []byte) error {
	cidLen := cbor.CIDByteLen(&cid)
	blockLen := uint64(cidLen + len(data))

	// Build varint + CID into scratch buffer (no allocation).
	buf := w.buf[:0]
	buf = cbor.AppendUvarint(buf, blockLen)
	buf = cid.AppendBytes(buf)

	if _, err := w.w.Write(buf); err != nil {
		return err
	}

	_, err := w.w.Write(data)
	return err
}

// maxVarintLen is the maximum number of bytes a length varint may occupy.
// The multiformats unsigned-varint spec caps practical varints at 9 bytes
// (63 bits), which comfortably covers any legitimate CAR block length.
const maxVarintLen = 9

// errVarintTruncated indicates the stream ended partway through a varint (after
// at least one continuation byte). This is distinct from a clean io.EOF that
// occurs before any varint byte, which legitimately marks end-of-blocks.
//
// It wraps io.ErrUnexpectedEOF: a mid-varint cut is a short read of an
// otherwise-valid stream, semantically the same as a mid-block-data short read
// (which io.ReadFull already reports as io.ErrUnexpectedEOF). Wrapping keeps
// both truncation sites classifiable by a single sentinel so retry logic
// treats a cut-off download as transient rather than a permanent parse error.
var errVarintTruncated = fmt.Errorf("car: truncated varint: %w", io.ErrUnexpectedEOF)

// readUvarintFromReader reads a single unsigned varint from an io.Reader.
//
// A clean io.EOF before the first byte is returned verbatim (end of blocks).
// An EOF after one or more continuation bytes is reported as a truncation error
// so callers never mistake a cut-off stream for a complete CAR (H1). Non-minimal
// and overflowing encodings are rejected (M5).
func readUvarintFromReader(r io.Reader) (uint64, error) {
	// Fast path for types that implement io.ByteReader (bytes.Reader, bufio.Reader, etc.).
	if br, ok := r.(io.ByteReader); ok {
		return readUvarint(br)
	}
	// Slow path: a stack-allocated adapter avoids a per-call closure allocation.
	return readUvarint(&byteReaderAdapter{r: r})
}

// byteReaderAdapter turns a plain io.Reader into an io.ByteReader without
// allocating per read.
type byteReaderAdapter struct {
	r   io.Reader
	buf [1]byte
}

func (a *byteReaderAdapter) ReadByte() (byte, error) {
	if _, err := io.ReadFull(a.r, a.buf[:]); err != nil {
		return 0, err
	}
	return a.buf[0], nil
}

// readUvarint reads a varint one byte at a time, enforcing minimal encoding, an
// overflow/length bound, and truncation detection.
func readUvarint(br io.ByteReader) (uint64, error) {
	var x uint64
	var s uint
	for i := range maxVarintLen {
		b, err := br.ReadByte()
		if err != nil {
			if i > 0 && errors.Is(err, io.EOF) {
				// Mid-varint EOF is truncation, not a clean terminus.
				return 0, errVarintTruncated
			}
			return 0, err
		}

		if b < 0x80 {
			if i > 0 && b == 0 {
				// A trailing zero group means the value could have been encoded
				// in fewer bytes.
				return 0, errors.New("car: non-minimal varint encoding")
			}
			return x | uint64(b)<<s, nil
		}

		x |= uint64(b&0x7F) << s
		s += 7
	}

	return 0, errors.New("car: varint too long")
}

// writeUvarint writes an unsigned varint to a writer.
func writeUvarint(w io.Writer, v uint64) error {
	var buf [10]byte
	n := 0

	for v >= 0x80 {
		buf[n] = byte(v) | 0x80
		v >>= 7
		n++
	}

	buf[n] = byte(v)
	n++

	_, err := w.Write(buf[:n])
	return err
}

// readUvarintFromSlice parses a minimal unsigned varint (<= 9 bytes) at data[pos:],
// matching readUvarint's exact framing and error semantics.
func readUvarintFromSlice(data []byte, pos int) (uint64, int, error) {
	if pos >= len(data) {
		return 0, pos, io.EOF
	}
	// Fast single-byte varint (< 128).
	if data[pos] < 0x80 {
		return uint64(data[pos]), pos + 1, nil
	}
	var x uint64
	var s uint
	for i := range maxVarintLen {
		if pos+i >= len(data) {
			return 0, 0, errVarintTruncated
		}
		b := data[pos+i]
		if b < 0x80 {
			if i > 0 && b == 0 {
				return 0, 0, errors.New("car: non-minimal varint encoding")
			}
			return x | uint64(b)<<s, pos + i + 1, nil
		}
		x |= uint64(b&0x7F) << s
		s += 7
	}
	return 0, 0, errors.New("car: varint too long")
}

func parseBlocksFromSlice(data []byte, pos int, fn func(cbor.CID, []byte) error) (int, error) {
	count := 0
	for pos < len(data) {
		blockLen, nextPos, err := readUvarintFromSlice(data, pos)
		if err != nil {
			return 0, fmt.Errorf("car: reading block length: %w", err)
		}
		pos = nextPos
		if blockLen == 0 {
			return 0, errors.New("car: zero-length block")
		}
		if blockLen > MaxBlockSize {
			return 0, fmt.Errorf("car: block length %d exceeds max size", blockLen)
		}
		if uint64(len(data)-pos) < blockLen {
			return 0, errVarintTruncated
		}
		end := pos + int(blockLen)
		blockBuf := data[pos:end]
		pos = end

		cid, cidLen, err := cbor.ParseCIDPrefix(blockBuf)
		if err != nil {
			return 0, fmt.Errorf("car: parsing block CID: %w", err)
		}
		blockData := blockBuf[cidLen:len(blockBuf):len(blockBuf)]
		expected := cbor.ComputeCID(cid.Codec(), blockData)
		if !expected.Equal(cid) {
			return 0, fmt.Errorf("car: block CID mismatch: claimed %s, computed %s", cid.String(), expected.String())
		}
		count++
		if fn != nil {
			if err := fn(cid, blockData); err != nil {
				return 0, err
			}
		}
	}
	return count, nil
}

// ReadBlocksNoCopy parses a CAR v1 byte slice in place without copying block
// payloads. Each verified block's 3-index slice data[start:end:end] is passed
// to fn, so callers MUST NOT mutate data while any retained block slice is live.
func ReadBlocksNoCopy(data []byte, fn func(cid cbor.CID, blockData []byte) error) (Header, int, error) {
	headerLen, pos, err := readUvarintFromSlice(data, 0)
	if err != nil {
		return Header{}, 0, fmt.Errorf("car: reading header length: %w", err)
	}
	if headerLen > MaxBlockSize {
		return Header{}, 0, fmt.Errorf("car: header length %d exceeds max size", headerLen)
	}
	if uint64(len(data)-pos) < headerLen {
		return Header{}, 0, fmt.Errorf("car: reading header: %w", io.ErrUnexpectedEOF)
	}
	hdrEnd := pos + int(headerLen)
	header, err := parseHeaderBytes(data[pos:hdrEnd])
	if err != nil {
		return Header{}, 0, err
	}
	count, err := parseBlocksFromSlice(data, hdrEnd, fn)
	if err != nil {
		return Header{}, 0, err
	}
	return header, count, nil
}

// ReadBlocksStream reads all blocks from a CAR v1 reader, invoking fn for each
// verified block without allocating an intermediate []Block slice. Each block
// slice passed to fn has cap == len so appending to it never overwrites
// adjacent blocks in the backing slab.
func ReadBlocksStream(r io.Reader, fn func(cid cbor.CID, blockData []byte) error) (Header, int, error) {
	header, err := readHeaderFromReader(r)
	if err != nil {
		return Header{}, 0, err
	}

	// Fast single-slab path when the reader knows its exact remaining byte length
	// (e.g. *bytes.Reader, *bytes.Buffer, *strings.Reader).
	if sr, ok := r.(interface{ Len() int }); ok {
		rem := sr.Len()
		if rem == 0 {
			return header, 0, nil
		}
		if rem > 0 && uint64(rem) <= MaxBlockSize*32 {
			slab := make([]byte, rem)
			if _, err := io.ReadFull(r, slab); err != nil {
				return Header{}, 0, fmt.Errorf("car: reading blocks: %w", err)
			}
			count, err := parseBlocksFromSlice(slab, 0, fn)
			if err != nil {
				return Header{}, 0, err
			}
			return header, count, nil
		}
	}

	var byteReader io.ByteReader
	var adapter byteReaderAdapter
	if br, ok := r.(io.ByteReader); ok {
		byteReader = br
	} else {
		adapter.r = r
		byteReader = &adapter
	}

	count := 0
	var slab []byte
	nextSlabCap := 4096
	for {
		blockLen, err := readUvarint(byteReader)
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return Header{}, 0, fmt.Errorf("car: reading block length: %w", err)
		}
		if blockLen == 0 {
			return Header{}, 0, errors.New("car: zero-length block")
		}
		if blockLen > MaxBlockSize {
			return Header{}, 0, fmt.Errorf("car: block length %d exceeds max size", blockLen)
		}

		n := int(blockLen)
		var buf []byte
		if n <= 16384 {
			if len(slab) < n {
				c := max(nextSlabCap, n)
				slab = make([]byte, c)
				nextSlabCap = min(c*2, 32768)
			}
			buf = slab[:n:n]
			slab = slab[n:]
		} else {
			buf = make([]byte, n)
		}

		if _, err := io.ReadFull(r, buf); err != nil {
			if errors.Is(err, io.EOF) {
				return Header{}, 0, errVarintTruncated
			}
			return Header{}, 0, fmt.Errorf("car: reading block: %w", err)
		}

		cid, cidLen, err := cbor.ParseCIDPrefix(buf)
		if err != nil {
			return Header{}, 0, fmt.Errorf("car: parsing block CID: %w", err)
		}
		data := buf[cidLen:n:n]
		expected := cbor.ComputeCID(cid.Codec(), data)
		if !expected.Equal(cid) {
			return Header{}, 0, fmt.Errorf("car: block CID mismatch: claimed %s, computed %s", cid.String(), expected.String())
		}
		count++
		if fn != nil {
			if err := fn(cid, data); err != nil {
				return Header{}, 0, err
			}
		}
	}

	return header, count, nil
}

// ReadAll reads all blocks from a CAR v1 reader into memory.
func ReadAll(r io.Reader) (Header, []Block, error) {
	var blocks []Block
	if sr, ok := r.(interface{ Len() int }); ok {
		if rem := sr.Len(); rem > 60 {
			blocks = make([]Block, 0, max(4, (rem-60)/160))
		}
	}
	header, _, err := ReadBlocksStream(r, func(cid cbor.CID, blockData []byte) error {
		blocks = append(blocks, Block{CID: cid, Data: blockData})
		return nil
	})
	if err != nil {
		return Header{}, nil, err
	}
	return header, blocks, nil
}

// WriteAll writes a complete CAR v1 file.
func WriteAll(w io.Writer, roots []cbor.CID, blocks []Block) error {
	if bb, ok := w.(*bytes.Buffer); ok {
		if err := writeHeaderBuffer(bb, roots); err != nil {
			return err
		}
		var scratch [46]byte
		for i := range blocks {
			cidLen := cbor.CIDByteLen(&blocks[i].CID)
			blockLen := uint64(cidLen + len(blocks[i].Data))
			buf := cbor.AppendUvarint(scratch[:0], blockLen)
			buf = blocks[i].CID.AppendBytes(buf)
			_, _ = bb.Write(buf)
			_, _ = bb.Write(blocks[i].Data)
		}
		return nil
	}
	if err := writeHeader(w, roots); err != nil {
		return err
	}
	cw := Writer{w: w}
	for i := range blocks {
		if err := cw.WriteBlock(blocks[i].CID, blocks[i].Data); err != nil {
			return err
		}
	}
	return nil
}

// RoundTrip reads a CAR file and writes it back, useful for testing.
func RoundTrip(data []byte) ([]byte, error) {
	header, blocks, err := ReadAll(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}

	var buf bytes.Buffer
	buf.Grow(len(data))
	if err := WriteAll(&buf, header.Roots, blocks); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}
