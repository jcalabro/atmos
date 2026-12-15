package star

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"

	"github.com/jcalabro/atmos/cbor"
)

// MediaType is the MIME type for STAR archives.
const MediaType = "application/vnd.dasl.star"

var (
	// ErrInvalidMagic indicates the stream does not begin with the 4-byte STAR magic header.
	ErrInvalidMagic = errors.New("star: invalid magic header")
	// ErrInvalidMeta indicates the metadata frame is not a canonical DRISL map with a string $type.
	ErrInvalidMeta = errors.New("star: invalid metadata")
	// ErrInvalidControl indicates an unknown entry control byte.
	ErrInvalidControl = errors.New("star: invalid control byte")
	// ErrFrameTooLarge indicates a frame's declared length exceeds the configured limit.
	ErrFrameTooLarge = errors.New("star: frame exceeds maximum length")
	// ErrTrailingBytes indicates unexpected bytes after the 0x00 archive terminator.
	ErrTrailingBytes = errors.New("star: trailing bytes after archive end")
	// ErrUnexpectedEOF indicates the stream ended before the archive terminator.
	ErrUnexpectedEOF = errors.New("star: unexpected end of archive")
	// ErrWriterClosed indicates WritePair was called after Close.
	ErrWriterClosed = errors.New("star: writer already closed")
)

var starMagic = [4]byte{0x2a, 0x6c, 0x01, 0x00}

const (
	controlEnd  byte = 0x00
	controlPair byte = 0x01

	readChunkCap = 4096
)

// byteReadSource is satisfied directly by *bytes.Reader, *bytes.Buffer, and
// *bufio.Reader, avoiding a 4 KiB bufio.Reader allocation when reading from
// in-memory buffers.
type byteReadSource interface {
	io.Reader
	io.ByteReader
}

// Pair is a single opaque key/value entry in a STAR archive.
type Pair struct {
	Key   []byte
	Value []byte
}

// ReadOptions configures maximum frame lengths enforced before allocating.
// A limit <= 0 means unlimited.
type ReadOptions struct {
	MaxMetaLength  int
	MaxKeyLength   int
	MaxValueLength int
}

// Reader streams key/value pairs from a STAR archive.
type Reader struct {
	src       byteReadSource
	opts      ReadOptions
	metaType  string
	meta      map[string]any
	metaBytes []byte
	slab      []byte
	slabHint  int
	done      bool
	err       error
}

// Open reads and validates the STAR magic header and DRISL metadata frame from r.
func Open(r io.Reader, opts ReadOptions) (*Reader, error) {
	remHint := 0
	if sr, ok := r.(interface{ Len() int }); ok {
		remHint = sr.Len()
	}

	src, ok := r.(byteReadSource)
	if !ok {
		src = bufio.NewReader(r)
	}

	var magic [4]byte
	if _, err := io.ReadFull(src, magic[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("%w: %w", ErrInvalidMagic, err)
		}
		return nil, err
	}
	if magic != starMagic {
		return nil, ErrInvalidMagic
	}

	sr := &Reader{
		src:      src,
		opts:     opts,
		slabHint: remHint,
	}

	metaBytes, err := sr.readFrame(opts.MaxMetaLength)
	if err != nil {
		return nil, err
	}
	metaType, err := validateMetaType(metaBytes, false)
	if err != nil {
		return nil, err
	}
	sr.metaBytes = metaBytes
	sr.metaType = metaType
	return sr, nil
}

// Type returns the validated "$type" string from the archive metadata.
func (r *Reader) Type() string {
	return r.metaType
}

// Meta returns the decoded canonical DRISL metadata map.
func (r *Reader) Meta() map[string]any {
	if r.meta == nil && len(r.metaBytes) > 0 {
		if val, err := cbor.Unmarshal(r.metaBytes); err == nil {
			if m, ok := val.(map[string]any); ok {
				r.meta = m
			}
		}
	}
	return r.meta
}

// MetaBytes returns the raw canonical DRISL metadata bytes.
func (r *Reader) MetaBytes() []byte {
	return r.metaBytes
}

// Next reads the next key/value pair from the archive.
// It returns (Pair{}, false, nil) after reading the 0x00 terminator and
// confirming EOF with no trailing bytes. Callers processing untrusted streams
// must not commit partial pairs until Next returns (Pair{}, false, nil).
func (r *Reader) Next() (Pair, bool, error) {
	if r.err != nil {
		return Pair{}, false, r.err
	}
	if r.done {
		return Pair{}, false, nil
	}

	control, err := r.src.ReadByte()
	if err != nil {
		if errors.Is(err, io.EOF) {
			r.err = ErrUnexpectedEOF
			return Pair{}, false, r.err
		}
		r.err = err
		return Pair{}, false, err
	}

	switch control {
	case controlEnd:
		r.done = true
		_, trailErr := r.src.ReadByte()
		if trailErr == nil {
			r.err = ErrTrailingBytes
			return Pair{}, false, r.err
		}
		if !errors.Is(trailErr, io.EOF) {
			r.err = trailErr
			return Pair{}, false, trailErr
		}
		return Pair{}, false, nil
	case controlPair:
		key, err := r.readFrame(r.opts.MaxKeyLength)
		if err != nil {
			r.err = err
			return Pair{}, false, err
		}
		val, err := r.readFrame(r.opts.MaxValueLength)
		if err != nil {
			r.err = err
			return Pair{}, false, err
		}
		return Pair{Key: key, Value: val}, true, nil
	default:
		r.err = fmt.Errorf("%w: 0x%02x", ErrInvalidControl, control)
		return Pair{}, false, r.err
	}
}

// Pairs returns an iterator over all key/value pairs in the archive.
func (r *Reader) Pairs() iter.Seq2[Pair, error] {
	return func(yield func(Pair, error) bool) {
		for {
			pair, ok, err := r.Next()
			if err != nil {
				yield(Pair{}, err)
				return
			}
			if !ok {
				return
			}
			if !yield(pair, nil) {
				return
			}
		}
	}
}

// Writer streams a STAR archive to an io.Writer.
type Writer struct {
	bw       *bufio.Writer
	buf      [10]byte
	closed   bool
	closeErr error
}

// NewWriter validates metaBytes as a canonical DRISL map containing a string
// "$type" and writes the STAR magic header and metadata frame to w.
func NewWriter(w io.Writer, metaBytes []byte) (*Writer, error) {
	if _, err := validateMetaType(metaBytes, true); err != nil {
		return nil, err
	}
	bw, ok := w.(*bufio.Writer)
	if !ok {
		bw = bufio.NewWriter(w)
	}
	sw := &Writer{bw: bw}
	if _, err := bw.Write(starMagic[:]); err != nil {
		return nil, err
	}
	if err := sw.writeFrame(metaBytes); err != nil {
		return nil, err
	}
	return sw, nil
}

// WritePair appends a key/value entry to the archive.
func (w *Writer) WritePair(key, value []byte) error {
	if w.closed {
		return ErrWriterClosed
	}
	if err := w.bw.WriteByte(controlPair); err != nil {
		return err
	}
	if err := w.writeFrame(key); err != nil {
		return err
	}
	return w.writeFrame(value)
}

// Flush writes any buffered archive bytes to the underlying io.Writer.
func (w *Writer) Flush() error {
	return w.bw.Flush()
}

// Close writes the 0x00 archive terminator and flushes the underlying buffer.
func (w *Writer) Close() error {
	if w.closed {
		return w.closeErr
	}
	w.closed = true
	if err := w.bw.WriteByte(controlEnd); err != nil {
		w.closeErr = err
		return err
	}
	w.closeErr = w.bw.Flush()
	return w.closeErr
}

func (w *Writer) writeFrame(data []byte) error {
	varint := cbor.AppendUvarint(w.buf[:0], uint64(len(data)))
	if _, err := w.bw.Write(varint); err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	_, err := w.bw.Write(data)
	return err
}

// validateMetaType verifies that metaBytes is a single canonically encoded
// DRISL/DAG-CBOR map with a string "$type" entry and zero trailing bytes,
// performing zero heap allocations when copyType is false.
func validateMetaType(metaBytes []byte, copyType bool) (string, error) {
	if len(metaBytes) == 0 {
		return "", fmt.Errorf("%w: empty metadata", ErrInvalidMeta)
	}
	if metaBytes[0]>>5 != 5 {
		return "", fmt.Errorf("%w: metadata must be a CBOR map", ErrInvalidMeta)
	}
	count, pos, err := cbor.ReadMapHeader(metaBytes, 0)
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidMeta, err)
	}
	var prevStart, prevEnd int
	var typ string
	hasType := false
	for i := range count {
		keyStart, keyEnd, newPos, err := cbor.ReadTextKey(metaBytes, pos)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrInvalidMeta, err)
		}
		if i > 0 {
			if err := cbor.CheckMapKeyOrder(metaBytes, prevStart, prevEnd, keyStart, keyEnd); err != nil {
				return "", fmt.Errorf("%w: %w", ErrInvalidMeta, err)
			}
		}
		prevStart, prevEnd = keyStart, keyEnd
		pos = newPos
		if string(metaBytes[keyStart:keyEnd]) == "$type" {
			t, nextPos, err := cbor.ReadText(metaBytes, pos)
			if err != nil {
				return "", fmt.Errorf("%w: $type must be a string", ErrInvalidMeta)
			}
			if !copyType {
				typ = t
			}
			hasType = true
			pos = nextPos
			continue
		}
		pos, err = cbor.SkipValue(metaBytes, pos)
		if err != nil {
			return "", fmt.Errorf("%w: %w", ErrInvalidMeta, err)
		}
	}
	if pos != len(metaBytes) {
		return "", fmt.Errorf("%w: trailing bytes after metadata", ErrInvalidMeta)
	}
	if !hasType {
		return "", fmt.Errorf("%w: missing $type", ErrInvalidMeta)
	}
	return typ, nil
}

func (r *Reader) allocSmallFrame(size int) []byte {
	if len(r.slab) < size {
		chunk := 8192
		if r.slabHint > 0 {
			chunk = min(max(r.slabHint, size), 65536)
			r.slabHint = max(r.slabHint-chunk, 0)
		} else if chunk < size {
			chunk = size
		}
		r.slab = make([]byte, chunk)
	}
	buf := r.slab[:size:size]
	r.slab = r.slab[size:]
	return buf
}

func (r *Reader) readFrame(maxLen int) ([]byte, error) {
	n, _, err := cbor.ReadUvarintMinimalReader(r.src)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("%w: %w", ErrUnexpectedEOF, err)
		}
		return nil, fmt.Errorf("star: invalid frame length: %w", err)
	}
	if maxLen > 0 && n > uint64(maxLen) {
		return nil, fmt.Errorf("%w: %d > %d", ErrFrameTooLarge, n, maxLen)
	}
	if n > uint64(math.MaxInt) {
		return nil, fmt.Errorf("%w: %d exceeds max int", ErrFrameTooLarge, n)
	}
	size := int(n)
	if size == 0 {
		return []byte{}, nil
	}
	if size <= readChunkCap {
		buf := r.allocSmallFrame(size)
		if _, err := io.ReadFull(r.src, buf); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, fmt.Errorf("%w: %w", ErrUnexpectedEOF, err)
			}
			return nil, err
		}
		return buf, nil
	}

	// Read large frames incrementally so a truncated header cannot force a large upfront allocation.
	buf := make([]byte, 0, readChunkCap)
	remaining := size
	for remaining > 0 {
		want := min(remaining, max(cap(buf)-len(buf), readChunkCap))
		if len(buf)+want > cap(buf) {
			newCap := min(size, max(cap(buf)*2, len(buf)+want))
			grown := make([]byte, len(buf), newCap)
			copy(grown, buf)
			buf = grown
		}
		start := len(buf)
		buf = buf[:start+want]
		got, err := io.ReadFull(r.src, buf[start:])
		buf = buf[:start+got]
		remaining -= got
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, fmt.Errorf("%w: %w", ErrUnexpectedEOF, err)
			}
			return nil, err
		}
	}
	return buf, nil
}
