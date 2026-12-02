package star

import (
	"bufio"
	"bytes"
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
	br        *bufio.Reader
	opts      ReadOptions
	metaType  string
	meta      map[string]any
	metaBytes []byte
	done      bool
	err       error
}

// Open reads and validates the STAR magic header and DRISL metadata frame from r.
func Open(r io.Reader, opts ReadOptions) (*Reader, error) {
	br, ok := r.(*bufio.Reader)
	if !ok {
		br = bufio.NewReader(r)
	}

	var magic [4]byte
	if _, err := io.ReadFull(br, magic[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("%w: %w", ErrInvalidMagic, err)
		}
		return nil, err
	}
	if magic != starMagic {
		return nil, ErrInvalidMagic
	}

	metaBytes, err := readFrame(br, opts.MaxMetaLength)
	if err != nil {
		return nil, err
	}
	meta, metaType, err := decodeMeta(metaBytes)
	if err != nil {
		return nil, err
	}

	return &Reader{
		br:        br,
		opts:      opts,
		metaType:  metaType,
		meta:      meta,
		metaBytes: metaBytes,
	}, nil
}

// Type returns the validated "$type" string from the archive metadata.
func (r *Reader) Type() string {
	return r.metaType
}

// Meta returns the decoded canonical DRISL metadata map.
func (r *Reader) Meta() map[string]any {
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

	control, err := r.br.ReadByte()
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
		_, trailErr := r.br.ReadByte()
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
		key, err := readFrame(r.br, r.opts.MaxKeyLength)
		if err != nil {
			r.err = err
			return Pair{}, false, err
		}
		val, err := readFrame(r.br, r.opts.MaxValueLength)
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
	if _, _, err := decodeMeta(metaBytes); err != nil {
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

func decodeMeta(metaBytes []byte) (map[string]any, string, error) {
	if len(metaBytes) == 0 {
		return nil, "", fmt.Errorf("%w: empty metadata", ErrInvalidMeta)
	}
	val, err := cbor.Unmarshal(metaBytes)
	if err != nil {
		return nil, "", fmt.Errorf("%w: %w", ErrInvalidMeta, err)
	}
	m, ok := val.(map[string]any)
	if !ok {
		return nil, "", fmt.Errorf("%w: metadata must be a CBOR map", ErrInvalidMeta)
	}
	rawType, exists := m["$type"]
	if !exists {
		return nil, "", fmt.Errorf("%w: missing $type", ErrInvalidMeta)
	}
	typ, ok := rawType.(string)
	if !ok {
		return nil, "", fmt.Errorf("%w: $type must be a string", ErrInvalidMeta)
	}
	// Verify canonical DRISL re-encoding matches wire bytes.
	reencoded, err := cbor.Marshal(m)
	if err != nil || !bytes.Equal(reencoded, metaBytes) {
		return nil, "", fmt.Errorf("%w: metadata is not canonical DRISL", ErrInvalidMeta)
	}
	return m, typ, nil
}

func readFrame(br *bufio.Reader, maxLen int) ([]byte, error) {
	n, _, err := cbor.ReadUvarintMinimalReader(br)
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
		buf := make([]byte, size)
		if _, err := io.ReadFull(br, buf); err != nil {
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
		got, err := io.ReadFull(br, buf[start:])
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
