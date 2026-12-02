package star

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"

	"github.com/jcalabro/atmos/cbor"
	"github.com/stretchr/testify/require"
)

type validFixture struct {
	Comment string `json:"comment"`
	StarHex string `json:"star_hex"`
	Decoded struct {
		Meta  map[string]any `json:"meta"`
		Pairs []struct {
			KeyHex   string `json:"key_hex"`
			ValueHex string `json:"value_hex"`
		} `json:"pairs"`
	} `json:"decoded"`
}

type invalidFixture struct {
	Comment string `json:"comment"`
	StarHex string `json:"star_hex"`
}

func readAllStar(r io.Reader, opts ReadOptions) (string, map[string]any, []Pair, error) {
	sr, err := Open(r, opts)
	if err != nil {
		return "", nil, nil, err
	}
	var pairs []Pair
	for p, err := range sr.Pairs() {
		if err != nil {
			return "", nil, nil, err
		}
		pairs = append(pairs, p)
	}
	return sr.Type(), sr.Meta(), pairs, nil
}

func TestStar_ValidFixtures(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile(filepath.Join("..", "testdata", "space", "star_valid_fixtures.json"))
	require.NoError(t, err)
	var fixtures []validFixture
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.NotEmpty(t, fixtures)

	for _, fx := range fixtures {
		t.Run(fx.Comment, func(t *testing.T) {
			t.Parallel()
			raw, err := hex.DecodeString(fx.StarHex)
			require.NoError(t, err)

			// Verify full buffer, 1-byte chunked reader, and DataErrReader.
			readers := []struct {
				name string
				mk   func() io.Reader
			}{
				{"full", func() io.Reader { return bytes.NewReader(raw) }},
				{"onebyte", func() io.Reader { return iotest.OneByteReader(bytes.NewReader(raw)) }},
				{"dataerr", func() io.Reader { return iotest.DataErrReader(bytes.NewReader(raw)) }},
			}

			var firstMetaBytes []byte
			var firstPairs []Pair
			for _, rd := range readers {
				sr, err := Open(rd.mk(), ReadOptions{})
				require.NoError(t, err, "reader=%s", rd.name)
				require.Equal(t, fx.Decoded.Meta["$type"], sr.Type())

				var got []Pair
				for p, err := range sr.Pairs() {
					require.NoError(t, err, "reader=%s", rd.name)
					got = append(got, p)
				}
				require.Len(t, got, len(fx.Decoded.Pairs), "reader=%s", rd.name)
				for i, wp := range fx.Decoded.Pairs {
					wantKey, err := hex.DecodeString(wp.KeyHex)
					require.NoError(t, err)
					wantVal, err := hex.DecodeString(wp.ValueHex)
					require.NoError(t, err)
					require.Equal(t, wantKey, got[i].Key)
					require.Equal(t, wantVal, got[i].Value)
				}
				if rd.name == "full" {
					firstMetaBytes = sr.MetaBytes()
					firstPairs = got
				}
			}

			// Re-encode with Writer and assert byte-for-byte equality with fixture.
			var out bytes.Buffer
			w, err := NewWriter(&out, firstMetaBytes)
			require.NoError(t, err)
			for _, p := range firstPairs {
				require.NoError(t, w.WritePair(p.Key, p.Value))
			}
			require.NoError(t, w.Close())
			require.Equal(t, raw, out.Bytes())

			// Truncation at every single byte offset 0..len(raw)-1 must fail cleanly.
			for cut := range len(raw) {
				_, _, _, err := readAllStar(bytes.NewReader(raw[:cut]), ReadOptions{})
				require.Error(t, err, "truncation at %d/%d should fail", cut, len(raw))
			}
		})
	}
}

func TestStar_InvalidFixtures(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile(filepath.Join("..", "testdata", "space", "star_invalid_fixtures.json"))
	require.NoError(t, err)
	var fixtures []invalidFixture
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.NotEmpty(t, fixtures)

	for _, fx := range fixtures {
		t.Run(fx.Comment, func(t *testing.T) {
			t.Parallel()
			raw, err := hex.DecodeString(fx.StarHex)
			require.NoError(t, err)

			_, _, _, err = readAllStar(bytes.NewReader(raw), ReadOptions{})
			require.Error(t, err, "full reader should reject: %s", fx.Comment)

			_, _, _, err = readAllStar(iotest.OneByteReader(bytes.NewReader(raw)), ReadOptions{})
			require.Error(t, err, "one-byte reader should reject: %s", fx.Comment)
		})
	}
}

func TestStar_LimitsAndMemoryCap(t *testing.T) {
	t.Parallel()

	metaBytes, err := cbor.Marshal(map[string]any{"$type": "test"})
	require.NoError(t, err)

	t.Run("meta limit enforced before allocation", func(t *testing.T) {
		t.Parallel()
		// Declare a 4 GiB meta frame with 0 payload bytes.
		var bad bytes.Buffer
		bad.Write(starMagic[:])
		bad.Write(cbor.AppendUvarint(nil, 4<<30))
		_, err := Open(&bad, ReadOptions{MaxMetaLength: 64 << 10})
		require.ErrorIs(t, err, ErrFrameTooLarge)
	})

	t.Run("key and value limits enforced before allocation", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		w, err := NewWriter(&buf, metaBytes)
		require.NoError(t, err)
		require.NoError(t, w.WritePair([]byte("12345"), []byte("1234567890")))
		require.NoError(t, w.Close())

		_, _, _, err = readAllStar(bytes.NewReader(buf.Bytes()), ReadOptions{MaxKeyLength: 4})
		require.ErrorIs(t, err, ErrFrameTooLarge)

		_, _, _, err = readAllStar(bytes.NewReader(buf.Bytes()), ReadOptions{MaxValueLength: 9})
		require.ErrorIs(t, err, ErrFrameTooLarge)
	})

	t.Run("writer rejects invalid meta and write after close", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		_, err := NewWriter(&buf, []byte{0xa0}) // missing $type
		require.ErrorIs(t, err, ErrInvalidMeta)

		w, err := NewWriter(&buf, metaBytes)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		require.NoError(t, w.Close()) // idempotent close
		require.ErrorIs(t, w.WritePair([]byte("k"), []byte("v")), ErrWriterClosed)
	})

	t.Run("large frames exercise chunked read path and flush", func(t *testing.T) {
		t.Parallel()
		for _, size := range []int{4096, 4097, 16385} {
			val := bytes.Repeat([]byte{0xab}, size)
			var buf bytes.Buffer
			w, err := NewWriter(&buf, metaBytes)
			require.NoError(t, err)
			require.NoError(t, w.WritePair([]byte("big"), val))
			require.NoError(t, w.Flush())
			require.NoError(t, w.Close())

			_, _, pairs, err := readAllStar(bytes.NewReader(buf.Bytes()), ReadOptions{MaxValueLength: 1 << 20})
			require.NoError(t, err)
			require.Len(t, pairs, 1)
			require.Equal(t, val, pairs[0].Value)

			// Truncated mid-value inside chunked read loop fails with ErrUnexpectedEOF.
			_, _, _, err = readAllStar(bytes.NewReader(buf.Bytes()[:len(buf.Bytes())-100]), ReadOptions{MaxValueLength: 1 << 20})
			require.ErrorIs(t, err, ErrUnexpectedEOF)
		}
	})

	t.Run("explicit sentinel errors", func(t *testing.T) {
		t.Parallel()
		_, err := Open(bytes.NewReader([]byte{0x00, 0x01, 0x02, 0x03}), ReadOptions{})
		require.ErrorIs(t, err, ErrInvalidMagic)

		var buf bytes.Buffer
		w, err := NewWriter(&buf, metaBytes)
		require.NoError(t, err)
		require.NoError(t, w.Close())

		// Trailing byte after 0x00 terminator.
		withTrail := append(append([]byte(nil), buf.Bytes()...), 0x00)
		_, _, _, err = readAllStar(bytes.NewReader(withTrail), ReadOptions{})
		require.ErrorIs(t, err, ErrTrailingBytes)

		// Unknown control byte 0x02 instead of 0x00/0x01.
		badCtrl := append([]byte(nil), buf.Bytes()...)
		badCtrl[len(badCtrl)-1] = 0x02
		_, _, _, err = readAllStar(bytes.NewReader(badCtrl), ReadOptions{})
		require.ErrorIs(t, err, ErrInvalidControl)
	})
}

func FuzzStarRead(f *testing.F) {
	metaBytes, _ := cbor.Marshal(map[string]any{"$type": "fuzz"})
	var buf bytes.Buffer
	if w, err := NewWriter(&buf, metaBytes); err == nil {
		_ = w.WritePair([]byte("k1"), []byte("v1"))
		_ = w.Close()
		f.Add(buf.Bytes())
	}
	f.Add([]byte{0x2a, 0x6c, 0x01, 0x00, 0x08, 0xa1, 0x65, '$', 't', 'y', 'p', 'e', 0x60, 0x00})
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, data []byte) {
		sr, err := Open(bytes.NewReader(data), ReadOptions{
			MaxMetaLength:  64 << 10,
			MaxKeyLength:   4 << 10,
			MaxValueLength: 1 << 20,
		})
		if err != nil {
			return
		}
		var pairs []Pair
		for p, err := range sr.Pairs() {
			if err != nil {
				return
			}
			pairs = append(pairs, p)
		}
		// Any validly decoded STAR archive must re-encode to the exact same bytes.
		var out bytes.Buffer
		w, err := NewWriter(&out, sr.MetaBytes())
		if err != nil {
			t.Fatalf("NewWriter failed on valid MetaBytes: %v", err)
		}
		for _, p := range pairs {
			if err := w.WritePair(p.Key, p.Value); err != nil {
				t.Fatalf("WritePair failed: %v", err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		if !bytes.Equal(out.Bytes(), data) {
			t.Fatalf("re-encoded STAR differs from original input")
		}
	})
}

func BenchmarkStarRoundTrip(b *testing.B) {
	metaBytes, err := cbor.Marshal(map[string]any{"$type": "atproto-space-repo", "ver": int64(1)})
	if err != nil {
		b.Fatal(err)
	}
	key := []byte("org.example.post/3l9k2xyz98765")
	val := bytes.Repeat([]byte("a"), 256)

	var archive bytes.Buffer
	w, err := NewWriter(&archive, metaBytes)
	if err != nil {
		b.Fatal(err)
	}
	for range 100 {
		if err := w.WritePair(key, val); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
	raw := archive.Bytes()

	b.ReportAllocs()
	for b.Loop() {
		sr, err := Open(bytes.NewReader(raw), ReadOptions{
			MaxMetaLength:  64 << 10,
			MaxKeyLength:   4 << 10,
			MaxValueLength: 1 << 20,
		})
		if err != nil {
			b.Fatal(err)
		}
		for _, err := range sr.Pairs() {
			if err != nil {
				b.Fatal(err)
			}
		}
	}
}
