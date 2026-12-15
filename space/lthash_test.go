package space

import (
	"encoding/binary"
	"encoding/hex"
	"math/rand/v2"
	"testing"

	"github.com/jcalabro/atmos"
	"github.com/stretchr/testify/require"
	"lukechampine.com/blake3"
)

func TestLtHash_GoldenVectorsAndAlgebra(t *testing.T) {
	t.Parallel()

	t.Run("empty repo digest", func(t *testing.T) {
		t.Parallel()
		h := NewLtHash()
		d := h.Digest()
		require.Equal(t, EmptyRepoDigest, d)
		require.Equal(t, "e5a00aa9991ac8a5ee3109844d84a55583bd20572ad3ffcd42792f3c36b183ad", hex.EncodeToString(d[:]))
	})

	t.Run("TS reference golden vector one+two", func(t *testing.T) {
		t.Parallel()
		h1 := NewLtHash()
		h1.AddBytes([]byte("one"))
		h1.AddBytes([]byte("two"))
		d1 := h1.Digest()
		require.Equal(t, "ae05cb6d224379d9710c290c8529945c5b0e0fde9ead30b9699057ce701c63e7", hex.EncodeToString(d1[:]))

		// Commutativity: two + one == one + two.
		h2 := NewLtHash()
		h2.AddBytes([]byte("two"))
		h2.AddBytes([]byte("one"))
		require.Equal(t, h1.Digest(), h2.Digest())

		// Involution: remove both returns empty digest.
		h1.RemoveBytes([]byte("one"))
		h1.RemoveBytes([]byte("two"))
		require.Equal(t, EmptyRepoDigest, h1.Digest())
	})

	t.Run("FromState and Clone isolation", func(t *testing.T) {
		t.Parallel()
		h := NewLtHash()
		h.Add("org.example.post", "3l9k2abc", "bafyreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku")
		state := h.State()

		h2, err := LtHashFromState(state[:])
		require.NoError(t, err)
		require.Equal(t, h.Digest(), h2.Digest())

		clone := h.Clone()
		clone.Add("org.example.post", "other", "bafyreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku")
		require.NotEqual(t, h.Digest(), clone.Digest())

		empty, err := LtHashFromState(nil)
		require.NoError(t, err)
		require.Equal(t, EmptyRepoDigest, empty.Digest())

		_, err = LtHashFromState([]byte{1, 2, 3})
		require.Error(t, err)
	})

	t.Run("SWAR matches scalar uint16 across overflow and underflow", func(t *testing.T) {
		t.Parallel()
		// Force boundary lane values (0x0000, 0x0001, 0x7FFF, 0x8000, 0xFFFF).
		var initState [LtHashStateSize]byte
		boundaries := []uint16{0x0000, 0x0001, 0x7fff, 0x8000, 0xfffe, 0xffff}
		for i := range 1024 {
			binary.LittleEndian.PutUint16(initState[i*2:], boundaries[i%len(boundaries)])
		}

		swar, err := LtHashFromState(initState[:])
		require.NoError(t, err)
		scalar := initState

		rng := rand.New(rand.NewPCG(42, 99))
		for range 500 {
			var elem [24]byte
			for j := range elem {
				elem[j] = byte(rng.Uint32())
			}
			add := rng.IntN(2) == 0
			if add {
				swar.AddBytes(elem[:])
			} else {
				swar.RemoveBytes(elem[:])
			}
			naiveLtHashMix(&scalar, elem[:], add)
			require.Equal(t, scalar, swar.State())
		}
	})

	t.Run("ApplyOp create update delete", func(t *testing.T) {
		t.Parallel()
		h := NewLtHash()
		h.ApplyOp(RepoOp{Collection: "org.example.post", RKey: "1", CID: "cid1"})
		h.ApplyOp(RepoOp{Collection: "org.example.post", RKey: "1", Prev: "cid1", CID: "cid2"})
		h2 := NewLtHash()
		h2.Add("org.example.post", "1", "cid2")
		require.Equal(t, h2.Digest(), h.Digest())

		h.ApplyOp(RepoOp{Collection: "org.example.post", RKey: "1", Prev: "cid2"})
		require.Equal(t, EmptyRepoDigest, h.Digest())
	})

	t.Run("matches naive blake3 XOF across all chunk boundaries", func(t *testing.T) {
		t.Parallel()
		sizes := []int{0, 1, 3, 63, 64, 65, 92, 128, 511, 512, 513, 1023, 1024, 1025, 2048, 16384, 16385}
		h := NewLtHash()
		var want [LtHashStateSize]byte
		for idx, sz := range sizes {
			buf := make([]byte, sz)
			for i := range buf {
				buf[i] = byte(i*13 + idx*7 + 3)
			}
			h.AddBytes(buf)
			naiveLtHashMix(&want, buf, true)
			require.Equal(t, want, h.State(), "add mismatch at size %d", sz)
		}
		for idx := len(sizes) - 1; idx >= 0; idx-- {
			sz := sizes[idx]
			buf := make([]byte, sz)
			for i := range buf {
				buf[i] = byte(i*13 + idx*7 + 3)
			}
			h.RemoveBytes(buf)
			naiveLtHashMix(&want, buf, false)
			require.Equal(t, want, h.State(), "remove mismatch at size %d", sz)
		}
		require.Equal(t, EmptyRepoDigest, h.Digest())
	})
}

func naiveLtHashMix(state *[LtHashStateSize]byte, input []byte, add bool) {
	var buf [LtHashStateSize]byte
	hsh := blake3.New(LtHashStateSize, nil)
	_, _ = hsh.Write(input)
	xof := hsh.XOF()
	_, _ = xof.Read(buf[:1024])
	_, _ = xof.Read(buf[1024:2048])
	for i := 0; i < LtHashStateSize; i += 2 {
		a := binary.LittleEndian.Uint16(state[i : i+2])
		b := binary.LittleEndian.Uint16(buf[i : i+2])
		if add {
			binary.LittleEndian.PutUint16(state[i:i+2], a+b)
		} else {
			binary.LittleEndian.PutUint16(state[i:i+2], a-b)
		}
	}
}

func BenchmarkLtHashAdd(b *testing.B) {
	h := NewLtHash()
	coll := atmos.NSID("org.example.post")
	rkey := atmos.RecordKey("3l9k2xyz98765")
	cidStr := "bafyreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"
	b.ReportAllocs()
	for b.Loop() {
		h.Add(coll, rkey, cidStr)
	}
}
