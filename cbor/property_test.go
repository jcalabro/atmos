package cbor

import (
	"bytes"
	"math"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestProperty_CompareCBORKeysMatchesEncodedBytes verifies the fundamental
// DAG-CBOR invariant: CompareCBORKeys(a, b) has the exact same sign as
// bytes.Compare(AppendText(nil, a), AppendText(nil, b)), and CheckMapKeyOrder
// agrees on all pairs.
func TestProperty_CompareCBORKeysMatchesEncodedBytes(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(0xdeadbeef, 0xcafebabe))

	// Include boundary lengths around CBOR header transitions (0, 23, 24, 255, 256).
	keys := []string{
		"", "a", "b", "aa", "ab", "ba", "$type", "text", "langs",
		string(bytes.Repeat([]byte{'a'}, 23)),
		string(bytes.Repeat([]byte{'z'}, 23)),
		string(bytes.Repeat([]byte{'a'}, 24)),
		string(bytes.Repeat([]byte{'a'}, 255)),
		string(bytes.Repeat([]byte{'a'}, 256)),
		"café", "日本語",
	}
	for range 60 {
		n := rng.IntN(40)
		b := make([]byte, n)
		for i := range b {
			b[i] = byte('a' + rng.IntN(26))
		}
		keys = append(keys, string(b))
	}

	encoded := make([][]byte, len(keys))
	for i, k := range keys {
		encoded[i] = AppendText(nil, k)
	}

	for i, a := range keys {
		for j, b := range keys {
			got := CompareCBORKeys(a, b)
			want := bytes.Compare(encoded[i], encoded[j])
			require.Equal(t, want, got, "CompareCBORKeys(%q, %q) != bytes.Compare(CBOR)", a, b)

			// Verify CheckMapKeyOrder agrees.
			buf := append([]byte(a), b...)
			err := CheckMapKeyOrder(buf, 0, len(a), len(a), len(buf))
			if want < 0 {
				require.NoError(t, err, "CheckMapKeyOrder(%q, %q) should succeed", a, b)
			} else {
				require.Error(t, err, "CheckMapKeyOrder(%q, %q) should fail", a, b)
			}
		}
	}
}

// TestProperty_IntegerBoundariesAllCodecs verifies every CBOR integer width
// boundary round-trips identically across Marshal, Encoder, AppendInt,
// Unmarshal, UnmarshalNoCopy, UnmarshalReader, ReadInt, and SkipValue.
func TestProperty_IntegerBoundariesAllCodecs(t *testing.T) {
	t.Parallel()
	vals := []int64{
		0, 1, 22, 23, 24, 25,
		254, 255, 256, 257,
		65534, 65535, 65536, 65537,
		1<<32 - 2, 1<<32 - 1, 1 << 32, 1<<32 + 1,
		math.MaxInt64 - 1, math.MaxInt64,
		-1, -2, -23, -24, -25, -26,
		-255, -256, -257, -258,
		-65535, -65536, -65537, -65538,
		-(1 << 32), -(1 << 32) - 1, -(1 << 32) - 2,
		math.MinInt64 + 1, math.MinInt64,
	}

	for _, v := range vals {
		bMarshal, err := Marshal(v)
		require.NoError(t, err)

		var encBuf bytes.Buffer
		require.NoError(t, NewEncoder(&encBuf).WriteInt(v))
		require.Equal(t, bMarshal, encBuf.Bytes(), "Encoder != Marshal for %d", v)

		bAppend := AppendInt(nil, v)
		require.Equal(t, bMarshal, bAppend, "AppendInt != Marshal for %d", v)

		u1, err := Unmarshal(bMarshal)
		require.NoError(t, err)
		require.Equal(t, v, u1)

		u2, err := UnmarshalNoCopy(bMarshal)
		require.NoError(t, err)
		require.Equal(t, v, u2)

		u3, err := UnmarshalReader(bytes.NewReader(bMarshal))
		require.NoError(t, err)
		require.Equal(t, v, u3)

		ri, pos, err := ReadInt(bMarshal, 0)
		require.NoError(t, err)
		require.Equal(t, v, ri)
		require.Equal(t, len(bMarshal), pos)

		sp, err := SkipValue(bMarshal, 0)
		require.NoError(t, err)
		require.Equal(t, len(bMarshal), sp)
	}
}

// TestProperty_RandomTreesAllDecodersAgree generates random valid DAG-CBOR
// value trees and verifies Marshal, Encoder, Unmarshal, UnmarshalNoCopy,
// UnmarshalReader, and SkipValue all agree completely.
func TestProperty_RandomTreesAllDecodersAgree(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1337, 4242))

	var genValue func(depth int) any
	genValue = func(depth int) any {
		maxKind := 9
		if depth >= 4 {
			maxKind = 7 // scalars only at leaf depth
		}
		switch rng.IntN(maxKind) {
		case 0:
			return nil
		case 1:
			return rng.IntN(2) == 1
		case 2:
			return int64(rng.Uint64())
		case 3:
			// Finite float64.
			return float64(rng.IntN(10000)-5000) / 13.0
		case 4:
			n := rng.IntN(40)
			b := make([]byte, n)
			for i := range b {
				b[i] = byte(' ' + rng.IntN(95))
			}
			return string(b)
		case 5:
			n := rng.IntN(40)
			b := make([]byte, n)
			for i := range b {
				b[i] = byte(rng.IntN(256))
			}
			return b
		case 6:
			codec := CodecDagCBOR
			if rng.IntN(2) == 1 {
				codec = CodecRaw
			}
			var payload [8]byte
			for i := range payload {
				payload[i] = byte(rng.IntN(256))
			}
			return ComputeCID(codec, payload[:])
		case 7:
			n := rng.IntN(6)
			arr := make([]any, n)
			for i := range arr {
				arr[i] = genValue(depth + 1)
			}
			return arr
		default:
			n := rng.IntN(8)
			m := make(map[string]any, n)
			for range n {
				klen := rng.IntN(16)
				kb := make([]byte, klen)
				for i := range kb {
					kb[i] = byte('a' + rng.IntN(26))
				}
				m[string(kb)] = genValue(depth + 1)
			}
			return m
		}
	}

	for range 200 {
		val := genValue(0)
		b1, err := Marshal(val)
		require.NoError(t, err)

		var buf bytes.Buffer
		require.NoError(t, NewEncoder(&buf).WriteValue(val))
		require.Equal(t, b1, buf.Bytes(), "Encoder != Marshal")

		d1, err := Unmarshal(b1)
		require.NoError(t, err)
		require.True(t, reflect.DeepEqual(val, d1), "Unmarshal mismatch")

		d2, err := UnmarshalNoCopy(b1)
		require.NoError(t, err)
		require.True(t, reflect.DeepEqual(val, d2), "UnmarshalNoCopy mismatch")

		r := bytes.NewReader(b1)
		d3, err := UnmarshalReader(r)
		require.NoError(t, err)
		require.Equal(t, 0, r.Len())
		require.True(t, reflect.DeepEqual(val, d3), "UnmarshalReader mismatch")

		sp, err := SkipValue(b1, 0)
		require.NoError(t, err)
		require.Equal(t, len(b1), sp)
	}
}
