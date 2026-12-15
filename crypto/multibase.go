package crypto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/bits"

	"github.com/mr-tron/base58"
)

const (
	base58Alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
	b58ChunkBase10 = uint64(430804206899405824) // 58^10 < 2^59
)

var (
	// Public key multicodec varint prefixes.
	multicodecP256Pub    = []byte{0x80, 0x24} // 0x1200
	multicodecK256Pub    = []byte{0xe7, 0x01} // 0xE7
	multicodecP256PubArr = [2]byte{0x80, 0x24}
	multicodecK256PubArr = [2]byte{0xe7, 0x01}

	b58Pow = [11]uint64{
		1,
		58,
		3364,
		195112,
		11316496,
		656356768,
		38068692544,
		2207984167552,
		128063081718016,
		7427658739644928,
		b58ChunkBase10,
	}

	b58DecodeTable = func() [256]int8 {
		var tbl [256]int8
		for i := range tbl {
			tbl[i] = -1
		}
		for i := range len(base58Alphabet) {
			tbl[base58Alphabet[i]] = int8(i)
		}
		return tbl
	}()
)

// appendBase58BTC35 appends the base58btc encoding of a 35-byte slice (2-byte
// multicodec prefix + 33-byte compressed SEC1 key) to dst on the stack using
// 64-bit limb division by 58^10.
func appendBase58BTC35(dst []byte, src *[35]byte) []byte {
	zeros := 0
	for zeros < len(src) && src[zeros] == 0 {
		zeros++
	}

	// Load 35-byte big-endian integer into 5 uint64 words w[0..4] (w[0] = MSW).
	var w [5]uint64
	w[0] = uint64(src[0])<<16 | uint64(src[1])<<8 | uint64(src[2])
	w[1] = binary.BigEndian.Uint64(src[3:11])
	w[2] = binary.BigEndian.Uint64(src[11:19])
	w[3] = binary.BigEndian.Uint64(src[19:27])
	w[4] = binary.BigEndian.Uint64(src[27:35])

	first := 0
	for first < 5 && w[first] == 0 {
		first++
	}

	var b58 [52]byte
	pos := len(b58)
	for first < 5 {
		var rem uint64
		for j := first; j < 5; j++ {
			w[j], rem = bits.Div64(rem, w[j], b58ChunkBase10)
		}
		for first < 5 && w[first] == 0 {
			first++
		}
		if first < 5 {
			// Emit full 10-digit base58 chunk.
			for range 10 {
				pos--
				b58[pos] = base58Alphabet[rem%58]
				rem /= 58
			}
		} else {
			// Most significant chunk: omit leading '1' digits.
			for rem != 0 {
				pos--
				b58[pos] = base58Alphabet[rem%58]
				rem /= 58
			}
		}
	}

	for range zeros {
		dst = append(dst, '1')
	}
	return append(dst, b58[pos:]...)
}

func encodeMultibase33(prefix [2]byte, key *[33]byte) string {
	var raw [35]byte
	raw[0] = prefix[0]
	raw[1] = prefix[1]
	copy(raw[2:], key[:])

	var out [64]byte
	out[0] = 'z'
	res := appendBase58BTC35(out[:1], &raw)
	return string(res)
}

func encodeDIDKey33(prefix [2]byte, key *[33]byte) string {
	var raw [35]byte
	raw[0] = prefix[0]
	raw[1] = prefix[1]
	copy(raw[2:], key[:])

	var out [72]byte
	copy(out[:9], "did:key:z")
	res := appendBase58BTC35(out[:9], &raw)
	return string(res)
}

// decodeMultibaseInto decodes a z-prefixed base58btc multibase string into dst
// without heap allocations for payloads up to 100 base58 characters, batching
// 10 base58 digits per 64-bit limb multiply.
func decodeMultibaseInto(dst *[104]byte, s string) ([]byte, error) {
	if len(s) == 0 {
		return nil, errors.New("crypto: empty multibase string")
	}
	if s[0] != 'z' {
		return nil, fmt.Errorf("crypto: expected 'z' multibase prefix, got %q", s[0])
	}
	b58 := s[1:]
	if len(b58) == 0 {
		return nil, errors.New("crypto: base58 decode: zero length string")
	}
	if len(b58) > 100 {
		raw, err := base58.Decode(b58)
		if err != nil {
			return nil, fmt.Errorf("crypto: base58 decode: %w", err)
		}
		return raw, nil
	}

	zeros := 0
	for zeros < len(b58) && b58[zeros] == '1' {
		zeros++
	}

	// 100 base58 chars < 58^100 < 2^586 -> fits in at most 10 uint64 limbs.
	var limbs [10]uint64
	nLimbs := 0
	for idx := zeros; idx < len(b58); {
		chunkLen := min(10, len(b58)-idx)
		var chunkVal uint64
		for k := range chunkLen {
			c := b58[idx+k]
			val := b58DecodeTable[c]
			if val < 0 {
				return nil, fmt.Errorf("crypto: base58 decode: invalid base58 digit (%q)", c)
			}
			chunkVal = chunkVal*58 + uint64(val)
		}
		idx += chunkLen

		mult := b58Pow[chunkLen]
		carry := chunkVal
		for j := range nLimbs {
			hi, lo := bits.Mul64(limbs[j], mult)
			var c uint64
			lo, c = bits.Add64(lo, carry, 0)
			limbs[j] = lo
			carry = hi + c
		}
		if carry != 0 {
			limbs[nLimbs] = carry
			nLimbs++
		}
	}

	clear(dst[:zeros])
	pos := zeros
	if nLimbs > 0 {
		top := limbs[nLimbs-1]
		topBytes := 8 - (bits.LeadingZeros64(top) >> 3)
		for b := topBytes - 1; b >= 0; b-- {
			dst[pos] = byte(top >> (uint(b) * 8))
			pos++
		}
		for j := nLimbs - 2; j >= 0; j-- {
			binary.BigEndian.PutUint64(dst[pos:pos+8], limbs[j])
			pos += 8
		}
	}
	return dst[:pos], nil
}

// matchPrefix returns true if the prefix matches the expected bytes.
func matchPrefix(prefix, expected []byte) bool {
	return len(prefix) == len(expected) && prefix[0] == expected[0] && prefix[1] == expected[1]
}
