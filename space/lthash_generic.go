//go:build !amd64

package space

import "encoding/binary"

func ltHashAdd2048(dst, src *[LtHashStateSize]byte) {
	const msbMask = uint64(0x8000800080008000)
	const loMask = ^msbMask
	for i := 0; i < LtHashStateSize; i += 8 {
		a := binary.LittleEndian.Uint64(dst[i : i+8])
		b := binary.LittleEndian.Uint64(src[i : i+8])
		lo := (a & loMask) + (b & loMask)
		res := lo ^ ((a ^ b) & msbMask)
		binary.LittleEndian.PutUint64(dst[i:i+8], res)
	}
}

func ltHashSub2048(dst, src *[LtHashStateSize]byte) {
	const msbMask = uint64(0x8000800080008000)
	const loMask = ^msbMask
	for i := 0; i < LtHashStateSize; i += 8 {
		a := binary.LittleEndian.Uint64(dst[i : i+8])
		b := binary.LittleEndian.Uint64(src[i : i+8])
		diff := (a | msbMask) - (b & loMask)
		res := diff ^ ((a ^ ^b) & msbMask)
		binary.LittleEndian.PutUint64(dst[i:i+8], res)
	}
}
