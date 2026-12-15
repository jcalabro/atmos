package crypto

import (
	"encoding/binary"
	"errors"
	"math/bits"
)

// p256Fe is a 256-bit unsigned integer represented as 4 little-endian 64-bit limbs.
type p256Fe [4]uint64

const (
	// P-256 field prime p = 2^256 - 2^224 + 2^192 + 2^96 - 1.
	p256P0 = uint64(0xffffffffffffffff)
	p256P1 = uint64(0x00000000ffffffff)
	p256P2 = uint64(0x0000000000000000)
	p256P3 = uint64(0xffffffff00000001)
)

var (
	p256P = p256Fe{p256P0, p256P1, p256P2, p256P3}

	// R^2 mod p, where R = 2^256.
	p256R2 = p256Fe{
		0x0000000000000003,
		0xfffffffbffffffff,
		0xfffffffffffffffe,
		0x00000004fffffffd,
	}

	// Curve parameter b * R mod p (in Montgomery domain).
	p256BMont = p256Fe{
		0xd89cdf6229c4bddf,
		0xacf005cd78843090,
		0xe5a220abf7212ed6,
		0xdc30061d04874834,
	}

	// P-256 subgroup order n.
	p256OrderLimbs = p256Fe{
		0xf3b9cac2fc632551,
		0xbce6faada7179e84,
		0xffffffffffffffff,
		0xffffffff00000000,
	}

	// floor(n / 2) for low-S enforcement.
	p256HalfOrderLimbs = p256Fe{
		0x79dce5617e3192a8,
		0xde737d56d38bcf42,
		0x7fffffffffffffff,
		0x7fffffff80000000,
	}

	errSigLen64         = errors.New("crypto: signature must be 64 bytes")
	errP256HighS        = errors.New("crypto: P-256 signature has high-S value")
	errP256Verify       = errors.New("crypto: P-256 signature verification failed")
	errP256MalformedDER = errors.New("crypto: malformed P-256 ASN.1 signature")
)

func p256LoadBE(b []byte) p256Fe {
	_ = b[31]
	return p256Fe{
		binary.BigEndian.Uint64(b[24:32]),
		binary.BigEndian.Uint64(b[16:24]),
		binary.BigEndian.Uint64(b[8:16]),
		binary.BigEndian.Uint64(b[0:8]),
	}
}

func p256StoreBE(dst []byte, a p256Fe) {
	_ = dst[31]
	binary.BigEndian.PutUint64(dst[0:8], a[3])
	binary.BigEndian.PutUint64(dst[8:16], a[2])
	binary.BigEndian.PutUint64(dst[16:24], a[1])
	binary.BigEndian.PutUint64(dst[24:32], a[0])
}

func p256RawSub(a, b p256Fe) (p256Fe, uint64) {
	var out p256Fe
	var borrow uint64
	out[0], borrow = bits.Sub64(a[0], b[0], 0)
	out[1], borrow = bits.Sub64(a[1], b[1], borrow)
	out[2], borrow = bits.Sub64(a[2], b[2], borrow)
	out[3], borrow = bits.Sub64(a[3], b[3], borrow)
	return out, borrow
}

func p256LessThan(a, b p256Fe) bool {
	_, borrow := p256RawSub(a, b)
	return borrow != 0
}

func p256IsZero(a p256Fe) bool {
	return (a[0] | a[1] | a[2] | a[3]) == 0
}

func p256AddModP(a, b p256Fe) p256Fe {
	var sum p256Fe
	var c uint64
	sum[0], c = bits.Add64(a[0], b[0], 0)
	sum[1], c = bits.Add64(a[1], b[1], c)
	sum[2], c = bits.Add64(a[2], b[2], c)
	sum[3], c = bits.Add64(a[3], b[3], c)
	d, borrow := p256RawSub(sum, p256P)
	if c != 0 || borrow == 0 {
		return d
	}
	return sum
}

func p256SubModP(a, b p256Fe) p256Fe {
	d, borrow := p256RawSub(a, b)
	if borrow != 0 {
		var c uint64
		d[0], c = bits.Add64(d[0], p256P0, 0)
		d[1], c = bits.Add64(d[1], p256P1, c)
		d[2], c = bits.Add64(d[2], p256P2, c)
		d[3], _ = bits.Add64(d[3], p256P3, c)
	}
	return d
}

// p256MontStep performs one 64-bit Solinas-Montgomery reduction step:
// ((w0, w1, w2, w3, w4) + w0 * p) >> 64, using zero multiplications because
// p = 2^256 - 2^224 + 2^192 + 2^96 - 1.
func p256MontStep(w0, w1, w2, w3, w4 uint64) (r1, r2, r3, r4, carry uint64) {
	ql := w0 << 32
	qh := w0 >> 32

	var c uint64
	s1, c := bits.Add64(w1, ql, 0)
	s2, c := bits.Add64(w2, qh, c)
	s3, c := bits.Add64(w3, w0, c)
	s4, cAdd := bits.Add64(w4, w0, c)

	var b uint64
	r3, b = bits.Sub64(s3, ql, 0)
	r4, b = bits.Sub64(s4, qh, b)
	return s1, s2, r3, r4, cAdd - b
}

func p256MontReduce(t0, t1, t2, t3, t4, t5, t6, t7 uint64) p256Fe {
	var c, t8 uint64

	t1, t2, t3, t4, c0 := p256MontStep(t0, t1, t2, t3, t4)
	t5, c = bits.Add64(t5, c0, 0)
	t6, c = bits.Add64(t6, 0, c)
	t7, t8 = bits.Add64(t7, 0, c)

	t2, t3, t4, t5, c1 := p256MontStep(t1, t2, t3, t4, t5)
	t6, c = bits.Add64(t6, c1, 0)
	t7, c = bits.Add64(t7, 0, c)
	t8 += c

	t3, t4, t5, t6, c2 := p256MontStep(t2, t3, t4, t5, t6)
	t7, c = bits.Add64(t7, c2, 0)
	t8 += c

	t4, t5, t6, t7, c3 := p256MontStep(t3, t4, t5, t6, t7)
	t8 += c3

	res := p256Fe{t4, t5, t6, t7}
	d, borrow := p256RawSub(res, p256P)
	if t8 != 0 || borrow == 0 {
		return d
	}
	return res
}

// mulAdd4 multiplies b[0..3] by ai and adds into (t0, t1, t2, t3), returning
// the updated 4 limbs and high limb t4, all in scalar registers.
func mulAdd4(ai uint64, b p256Fe, w0, w1, w2, w3 uint64) (r0, r1, r2, r3, r4 uint64) {
	var hi, lo, c1, c2, carry uint64

	hi, lo = bits.Mul64(ai, b[0])
	r0, c1 = bits.Add64(lo, w0, 0)
	carry = hi + c1

	hi, lo = bits.Mul64(ai, b[1])
	lo, c1 = bits.Add64(lo, w1, 0)
	r1, c2 = bits.Add64(lo, carry, 0)
	carry = hi + c1 + c2

	hi, lo = bits.Mul64(ai, b[2])
	lo, c1 = bits.Add64(lo, w2, 0)
	r2, c2 = bits.Add64(lo, carry, 0)
	carry = hi + c1 + c2

	hi, lo = bits.Mul64(ai, b[3])
	lo, c1 = bits.Add64(lo, w3, 0)
	r3, c2 = bits.Add64(lo, carry, 0)
	r4 = hi + c1 + c2
	return r0, r1, r2, r3, r4
}

// p256MontMul computes a * b * R^-1 mod p for a, b in [0, p), fully unrolled
// in registers.
func p256MontMul(a, b p256Fe) p256Fe {
	t0, t1, t2, t3, t4 := mulAdd4(a[0], b, 0, 0, 0, 0)
	t1, t2, t3, t4, t5 := mulAdd4(a[1], b, t1, t2, t3, t4)
	t2, t3, t4, t5, t6 := mulAdd4(a[2], b, t2, t3, t4, t5)
	t3, t4, t5, t6, t7 := mulAdd4(a[3], b, t3, t4, t5, t6)
	return p256MontReduce(t0, t1, t2, t3, t4, t5, t6, t7)
}

// p256MontSqr computes a^2 * R^-1 mod p.
func p256MontSqr(a p256Fe) p256Fe {
	return p256MontSqrN(a, 1)
}

// p256MontSqrN computes a^(2^n) * R^-(2^n - 1) mod p entirely in CPU registers
// without per-iteration function calls or stack spills.
func p256MontSqrN(a p256Fe, n int) p256Fe {
	a0, a1, a2, a3 := a[0], a[1], a[2], a[3]
	for range n {
		h01, l01 := bits.Mul64(a0, a1)
		h02, l02 := bits.Mul64(a0, a2)
		h03, l03 := bits.Mul64(a0, a3)
		h12, l12 := bits.Mul64(a1, a2)
		h13, l13 := bits.Mul64(a1, a3)
		h23, l23 := bits.Mul64(a2, a3)

		u1 := l01
		var c uint64
		u2, c := bits.Add64(h01, l02, 0)
		u3, c := bits.Add64(h02, l03, c)
		u4, c := bits.Add64(h03, h12, c)
		u5, c := bits.Add64(h13, l23, c)
		u6, c7a := bits.Add64(h23, 0, c)

		u3, c = bits.Add64(u3, l12, 0)
		u4, c = bits.Add64(u4, l13, c)
		u5, c = bits.Add64(u5, 0, c)
		u6, c7b := bits.Add64(u6, 0, c)
		u7 := c7a + c7b

		u7 = (u7 << 1) | (u6 >> 63)
		u6 = (u6 << 1) | (u5 >> 63)
		u5 = (u5 << 1) | (u4 >> 63)
		u4 = (u4 << 1) | (u3 >> 63)
		u3 = (u3 << 1) | (u2 >> 63)
		u2 = (u2 << 1) | (u1 >> 63)
		u1 <<= 1

		d1, t0 := bits.Mul64(a0, a0)
		d3, d2 := bits.Mul64(a1, a1)
		d5, d4 := bits.Mul64(a2, a2)
		d7, d6 := bits.Mul64(a3, a3)

		t1, c := bits.Add64(d1, u1, 0)
		t2, c := bits.Add64(d2, u2, c)
		t3, c := bits.Add64(d3, u3, c)
		t4, c := bits.Add64(d4, u4, c)
		t5, c := bits.Add64(d5, u5, c)
		t6, c := bits.Add64(d6, u6, c)
		t7, _ := bits.Add64(d7, u7, c)

		// Step 0: eliminate t0.
		var b, cAdd, t8 uint64
		ql := t0 << 32
		qh := t0 >> 32
		t1, c = bits.Add64(t1, ql, 0)
		t2, c = bits.Add64(t2, qh, c)
		t3, c = bits.Add64(t3, t0, c)
		t4, cAdd = bits.Add64(t4, t0, c)
		t3, b = bits.Sub64(t3, ql, 0)
		t4, b = bits.Sub64(t4, qh, b)
		t5, c = bits.Add64(t5, cAdd-b, 0)
		t6, c = bits.Add64(t6, 0, c)
		t7, t8 = bits.Add64(t7, 0, c)

		// Step 1: eliminate t1.
		ql = t1 << 32
		qh = t1 >> 32
		t2, c = bits.Add64(t2, ql, 0)
		t3, c = bits.Add64(t3, qh, c)
		t4, c = bits.Add64(t4, t1, c)
		t5, cAdd = bits.Add64(t5, t1, c)
		t4, b = bits.Sub64(t4, ql, 0)
		t5, b = bits.Sub64(t5, qh, b)
		t6, c = bits.Add64(t6, cAdd-b, 0)
		t7, c = bits.Add64(t7, 0, c)
		t8 += c

		// Step 2: eliminate t2.
		ql = t2 << 32
		qh = t2 >> 32
		t3, c = bits.Add64(t3, ql, 0)
		t4, c = bits.Add64(t4, qh, c)
		t5, c = bits.Add64(t5, t2, c)
		t6, cAdd = bits.Add64(t6, t2, c)
		t5, b = bits.Sub64(t5, ql, 0)
		t6, b = bits.Sub64(t6, qh, b)
		t7, c = bits.Add64(t7, cAdd-b, 0)
		t8 += c

		// Step 3: eliminate t3.
		ql = t3 << 32
		qh = t3 >> 32
		t4, c = bits.Add64(t4, ql, 0)
		t5, c = bits.Add64(t5, qh, c)
		t6, c = bits.Add64(t6, t3, c)
		t7, cAdd = bits.Add64(t7, t3, c)
		t6, b = bits.Sub64(t6, ql, 0)
		t7, b = bits.Sub64(t7, qh, b)
		t8 += cAdd - b

		d0, borrow := bits.Sub64(t4, p256P0, 0)
		d1s, borrow := bits.Sub64(t5, p256P1, borrow)
		d2s, borrow := bits.Sub64(t6, p256P2, borrow)
		d3s, borrow := bits.Sub64(t7, p256P3, borrow)
		if t8 != 0 || borrow == 0 {
			a0, a1, a2, a3 = d0, d1s, d2s, d3s
		} else {
			a0, a1, a2, a3 = t4, t5, t6, t7
		}
	}
	return p256Fe{a0, a1, a2, a3}
}

// p256SqrtMont computes z^((p+1)/4) mod p in the Montgomery domain,
// where (p+1)/4 = 2^254 - 2^222 + 2^190 + 2^94.
func p256SqrtMont(z p256Fe) p256Fe {
	t2 := p256MontMul(p256MontSqr(z), z)           // z^(2^2 - 1)
	t4 := p256MontMul(p256MontSqrN(t2, 2), t2)     // z^(2^4 - 1)
	t8 := p256MontMul(p256MontSqrN(t4, 4), t4)     // z^(2^8 - 1)
	t16 := p256MontMul(p256MontSqrN(t8, 8), t8)    // z^(2^16 - 1)
	t32 := p256MontMul(p256MontSqrN(t16, 16), t16) // z^(2^32 - 1)
	acc := p256MontMul(p256MontSqrN(t32, 32), z)   // z^(2^64 - 2^32 + 1)
	acc = p256MontMul(p256MontSqrN(acc, 96), z)    // z^(2^160 - 2^128 + 2^96 + 1)
	return p256MontSqrN(acc, 94)                   // z^(2^254 - 2^222 + 2^190 + 2^94)
}

// decompressP256 decompresses a 33-byte SEC1 compressed P-256 public key
// into a 65-byte uncompressed SEC1 point (0x04 || X || Y) with zero heap
// allocations. It validates 0 <= X < p and Y^2 == X^3 - 3X + b (mod p).
func decompressP256(dst *[65]byte, compressed []byte) bool {
	if len(compressed) != 33 || (compressed[0] != 0x02 && compressed[0] != 0x03) {
		return false
	}
	x := p256LoadBE(compressed[1:33])
	if !p256LessThan(x, p256P) {
		return false
	}

	xM := p256MontMul(x, p256R2)
	x2 := p256MontSqr(xM)
	x3 := p256MontMul(x2, xM)
	threeX := p256AddModP(p256AddModP(xM, xM), xM)
	rhs := p256AddModP(p256SubModP(x3, threeX), p256BMont)

	yM := p256SqrtMont(rhs)
	if p256MontSqr(yM) != rhs {
		return false
	}

	y := p256MontMul(yM, p256Fe{1, 0, 0, 0})
	wantOdd := uint64(compressed[0] & 1)
	if (y[0] & 1) != wantOdd {
		if p256IsZero(y) {
			return false
		}
		y, _ = p256RawSub(p256P, y)
	}

	dst[0] = 0x04
	copy(dst[1:33], compressed[1:33])
	p256StoreBE(dst[33:65], y)
	return true
}

// p256NormalizeLowS normalizes a 32-byte big-endian P-256 scalar s in place
// so that s <= n/2.
func p256NormalizeLowS(sBytes []byte) {
	s := p256LoadBE(sBytes)
	if p256LessThan(p256HalfOrderLimbs, s) {
		low, _ := p256RawSub(p256OrderLimbs, s)
		p256StoreBE(sBytes, low)
	}
}

// p256DERToCompact converts an ASN.1 DER ECDSA signature produced by
// stdlib ecdsa.SignASN1 into a low-S normalized 64-byte compact [R || S] signature.
func p256DERToCompact(der []byte) ([]byte, error) {
	if len(der) < 8 || der[0] != 0x30 || int(der[1])+2 != len(der) {
		return nil, errP256MalformedDER
	}
	pos := 2
	rSlice, nextPos, ok := readDERPositiveInt32(der, pos)
	if !ok {
		return nil, errP256MalformedDER
	}
	sSlice, endPos, ok := readDERPositiveInt32(der, nextPos)
	if !ok || endPos != len(der) {
		return nil, errP256MalformedDER
	}

	sig := make([]byte, 64)
	copy(sig[32-len(rSlice):32], rSlice)
	copy(sig[64-len(sSlice):64], sSlice)
	p256NormalizeLowS(sig[32:64])
	return sig, nil
}

func readDERPositiveInt32(der []byte, pos int) ([]byte, int, bool) {
	if pos+2 > len(der) || der[pos] != 0x02 {
		return nil, 0, false
	}
	intLen := int(der[pos+1])
	pos += 2
	if intLen < 1 || intLen > 33 || pos+intLen > len(der) {
		return nil, 0, false
	}
	val := der[pos : pos+intLen]
	if val[0]&0x80 != 0 {
		return nil, 0, false
	}
	if len(val) > 1 && val[0] == 0x00 {
		if val[1]&0x80 == 0 {
			return nil, 0, false
		}
		val = val[1:]
	}
	if len(val) > 32 {
		return nil, 0, false
	}
	return val, pos + intLen, true
}

// p256CompactToDER validates a 64-byte compact [R || S] P-256 signature
// (enforcing low-S when strictLowS is true) and encodes it as canonical
// ASN.1 DER into dst with zero heap allocations.
func p256CompactToDER(dst *[72]byte, sig []byte, strictLowS bool) ([]byte, error) {
	if len(sig) != 64 {
		return nil, errSigLen64
	}
	s := p256LoadBE(sig[32:64])
	if strictLowS && p256LessThan(p256HalfOrderLimbs, s) {
		return nil, errP256HighS
	}
	r := p256LoadBE(sig[0:32])
	if p256IsZero(r) || !p256LessThan(r, p256OrderLimbs) || p256IsZero(s) || !p256LessThan(s, p256OrderLimbs) {
		return nil, errP256Verify
	}

	rTrim := trimLeadingZeros32(sig[0:32])
	sTrim := trimLeadingZeros32(sig[32:64])
	rPad := int(rTrim[0] >> 7)
	sPad := int(sTrim[0] >> 7)
	rLen := len(rTrim) + rPad
	sLen := len(sTrim) + sPad
	seqLen := 2 + rLen + 2 + sLen

	dst[0] = 0x30
	dst[1] = byte(seqLen)
	pos := 2
	dst[pos] = 0x02
	dst[pos+1] = byte(rLen)
	pos += 2
	if rPad != 0 {
		dst[pos] = 0x00
		pos++
	}
	pos += copy(dst[pos:], rTrim)

	dst[pos] = 0x02
	dst[pos+1] = byte(sLen)
	pos += 2
	if sPad != 0 {
		dst[pos] = 0x00
		pos++
	}
	pos += copy(dst[pos:], sTrim)
	return dst[:pos], nil
}

func trimLeadingZeros32(b []byte) []byte {
	i := 0
	for i < 31 && b[i] == 0 {
		i++
	}
	return b[i:]
}
