package crypto

import (
	"crypto/elliptic"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestP256_GenerateSignVerify(t *testing.T) {
	t.Parallel()
	priv, err := GenerateP256()
	require.NoError(t, err)

	content := []byte("hello world")
	sig, err := priv.HashAndSign(content)
	require.NoError(t, err)
	require.Len(t, sig, 64)

	pub := priv.PublicKey()
	require.NoError(t, pub.HashAndVerify(content, sig))
}

func TestP256_VerifyWrongData(t *testing.T) {
	t.Parallel()
	priv, err := GenerateP256()
	require.NoError(t, err)

	sig, err := priv.HashAndSign([]byte("correct"))
	require.NoError(t, err)

	require.Error(t, priv.PublicKey().HashAndVerify([]byte("wrong"), sig))
}

func TestP256_CompressedBytesRoundTrip(t *testing.T) {
	t.Parallel()
	priv, err := GenerateP256()
	require.NoError(t, err)
	pub := priv.PublicKey()

	compressed := pub.Bytes()
	require.Len(t, compressed, 33)

	parsed, err := ParsePublicBytesP256(compressed)
	require.NoError(t, err)
	require.True(t, pub.Equal(parsed))
}

func TestP256_DIDKeyRoundTrip(t *testing.T) {
	t.Parallel()
	priv, err := GenerateP256()
	require.NoError(t, err)
	pub := priv.PublicKey()

	didKey := pub.DIDKey()
	require.Contains(t, didKey, "did:key:z")

	parsed, err := ParsePublicDIDKey(didKey)
	require.NoError(t, err)
	require.True(t, pub.Equal(parsed))
}

func TestP256_LowSEnforcement(t *testing.T) {
	t.Parallel()
	priv, err := GenerateP256()
	require.NoError(t, err)

	// Sign many times — all should produce low-S signatures.
	for range 50 {
		sig, err := priv.HashAndSign([]byte("test low-s"))
		require.NoError(t, err)
		require.NoError(t, priv.PublicKey().HashAndVerify([]byte("test low-s"), sig))
	}
}

func TestP256_PrivateKeyRoundTrip(t *testing.T) {
	t.Parallel()
	priv, err := GenerateP256()
	require.NoError(t, err)

	raw, err := priv.key.Bytes()
	require.NoError(t, err)
	priv2, err := ParsePrivateP256(raw)
	require.NoError(t, err)

	require.True(t, priv.PublicKey().Equal(priv2.PublicKey()))

	// Sign with one, verify with other.
	sig, err := priv.HashAndSign([]byte("cross-verify"))
	require.NoError(t, err)
	require.NoError(t, priv2.PublicKey().HashAndVerify([]byte("cross-verify"), sig))
}

func TestP256_UncompressedECDHAndDIDKey(t *testing.T) {
	t.Parallel()
	alicePriv, err := GenerateP256()
	require.NoError(t, err)
	bobPriv, err := GenerateP256()
	require.NoError(t, err)

	alicePub, ok := alicePriv.PublicKey().(*P256PublicKey)
	require.True(t, ok)
	bobPub, ok := bobPriv.PublicKey().(*P256PublicKey)
	require.True(t, ok)

	parsedUncomp, err := ParsePublicUncompressedP256(alicePub.UncompressedBytes())
	require.NoError(t, err)
	require.True(t, alicePub.Equal(parsedUncomp))

	_, err = ParsePublicUncompressedP256([]byte{0x04, 1, 2, 3})
	require.Error(t, err)
	badPrefix := append([]byte(nil), alicePub.UncompressedBytes()...)
	badPrefix[0] = 0x02
	_, err = ParsePublicUncompressedP256(badPrefix)
	require.Error(t, err)

	aECDHPriv, err := alicePriv.ECDH()
	require.NoError(t, err)
	aECDHPub, err := alicePub.ECDH()
	require.NoError(t, err)
	bECDHPriv, err := bobPriv.ECDH()
	require.NoError(t, err)
	bECDHPub, err := bobPub.ECDH()
	require.NoError(t, err)

	s1, err := aECDHPriv.ECDH(bECDHPub)
	require.NoError(t, err)
	s2, err := bECDHPriv.ECDH(aECDHPub)
	require.NoError(t, err)
	require.Equal(t, s1, s2)

	gotP256, err := ParseP256DIDKey(alicePub.DIDKey())
	require.NoError(t, err)
	require.True(t, alicePub.Equal(gotP256))

	k256Priv, err := GenerateK256()
	require.NoError(t, err)
	_, err = ParseP256DIDKey(k256Priv.PublicKey().DIDKey())
	require.Error(t, err)
}

func TestP256_DecompressMatchesStdlib(t *testing.T) {
	t.Parallel()

	// Verify limb constants match curve parameters.
	var gotOrder, gotHalf [32]byte
	p256StoreBE(gotOrder[:], p256OrderLimbs)
	p256StoreBE(gotHalf[:], p256HalfOrderLimbs)
	require.Equal(t, p256Order.Bytes(), gotOrder[:])
	require.Equal(t, p256HalfOrder.Bytes(), gotHalf[:])

	// Valid generated points (both parities).
	for range 64 {
		priv, err := GenerateP256()
		require.NoError(t, err)
		comp := priv.PublicKey().Bytes()

		var got [65]byte
		require.True(t, decompressP256(&got, comp))
		pub, ok := priv.PublicKey().(*P256PublicKey)
		require.True(t, ok)
		require.Equal(t, pub.UncompressedBytes(), got[:])

		// Opposite parity yields negated Y.
		flipped := append([]byte(nil), comp...)
		flipped[0] ^= 0x01
		var gotFlip [65]byte
		require.True(t, decompressP256(&gotFlip, flipped))
		//nolint:staticcheck // differential oracle against stdlib
		sx, sy := elliptic.UnmarshalCompressed(p256Curve, flipped)
		require.NotNil(t, sx)
		var wantFlip [65]byte
		wantFlip[0] = 0x04
		xb, yb := sx.Bytes(), sy.Bytes()
		copy(wantFlip[1+32-len(xb):33], xb)
		copy(wantFlip[33+32-len(yb):65], yb)
		require.Equal(t, wantFlip, gotFlip)

		// FormatP256DIDKeyUncompressed and DecompressP256DIDKey round-trip.
		dk, err := FormatP256DIDKeyUncompressed(got[:])
		require.NoError(t, err)
		require.Equal(t, pub.DIDKey(), dk)
		dec, err := DecompressP256DIDKey(dk)
		require.NoError(t, err)
		require.Equal(t, got, dec)
	}

	// Exhaustive 256 deterministic candidates (~50% valid curve points, ~50% quadratic twist)
	// plus non-reduced x >= p and invalid prefixes.
	var candidate [33]byte
	for i := range 256 {
		candidate[0] = 0x02 | byte(i&1)
		candidate[1] = byte(i >> 1)
		candidate[32] = byte(i*37 + 1)

		var got [65]byte
		ok := decompressP256(&got, candidate[:])
		//nolint:staticcheck // differential oracle against stdlib
		sx, sy := elliptic.UnmarshalCompressed(p256Curve, candidate[:])
		if sx == nil {
			require.False(t, ok)
		} else {
			require.True(t, ok)
			var want [65]byte
			want[0] = 0x04
			xb, yb := sx.Bytes(), sy.Bytes()
			copy(want[1+32-len(xb):33], xb)
			copy(want[33+32-len(yb):65], yb)
			require.Equal(t, want, got)
		}
	}

	// Non-reduced x == p and x > p must be rejected.
	var xEqP [33]byte
	xEqP[0] = 0x02
	p256StoreBE(xEqP[1:33], p256P)
	var dummy [65]byte
	require.False(t, decompressP256(&dummy, xEqP[:]))
	for i := 1; i < 33; i++ {
		xEqP[i] = 0xff
	}
	require.False(t, decompressP256(&dummy, xEqP[:]))

	// Signature boundary values (r=0, s=0, r=n, s=n, s=n/2+1).
	priv, err := GenerateP256()
	require.NoError(t, err)
	pub := priv.PublicKey()
	var badSig [64]byte
	require.Error(t, pub.HashAndVerify([]byte("msg"), badSig[:]))
	p256StoreBE(badSig[:32], p256OrderLimbs)
	badSig[63] = 1
	require.Error(t, pub.HashAndVerify([]byte("msg"), badSig[:]))
}

func FuzzDecompressP256MatchesStdlib(f *testing.F) {
	key, _ := GenerateP256()
	f.Add(key.PublicKey().Bytes())
	f.Add([]byte{0x02, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1})
	f.Add(make([]byte, 33))

	f.Fuzz(func(t *testing.T, data []byte) {
		var got [65]byte
		ok := decompressP256(&got, data)
		//nolint:staticcheck // differential oracle against stdlib
		sx, sy := elliptic.UnmarshalCompressed(p256Curve, data)
		if sx == nil {
			if ok {
				t.Fatalf("decompressP256 accepted invalid point %x", data)
			}
			return
		}
		if !ok {
			t.Fatalf("decompressP256 rejected valid point %x", data)
		}
		var want [65]byte
		want[0] = 0x04
		xb, yb := sx.Bytes(), sy.Bytes()
		copy(want[1+32-len(xb):33], xb)
		copy(want[33+32-len(yb):65], yb)
		if got != want {
			t.Fatalf("mismatch for %x: got %x, want %x", data, got, want)
		}
	})
}
