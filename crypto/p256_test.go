package crypto

import (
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
