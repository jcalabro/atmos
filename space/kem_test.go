package space

import (
	"encoding/hex"
	"testing"

	"github.com/jcalabro/atmos/crypto"
	"github.com/stretchr/testify/require"
)

func TestKEM_GoldenVectorAndRoundTrip(t *testing.T) {
	t.Parallel()

	t.Run("CFRG / @atproto/space golden vector", func(t *testing.T) {
		t.Parallel()
		enc, err := hex.DecodeString("04d804370b7e24b94749eb1dc8df6d4d4a5d75f9effad01739ebcad5c54a40d57aaa8b4190fc124dbde2e4f1e1d1b012a3bc4038157dc29b55533a932306d8d38d")
		require.NoError(t, err)
		skRm, err := hex.DecodeString("62c3868357a464f8461d03aa0182c7cebcde841036aea7230ddc7339f1088346")
		require.NoError(t, err)
		wantSecret, err := hex.DecodeString("2060e0558d1b34c10086bc137f849bb79ba59fcdc30544418e35c9cd301f0d0d")
		require.NoError(t, err)

		recipPriv, err := crypto.ParsePrivateP256(skRm)
		require.NoError(t, err)
		ephPub, err := crypto.ParsePublicUncompressedP256(enc)
		require.NoError(t, err)

		got, err := DecapsulateMACKey(recipPriv, ephPub.DIDKey())
		require.NoError(t, err)
		require.Equal(t, wantSecret, got[:])
	})

	t.Run("live roundtrip and fresh key share", func(t *testing.T) {
		t.Parallel()
		recipPriv, err := crypto.GenerateP256()
		require.NoError(t, err)
		recipPub, ok := recipPriv.PublicKey().(*crypto.P256PublicKey)
		require.True(t, ok)

		ks1, sec1, err := EncapsulateMACKey(recipPub)
		require.NoError(t, err)
		ks2, sec2, err := EncapsulateMACKey(recipPub)
		require.NoError(t, err)
		require.NotEqual(t, ks1, ks2)
		require.NotEqual(t, sec1, sec2)

		dec1, err := DecapsulateMACKey(recipPriv, ks1)
		require.NoError(t, err)
		require.Equal(t, sec1, dec1)

		otherPriv, err := crypto.GenerateP256()
		require.NoError(t, err)
		decOther, err := DecapsulateMACKey(otherPriv, ks1)
		require.NoError(t, err)
		require.NotEqual(t, sec1, decOther)
	})

	t.Run("rejects invalid and K-256 keys", func(t *testing.T) {
		t.Parallel()
		recipPriv, err := crypto.GenerateP256()
		require.NoError(t, err)
		k256Priv, err := crypto.GenerateK256()
		require.NoError(t, err)

		_, _, err = EncapsulateMACKey(nil)
		require.ErrorIs(t, err, ErrInvalidKEMKey)

		_, err = DecapsulateMACKey(nil, k256Priv.PublicKey().DIDKey())
		require.ErrorIs(t, err, ErrInvalidKEMKey)

		_, err = DecapsulateMACKey(recipPriv, k256Priv.PublicKey().DIDKey())
		require.ErrorIs(t, err, ErrInvalidSpaceMAC)

		_, err = DecapsulateMACKey(recipPriv, "did:key:nope")
		require.ErrorIs(t, err, ErrInvalidSpaceMAC)
	})
}

func BenchmarkEncapsulateMACKey(b *testing.B) {
	priv, err := crypto.GenerateP256()
	if err != nil {
		b.Fatal(err)
	}
	pub, _ := priv.PublicKey().(*crypto.P256PublicKey)
	b.ReportAllocs()
	for b.Loop() {
		_, _, err := EncapsulateMACKey(pub)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecapsulateMACKey(b *testing.B) {
	priv, err := crypto.GenerateP256()
	if err != nil {
		b.Fatal(err)
	}
	pub, _ := priv.PublicKey().(*crypto.P256PublicKey)
	ks, _, err := EncapsulateMACKey(pub)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		_, err := DecapsulateMACKey(priv, ks)
		if err != nil {
			b.Fatal(err)
		}
	}
}
