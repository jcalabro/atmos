package plc

import (
	"testing"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/identity"
	"github.com/stretchr/testify/require"
)

func TestCreateDID_WithKEMKeyAndUpdate(t *testing.T) {
	t.Parallel()

	rotKey, err := crypto.GenerateK256()
	require.NoError(t, err)
	signKey, err := crypto.GenerateK256()
	require.NoError(t, err)
	kemPriv1, err := crypto.GenerateP256()
	require.NoError(t, err)
	kemPub1, ok := kemPriv1.PublicKey().(*crypto.P256PublicKey)
	require.True(t, ok)

	op, did, err := CreateDID(CreateParams{
		SigningKey:   signKey,
		KEMKey:       kemPub1,
		RotationKeys: []crypto.PrivateKey{rotKey},
		Handle:       atmos.Handle("alice.example.com"),
		PDS:          "https://pds.example.com",
	})
	require.NoError(t, err)
	require.Equal(t, kemPub1.DIDKey(), op.VerificationMethods["atproto_kem"])
	require.Equal(t, signKey.PublicKey().DIDKey(), op.VerificationMethods["atproto"])

	doc := op.Doc(did)
	id, err := identity.IdentityFromDocument(doc)
	require.NoError(t, err)
	gotKEM, err := id.KEMKey()
	require.NoError(t, err)
	require.True(t, kemPub1.Equal(gotKEM))

	// Rotate KEM key without clobbering sibling verification methods.
	prevCID, err := op.CID()
	require.NoError(t, err)
	kemPriv2, err := crypto.GenerateP256()
	require.NoError(t, err)
	kemPub2, ok := kemPriv2.PublicKey().(*crypto.P256PublicKey)
	require.True(t, ok)

	upd, err := UpdateKEMKey(op, prevCID, kemPub2)
	require.NoError(t, err)
	require.NoError(t, upd.Sign(rotKey))
	require.NoError(t, upd.Verify(rotKey.PublicKey()))
	require.Equal(t, kemPub2.DIDKey(), upd.VerificationMethods["atproto_kem"])
	require.Equal(t, signKey.PublicKey().DIDKey(), upd.VerificationMethods["atproto"])
	// Original op map must not be mutated.
	require.Equal(t, kemPub1.DIDKey(), op.VerificationMethods["atproto_kem"])

	_, err = UpdateKEMKey(nil, prevCID, kemPub2)
	require.Error(t, err)
	_, err = UpdateKEMKey(op, prevCID, nil)
	require.Error(t, err)

	// Reusing signing key as KEM key is rejected.
	_, _, err = CreateDID(CreateParams{
		SigningKey:   kemPriv1,
		KEMKey:       kemPub1,
		RotationKeys: []crypto.PrivateKey{rotKey},
		Handle:       atmos.Handle("alice.example.com"),
		PDS:          "https://pds.example.com",
	})
	require.Error(t, err)
}
