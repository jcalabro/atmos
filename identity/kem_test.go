package identity

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/crypto"
	"github.com/mr-tron/base58"
	"github.com/stretchr/testify/require"
)

func TestIdentity_KEMKey(t *testing.T) {
	t.Parallel()

	p256Priv, err := crypto.GenerateP256()
	require.NoError(t, err)
	p256Pub, ok := p256Priv.PublicKey().(*crypto.P256PublicKey)
	require.True(t, ok)

	k256Priv, err := crypto.GenerateK256()
	require.NoError(t, err)
	k256Pub := k256Priv.PublicKey()

	const did = "did:plc:alice1234567890abcdef"

	t.Run("multikey P-256", func(t *testing.T) {
		t.Parallel()
		doc := &DIDDocument{
			ID: did,
			VerificationMethod: []VerificationMethod{
				{
					ID:                 did + "#atproto_kem",
					Type:               "Multikey",
					Controller:         did,
					PublicKeyMultibase: p256Pub.Multibase(),
				},
			},
		}
		id, err := IdentityFromDocument(doc)
		require.NoError(t, err)
		got, err := id.KEMKey()
		require.NoError(t, err)
		require.True(t, p256Pub.Equal(got))
	})

	t.Run("legacy EcdsaSecp256r1VerificationKey2019 compressed 33B", func(t *testing.T) {
		t.Parallel()
		legacyMB := "z" + base58.Encode(p256Pub.Bytes())
		doc := &DIDDocument{
			ID: did,
			VerificationMethod: []VerificationMethod{
				{
					ID:                 "#atproto_kem",
					Type:               "EcdsaSecp256r1VerificationKey2019",
					Controller:         did,
					PublicKeyMultibase: legacyMB,
				},
			},
		}
		id, err := IdentityFromDocument(doc)
		require.NoError(t, err)
		got, err := id.KEMKey()
		require.NoError(t, err)
		require.True(t, p256Pub.Equal(got))
	})

	t.Run("legacy EcdsaSecp256r1VerificationKey2019 uncompressed 65B", func(t *testing.T) {
		t.Parallel()
		legacyMB := "z" + base58.Encode(p256Pub.UncompressedBytes())
		doc := &DIDDocument{
			ID: did,
			VerificationMethod: []VerificationMethod{
				{
					ID:                 did + "#atproto_kem",
					Type:               "EcdsaSecp256r1VerificationKey2019",
					Controller:         "",
					PublicKeyMultibase: legacyMB,
				},
			},
		}
		id, err := IdentityFromDocument(doc)
		require.NoError(t, err)
		got, err := id.KEMKey()
		require.NoError(t, err)
		require.True(t, p256Pub.Equal(got))
	})

	t.Run("rejects K-256 key", func(t *testing.T) {
		t.Parallel()
		doc := &DIDDocument{
			ID: did,
			VerificationMethod: []VerificationMethod{
				{
					ID:                 did + "#atproto_kem",
					Type:               "Multikey",
					Controller:         did,
					PublicKeyMultibase: k256Pub.Multibase(),
				},
			},
		}
		id, err := IdentityFromDocument(doc)
		require.NoError(t, err)
		_, err = id.KEMKey()
		require.ErrorIs(t, err, ErrInvalidKEMKey)
	})

	t.Run("missing key returns ErrKEMKeyNotFound", func(t *testing.T) {
		t.Parallel()
		id, err := IdentityFromDocument(&DIDDocument{ID: did})
		require.NoError(t, err)
		_, err = id.KEMKey()
		require.ErrorIs(t, err, ErrKEMKeyNotFound)
	})

	t.Run("rejects unsupported key type and garbage multibase", func(t *testing.T) {
		t.Parallel()
		doc := &DIDDocument{
			ID: did,
			VerificationMethod: []VerificationMethod{
				{ID: did + "#atproto_kem", Type: "JsonWebKey2020", Controller: did, PublicKeyMultibase: p256Pub.Multibase()},
			},
		}
		id, err := IdentityFromDocument(doc)
		require.NoError(t, err)
		_, err = id.KEMKey()
		require.ErrorIs(t, err, ErrInvalidKEMKey)

		badDoc := &DIDDocument{
			ID: did,
			VerificationMethod: []VerificationMethod{
				{ID: did + "#atproto_kem", Type: "Multikey", Controller: did, PublicKeyMultibase: "z!!!invalid!!!"},
			},
		}
		id2, err := IdentityFromDocument(badDoc)
		require.NoError(t, err)
		_, err = id2.KEMKey()
		require.ErrorIs(t, err, ErrInvalidKEMKey)
	})

	t.Run("ignores foreign controller and foreign DID prefix, keeps first match", func(t *testing.T) {
		t.Parallel()
		otherPriv, err := crypto.GenerateP256()
		require.NoError(t, err)
		otherPub := otherPriv.PublicKey()

		doc := &DIDDocument{
			ID: did,
			VerificationMethod: []VerificationMethod{
				{
					ID:                 did + "#atproto_kem",
					Type:               "Multikey",
					Controller:         "did:plc:evil",
					PublicKeyMultibase: otherPub.Multibase(),
				},
				{
					ID:                 "did:plc:other#atproto_kem",
					Type:               "Multikey",
					Controller:         did,
					PublicKeyMultibase: otherPub.Multibase(),
				},
				{
					ID:                 did + "#atproto_kem",
					Type:               "Multikey",
					Controller:         did,
					PublicKeyMultibase: p256Pub.Multibase(),
				},
				{
					ID:                 "#atproto_kem",
					Type:               "Multikey",
					Controller:         did,
					PublicKeyMultibase: otherPub.Multibase(),
				},
			},
			Service: []Service{
				{ID: "did:plc:other#atproto_pds", Type: "AtprotoPersonalDataServer", ServiceEndpoint: "https://evil.example"},
				{ID: "#atproto_pds", Type: "AtprotoPersonalDataServer", ServiceEndpoint: "https://pds.example"},
				{ID: did + "#atproto_pds", Type: "AtprotoPersonalDataServer", ServiceEndpoint: "https://second.example"},
				{ID: did + "#managing_app", Type: "ManagedSpaceApp", ServiceEndpoint: "https://app.example"},
			},
		}
		id, err := IdentityFromDocument(doc)
		require.NoError(t, err)

		got, err := id.KEMKey()
		require.NoError(t, err)
		require.True(t, p256Pub.Equal(got))

		require.Equal(t, "https://pds.example", id.PDSEndpoint())
		ep, ok := id.ServiceEndpoint("#managing_app")
		require.True(t, ok)
		require.Equal(t, "https://app.example", ep)
		ep, ok = id.ServiceEndpoint("managing_app")
		require.True(t, ok)
		require.Equal(t, "https://app.example", ep)
		_, ok = id.ServiceEndpoint("missing")
		require.False(t, ok)
	})
}

type kemCountingResolver struct {
	doc          *DIDDocument
	didCalls     atomic.Int32
	handleCalls  atomic.Int32
	handleResult atmos.DID
}

func (r *kemCountingResolver) ResolveDID(_ context.Context, _ atmos.DID) (*DIDDocument, error) {
	r.didCalls.Add(1)
	return r.doc, nil
}

func (r *kemCountingResolver) ResolveHandle(_ context.Context, _ atmos.Handle) (atmos.DID, error) {
	r.handleCalls.Add(1)
	return r.handleResult, nil
}

func TestDirectory_LookupDIDDoc(t *testing.T) {
	t.Parallel()
	const did = atmos.DID("did:plc:alice1234567890abcdef")
	res := &kemCountingResolver{
		doc: &DIDDocument{
			ID:          string(did),
			AlsoKnownAs: []string{"at://alice.example.com"},
			Service:     []Service{{ID: "#atproto_pds", Type: "AtprotoPersonalDataServer", ServiceEndpoint: "https://pds.example"}},
		},
		handleResult: did,
	}
	dir := &Directory{
		Resolver: res,
		Cache:    NewLRUCache(16, time.Hour),
	}

	// LookupDIDDoc skips handle verification and caches under diddoc key.
	id1, err := dir.LookupDIDDoc(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, atmos.HandleInvalid, id1.Handle)
	require.Equal(t, "https://pds.example", id1.PDSEndpoint())
	require.Equal(t, int32(1), res.didCalls.Load())
	require.Equal(t, int32(0), res.handleCalls.Load())

	// Second LookupDIDDoc hits cache.
	_, err = dir.LookupDIDDoc(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, int32(1), res.didCalls.Load())

	// Full LookupDID still performs handle verification (not poisoned by LookupDIDDoc).
	idFull, err := dir.LookupDID(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, atmos.Handle("alice.example.com"), idFull.Handle)
	require.Equal(t, int32(1), res.handleCalls.Load())

	// Subsequent LookupDIDDoc hitting the full did: cache still returns HandleInvalid.
	idDocHit, err := dir.LookupDIDDoc(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, atmos.HandleInvalid, idDocHit.Handle)
	require.Equal(t, int32(2), res.didCalls.Load())

	// Purge clears both caches.
	dir.Purge(t.Context(), did)
	_, err = dir.LookupDIDDoc(t.Context(), did)
	require.NoError(t, err)
	require.Equal(t, int32(3), res.didCalls.Load())
}
