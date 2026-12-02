package space

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/identity"
	"github.com/stretchr/testify/require"
)

type staticDIDResolver struct {
	mu   sync.Mutex
	docs map[atmos.DID]*identity.DIDDocument
}

func (r *staticDIDResolver) ResolveDID(_ context.Context, d atmos.DID) (*identity.DIDDocument, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	doc, ok := r.docs[d]
	if !ok {
		return nil, identity.ErrDIDNotFound
	}
	return doc, nil
}

func (r *staticDIDResolver) ResolveHandle(_ context.Context, _ atmos.Handle) (atmos.DID, error) {
	return "", identity.ErrHandleNotFound
}

func makeDIDDoc(did atmos.DID, signPub crypto.PublicKey, kemPub *crypto.P256PublicKey, pds string) *identity.DIDDocument {
	doc := &identity.DIDDocument{
		ID: string(did),
		VerificationMethod: []identity.VerificationMethod{
			{
				ID:                 string(did) + "#atproto",
				Type:               "Multikey",
				Controller:         string(did),
				PublicKeyMultibase: signPub.Multibase(),
			},
		},
	}
	if kemPub != nil {
		doc.VerificationMethod = append(doc.VerificationMethod, identity.VerificationMethod{
			ID:                 string(did) + "#atproto_kem",
			Type:               "Multikey",
			Controller:         string(did),
			PublicKeyMultibase: kemPub.Multibase(),
		})
	}
	if pds != "" {
		doc.Service = []identity.Service{
			{ID: "#atproto_pds", Type: "AtprotoPersonalDataServer", ServiceEndpoint: pds},
		}
	}
	return doc
}

type staticJWKSResolver struct {
	keys        map[string]crypto.PublicKey
	rotatedKeys map[string]crypto.PublicKey
}

func (r *staticJWKSResolver) ResolveClientKeys(_ context.Context, _ string, kid string, forceRefresh bool) ([]crypto.PublicKey, error) {
	src := r.keys
	if forceRefresh && r.rotatedKeys != nil {
		src = r.rotatedKeys
	}
	if kid != "" {
		if k, ok := src[kid]; ok {
			return []crypto.PublicKey{k}, nil
		}
		return nil, nil
	}
	out := make([]crypto.PublicKey, 0, len(src))
	for _, k := range src {
		out = append(out, k)
	}
	return out, nil
}

func TestSpaceJWTs_DelegationCredentialAttestation(t *testing.T) {
	t.Parallel()

	const (
		aliceDID = atmos.DID("did:plc:alice1234567890abcdef")
		bobDID   = atmos.DID("did:plc:bob1234567890abcdefgh")
		spaceRef = atmos.SpaceRef("at:space/did:plc:alice1234567890abcdef/org.example.forum/default")
		clientID = "https://app.example.com/client-metadata.json"
	)

	aliceK256, err := crypto.GenerateK256()
	require.NoError(t, err)
	bobP256, err := crypto.GenerateP256()
	require.NoError(t, err)
	credKey, err := crypto.GenerateP256()
	require.NoError(t, err)

	resolver := &staticDIDResolver{
		docs: map[atmos.DID]*identity.DIDDocument{
			aliceDID: makeDIDDoc(aliceDID, aliceK256.PublicKey(), nil, "https://alice.pds"),
			bobDID:   makeDIDDoc(bobDID, bobP256.PublicKey(), nil, "https://bob.pds"),
		},
	}
	dir := &identity.Directory{Resolver: resolver, Cache: identity.NewLRUCache(32, time.Hour)}

	t.Run("delegation token roundtrip and replay rejection", func(t *testing.T) {
		t.Parallel()
		tok, err := CreateDelegationToken(bobDID, spaceRef, bobP256, 30*time.Second)
		require.NoError(t, err)

		replay := NewMemoryReplayStore(10)
		claims, err := VerifyDelegationToken(t.Context(), tok, VerifyDelegationOptions{
			Directory:     dir,
			ExpectedAud:   SpaceHostAudience(aliceDID),
			ExpectedSpace: spaceRef,
			ReplayStore:   replay,
		})
		require.NoError(t, err)
		require.Equal(t, bobDID, claims.Issuer)
		require.Equal(t, spaceRef, claims.Space)

		// Single-use replay must fail.
		_, err = VerifyDelegationToken(t.Context(), tok, VerifyDelegationOptions{
			Directory:     dir,
			ExpectedAud:   SpaceHostAudience(aliceDID),
			ExpectedSpace: spaceRef,
			ReplayStore:   replay,
		})
		require.ErrorIs(t, err, ErrTokenReplay)
	})

	t.Run("space credential roundtrip, no aud, high-S rejection", func(t *testing.T) {
		t.Parallel()
		tok, err := CreateSpaceCredential(spaceRef, credKey.PublicKey().DIDKey(), aliceK256, 10*time.Minute)
		require.NoError(t, err)

		claims, err := VerifySpaceCredential(t.Context(), tok, VerifyCredentialOptions{
			Directory:     dir,
			ExpectedSpace: spaceRef,
		})
		require.NoError(t, err)
		require.Equal(t, aliceDID, claims.Issuer)
		require.Equal(t, credKey.PublicKey().DIDKey(), claims.CredentialKey)

		// Unverified parser extracts same claims.
		unv, err := ParseSpaceCredentialUnverified(tok)
		require.NoError(t, err)
		require.Equal(t, claims.JTI, unv.JTI)

		// Mutate signature to high-S (N - S) and verify strict low-S rejects it.
		parts := strings.Split(tok, ".")
		sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
		require.NoError(t, err)
		// K-256 curve order N.
		k256N, _ := new(big.Int).SetString("FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141", 16)
		s := new(big.Int).SetBytes(sigBytes[32:])
		highS := new(big.Int).Sub(k256N, s)
		highSig := make([]byte, 64)
		copy(highSig[:32], sigBytes[:32])
		highS.FillBytes(highSig[32:])
		highSTok := parts[0] + "." + parts[1] + "." + base64.RawURLEncoding.EncodeToString(highSig)
		_, err = VerifySpaceCredential(t.Context(), highSTok, VerifyCredentialOptions{Directory: dir})
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("space credential rejects present aud and K-256 cnf.kid", func(t *testing.T) {
		t.Parallel()
		// K-256 cnf.kid rejected on create.
		_, err := CreateSpaceCredential(spaceRef, aliceK256.PublicKey().DIDKey(), aliceK256, 10*time.Minute)
		require.ErrorIs(t, err, ErrInvalidToken)

		// Present aud rejected on verify.
		now := time.Now().Unix()
		tokWithAud, err := signSpaceJWT(jwtHeader{Typ: SpaceCredentialTyp, Kid: "#atproto"}, jwtClaims{
			Iss: string(aliceDID),
			Sub: string(spaceRef),
			Aud: SpaceHostAudience(aliceDID),
			Cnf: &jwtCnf{Kid: credKey.PublicKey().DIDKey()},
			Iat: now,
			Exp: now + 600,
			Jti: "jti-1",
		}, aliceK256)
		require.NoError(t, err)
		_, err = VerifySpaceCredential(t.Context(), tokWithAud, VerifyCredentialOptions{Directory: dir})
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("rejects array aud on delegation token", func(t *testing.T) {
		t.Parallel()
		now := time.Now().Unix()
		hdrB, _ := json.Marshal(jwtHeader{Alg: "ES256", Typ: DelegationTokenTyp, Kid: "#atproto"})
		payB, _ := json.Marshal(map[string]any{
			"iss": string(bobDID),
			"sub": string(spaceRef),
			"aud": []string{SpaceHostAudience(aliceDID)},
			"iat": now,
			"exp": now + 30,
			"jti": "jti-arr",
		})
		si := base64.RawURLEncoding.EncodeToString(hdrB) + "." + base64.RawURLEncoding.EncodeToString(payB)
		sig, err := bobP256.HashAndSign([]byte(si))
		require.NoError(t, err)
		tok := si + "." + base64.RawURLEncoding.EncodeToString(sig)

		_, err = VerifyDelegationToken(t.Context(), tok, VerifyDelegationOptions{Directory: dir})
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("DID key rotation triggers single cache purge retry", func(t *testing.T) {
		t.Parallel()
		oldKey, err := crypto.GenerateP256()
		require.NoError(t, err)
		newKey, err := crypto.GenerateP256()
		require.NoError(t, err)

		rotDID := atmos.DID("did:plc:rot1234567890abcdefgh")
		rotSpace := atmos.SpaceRef("at:space/did:plc:rot1234567890abcdefgh/org.example.forum/default")
		rotRes := &staticDIDResolver{
			docs: map[atmos.DID]*identity.DIDDocument{
				rotDID: makeDIDDoc(rotDID, oldKey.PublicKey(), nil, ""),
			},
		}
		rotDir := &identity.Directory{Resolver: rotRes, Cache: identity.NewLRUCache(8, time.Hour)}

		// Warm cache with old key.
		_, err = rotDir.LookupDIDDoc(t.Context(), rotDID)
		require.NoError(t, err)

		// Rotate key in resolver and sign credential with new key.
		rotRes.mu.Lock()
		rotRes.docs[rotDID] = makeDIDDoc(rotDID, newKey.PublicKey(), nil, "")
		rotRes.mu.Unlock()

		tok, err := CreateSpaceCredential(rotSpace, credKey.PublicKey().DIDKey(), newKey, 5*time.Minute)
		require.NoError(t, err)
		claims, err := VerifySpaceCredential(t.Context(), tok, VerifyCredentialOptions{Directory: rotDir})
		require.NoError(t, err)
		require.Equal(t, rotDID, claims.Issuer)
	})

	t.Run("client attestation roundtrip and JWKS refresh retry", func(t *testing.T) {
		t.Parallel()
		appKey1, err := crypto.GenerateP256()
		require.NoError(t, err)
		appKey2, err := crypto.GenerateP256()
		require.NoError(t, err)

		jwks := &staticJWKSResolver{
			keys:        map[string]crypto.PublicKey{"k1": appKey1.PublicKey()},
			rotatedKeys: map[string]crypto.PublicKey{"k2": appKey2.PublicKey()},
		}
		replay := NewMemoryReplayStore(10)

		tok1, err := CreateClientAttestation(clientID, aliceDID, "k1", appKey1, 30*time.Second)
		require.NoError(t, err)
		claims1, err := VerifyClientAttestation(t.Context(), tok1, VerifyClientAttestationOptions{
			JWKS:        jwks,
			ExpectedAud: SpaceHostAudience(aliceDID),
			ReplayStore: replay,
		})
		require.NoError(t, err)
		require.Equal(t, clientID, claims1.ClientID)
		require.Equal(t, "k1", claims1.Kid)

		// Rotated key k2 triggers forceRefresh retry.
		tok2, err := CreateClientAttestation(clientID, aliceDID, "k2", appKey2, 30*time.Second)
		require.NoError(t, err)
		claims2, err := VerifyClientAttestation(t.Context(), tok2, VerifyClientAttestationOptions{
			JWKS:        jwks,
			ExpectedAud: SpaceHostAudience(aliceDID),
			ReplayStore: replay,
		})
		require.NoError(t, err)
		require.Equal(t, "k2", claims2.Kid)
	})

	t.Run("replay store fails closed when full and evicts expired entries", func(t *testing.T) {
		t.Parallel()
		now := time.Unix(1_700_000_000, 0)
		store := NewMemoryReplayStore(2)
		store.now = func() time.Time { return now }

		require.True(t, store.Consume("k1", now.Add(10*time.Second)))
		require.True(t, store.Consume("k2", now.Add(20*time.Second)))
		// Store is full of live entries -> must fail closed and NOT evict k1.
		require.False(t, store.Consume("k3", now.Add(30*time.Second)))
		require.False(t, store.Consume("k1", now.Add(30*time.Second)))

		// Advance clock past k1 expiry -> k1 is evicted and k3 succeeds.
		now = now.Add(15 * time.Second)
		require.True(t, store.Consume("k3", now.Add(30*time.Second)))
	})
}

func FuzzVerifySpaceJWT(f *testing.F) {
	f.Add("a.b.c")
	f.Add("")
	f.Add("eyJhbGciOiJFUzI1NiIsInR5cCI6ImF0cHJvdG8tc3BhY2UtY3JlZGVudGlhbCtqd3QifQ.e30.AAAA")
	f.Fuzz(func(t *testing.T, tok string) {
		_, _ = ParseSpaceCredentialUnverified(tok)
	})
}
