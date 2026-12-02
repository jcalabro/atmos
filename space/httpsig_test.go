package space

import (
	"crypto/elliptic"
	"encoding/base64"
	"math/big"
	"net/http"
	"strings"
	"testing"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/crypto"
	"github.com/stretchr/testify/require"
)

func TestHTTPSig_CredentialPoP(t *testing.T) {
	t.Parallel()

	credKey, err := crypto.GenerateP256()
	require.NoError(t, err)
	cnfKid := credKey.PublicKey().DIDKey()
	const audience = atmos.DID("did:plc:bob1234567890abcdefgh")
	const jwt = "eyJhbGciOiJFUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0.c2ln"

	t.Run("sign and verify roundtrip", func(t *testing.T) {
		t.Parallel()
		hdrs, err := SignCredentialRequest(jwt, audience, credKey)
		require.NoError(t, err)
		require.Equal(t, `sig=("authorization" "atproto-space-audience");tag="atproto-space-credential"`, hdrs.SignatureInput)

		h := make(http.Header)
		hdrs.Apply(h)
		require.NoError(t, VerifyCredentialRequest(h, audience, cnfKid))

		// Wrong audience fails.
		require.ErrorIs(t, VerifyCredentialRequest(h, "did:plc:other1234567890abcde", cnfKid), ErrInvalidSignature)
	})

	t.Run("custom label name accepted via dynamic tag lookup", func(t *testing.T) {
		t.Parallel()
		hdrs, err := SignCredentialRequest(jwt, audience, credKey)
		require.NoError(t, err)
		h := make(http.Header)
		hdrs.Apply(h)
		h.Set(HeaderSignatureInput, strings.Replace(hdrs.SignatureInput, "sig=", "atproto-space-credential=", 1))
		h.Set(HeaderSignature, strings.Replace(hdrs.Signature, "sig=", "atproto-space-credential=", 1))
		require.NoError(t, VerifyCredentialRequest(h, audience, cnfKid))
	})

	t.Run("high-S ECDSA signature accepted on PoP (WebCrypto interop)", func(t *testing.T) {
		t.Parallel()
		hdrs, err := SignCredentialRequest(jwt, audience, credKey)
		require.NoError(t, err)

		// Extract 64-byte raw signature and negate S mod N to produce high-S.
		start := strings.IndexByte(hdrs.Signature, ':')
		end := strings.LastIndexByte(hdrs.Signature, ':')
		rawSig, err := base64.StdEncoding.DecodeString(hdrs.Signature[start+1 : end])
		require.NoError(t, err)
		require.Len(t, rawSig, 64)

		p256N := elliptic.P256().Params().N
		s := new(big.Int).SetBytes(rawSig[32:])
		highS := new(big.Int).Sub(p256N, s)
		highSig := make([]byte, 64)
		copy(highSig[:32], rawSig[:32])
		highS.FillBytes(highSig[32:])

		h := make(http.Header)
		hdrs.Apply(h)
		h.Set(HeaderSignature, "sig=:"+base64.StdEncoding.EncodeToString(highSig)+":")
		require.NoError(t, VerifyCredentialRequest(h, audience, cnfKid))
	})

	t.Run("rejects wrong order, ;sf param, duplicate tag, multi-valued headers", func(t *testing.T) {
		t.Parallel()
		hdrs, err := SignCredentialRequest(jwt, audience, credKey)
		require.NoError(t, err)

		// Wrong component order.
		h1 := make(http.Header)
		hdrs.Apply(h1)
		h1.Set(HeaderSignatureInput, `sig=("atproto-space-audience" "authorization");tag="atproto-space-credential"`)
		require.ErrorIs(t, VerifyCredentialRequest(h1, audience, cnfKid), ErrInvalidSignature)

		// Forbidden ;sf param on PoP component.
		h2 := make(http.Header)
		hdrs.Apply(h2)
		h2.Set(HeaderSignatureInput, `sig=("authorization";sf "atproto-space-audience");tag="atproto-space-credential"`)
		require.ErrorIs(t, VerifyCredentialRequest(h2, audience, cnfKid), ErrInvalidSignature)

		// Duplicate matching tag.
		h3 := make(http.Header)
		hdrs.Apply(h3)
		h3.Set(HeaderSignatureInput, hdrs.SignatureInput+`, sig2=("authorization" "atproto-space-audience");tag="atproto-space-credential"`)
		require.ErrorIs(t, VerifyCredentialRequest(h3, audience, cnfKid), ErrInvalidSignature)

		// Multi-valued Authorization header.
		h4 := make(http.Header)
		hdrs.Apply(h4)
		h4.Add("Authorization", "Bearer extra")
		require.ErrorIs(t, VerifyCredentialRequest(h4, audience, cnfKid), ErrInvalidSignature)
	})
}

func FuzzStructuredFields(f *testing.F) {
	f.Add(`ver=1, repo="did:plc:bob", space="at:space/did:plc:alice/org.example.s/self", rev="3l9k2abc", data=:AAAA:`)
	f.Add(`mac=("atproto-space-commit";sf);keyid="did:key:zDna";tag="atproto-space-commit"`)
	f.Add(`a=?1, b=?0, c=tok/en, d="esc\"quote\\"`)
	f.Add(``)
	f.Fuzz(func(t *testing.T, input string) {
		d, err := parseSFDictionary(input)
		if err != nil {
			return
		}
		out := serializeSFDict(d)
		d2, err := parseSFDictionary(out)
		if err != nil {
			t.Fatalf("serialized SF dictionary failed re-parse: %q -> %v", out, err)
		}
		if serializeSFDict(d2) != out {
			t.Fatalf("canonical SF not idempotent: %q vs %q", out, serializeSFDict(d2))
		}
	})
}

func FuzzHTTPSignature(f *testing.F) {
	f.Add(`sig=("authorization" "atproto-space-audience");tag="atproto-space-credential"`, `sig=:AAAA:`)
	f.Add(``, ``)
	f.Fuzz(func(t *testing.T, sigIn, sig string) {
		h := make(http.Header)
		h.Set("Authorization", "Atproto-Space-Credential tok")
		h.Set(HeaderSpaceAudience, "did:plc:bob1234567890abcdefgh")
		h.Set(HeaderSignatureInput, sigIn)
		h.Set(HeaderSignature, sig)
		_ = VerifyCredentialRequest(h, "did:plc:bob1234567890abcdefgh", "did:key:zDnaerx9CtbPJ1q36T5Ln5wYt3MQYeGRG5ehnPAmxcf5mDZpv")
	})
}
