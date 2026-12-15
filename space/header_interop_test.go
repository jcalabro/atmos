package space

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/crypto"
	"github.com/stretchr/testify/require"
)

// signCredentialWithScheme is SignCredentialRequest with the Authorization
// scheme spelled as given, as another implementation might send it. The
// signature covers the header value as sent.
func signCredentialWithScheme(t *testing.T, scheme, jwt string, audience atmos.DID, key *crypto.P256PrivateKey) http.Header {
	t.Helper()
	authHeader := scheme + " " + jwt
	sigParams := serializeSFInnerList(sfInnerList{
		items:  credentialCoveredComponents,
		params: []sfParam{{key: "tag", val: sfBareItem{kind: sfString, str: credentialSigTag}}},
	})
	base := buildSignatureBase(credentialCoveredComponents, []string{authHeader, string(audience)}, sigParams)
	sig, err := key.HashAndSign(base)
	require.NoError(t, err)
	h := make(http.Header)
	CredentialRequestHeaders{
		Authorization:  authHeader,
		SpaceAudience:  string(audience),
		SignatureInput: credentialSigLabel + "=" + sigParams,
		Signature:      credentialSigLabel + "=" + serializeSFItem(sfItem{val: sfBareItem{kind: sfByteSeq, bytes: sig}}),
	}.Apply(h)
	return h
}

// HTTP authentication schemes are case-insensitive (RFC 9110 §11.1). The
// reference implementation's test vectors include a lowercase
// "atproto-space-credential" scheme.
func TestCredentialAuthSchemeCaseInsensitive(t *testing.T) {
	t.Parallel()

	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	cnfKid := key.PublicKey().DIDKey()
	const audience = atmos.DID("did:plc:bob1234567890abcdefgh")
	const jwt = "eyJhbGciOiJFUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0.c2ln"

	for _, scheme := range []string{"atproto-space-credential", "ATPROTO-SPACE-CREDENTIAL", "Atproto-Space-Credential"} {
		t.Run("accepts "+scheme, func(t *testing.T) {
			t.Parallel()
			h := signCredentialWithScheme(t, scheme, jwt, audience, key)
			require.NoError(t, VerifyCredentialRequest(h, audience, cnfKid))
		})
	}
	for _, scheme := range []string{"Bearer", "Atproto-Space-CredentialX", "Atproto-Space"} {
		t.Run("rejects "+scheme, func(t *testing.T) {
			t.Parallel()
			h := signCredentialWithScheme(t, scheme, jwt, audience, key)
			require.ErrorIs(t, VerifyCredentialRequest(h, audience, cnfKid), ErrInvalidSignature)
		})
	}

	t.Run("cutCredentialScheme", func(t *testing.T) {
		t.Parallel()
		for in, want := range map[string]string{
			"Atproto-Space-Credential abc": "abc",
			"atproto-space-credential abc": "abc",
			"ATPROTO-SPACE-CREDENTIAL abc": "abc",
		} {
			got, ok := cutCredentialScheme(in)
			require.True(t, ok, in)
			require.Equal(t, want, got, in)
		}
		for _, in := range []string{"", "Atproto-Space-Credential", "Atproto-Space-Credentialabc", "Bearer abc", "Atproto-Space-Credential ", "Atproto-Space-CredentialX abc"} {
			_, ok := cutCredentialScheme(in)
			require.False(t, ok, in)
		}
	})
}

// The middleware must recognise a lowercase scheme too: it gets past the
// AuthRequired check and fails on the (bogus) credential instead.
func TestCredentialAuthMiddlewareSchemeCaseInsensitive(t *testing.T) {
	t.Parallel()

	reached := false
	mw := CredentialAuthMiddleware(nil, "did:plc:bob1234567890abcdefgh", nil)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		reached = true
	}))
	for auth, wantErr := range map[string]string{
		"atproto-space-credential not-a-jwt": "ExpiredToken",
		"Atproto-Space-Credential not-a-jwt": "ExpiredToken",
		"Bearer not-a-jwt":                   "AuthRequired",
	} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/xrpc/x", nil)
		r.Header.Set("Authorization", auth)
		w := httptest.NewRecorder()
		mw.ServeHTTP(w, r)
		require.Equal(t, http.StatusUnauthorized, w.Code, auth)
		var body map[string]string
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
		require.Equal(t, wantErr, body["error"], auth)
	}
	require.False(t, reached)
}

// Dictionary Structured Fields may arrive split across several field lines,
// which recipients combine with ", " before parsing (RFC 9651 §4.2, RFC 9110
// §5.3). Intermediaries and other signers produce this, for example a
// second Signature-Input line carrying an unrelated signature.
func TestDictionaryHeadersAcrossFieldLines(t *testing.T) {
	t.Parallel()

	const audience = atmos.DID("did:plc:bob1234567890abcdefgh")
	const jwt = "eyJhbGciOiJFUzI1NiJ9.eyJzdWIiOiJ0ZXN0In0.c2ln"

	t.Run("credential request with an extra Signature-Input/Signature line", func(t *testing.T) {
		t.Parallel()
		key, err := crypto.GenerateP256()
		require.NoError(t, err)
		hdrs, err := SignCredentialRequest(jwt, audience, key)
		require.NoError(t, err)
		h := make(http.Header)
		hdrs.Apply(h)
		h.Add(HeaderSignatureInput, `other=("@method");tag="something-else"`)
		h.Add(HeaderSignature, `other=:AAAA:`)
		require.NoError(t, VerifyCredentialRequest(h, audience, key.PublicKey().DIDKey()))

		// The same tag on two lines is still ambiguous and refused.
		h.Add(HeaderSignatureInput, `sig2=("authorization" "atproto-space-audience");tag="atproto-space-credential"`)
		require.ErrorIs(t, VerifyCredentialRequest(h, audience, key.PublicKey().DIDKey()), ErrInvalidSignature)
	})

	t.Run("commit MAC with split Accept-Signature, Signature-Input and covered header", func(t *testing.T) {
		t.Parallel()
		authorKEM, err := crypto.GenerateP256()
		require.NoError(t, err)
		authorKEMPub, ok := authorKEM.PublicKey().(*crypto.P256PublicKey)
		require.True(t, ok)
		keyShare, senderSecret, err := EncapsulateMACKey(authorKEMPub)
		require.NoError(t, err)
		acceptHdr, err := FormatMACRequest(CommitMACProfile, keyShare)
		require.NoError(t, err)

		// Our request on the second line, after an unrelated one.
		reqHdrs := make(http.Header)
		reqHdrs.Add(HeaderAcceptSignature, `other=("@method");tag="something-else"`)
		reqHdrs.Add(HeaderAcceptSignature, acceptHdr)
		parsed, err := ParseMACRequest(reqHdrs, CommitMACProfile)
		require.NoError(t, err)
		require.NotNil(t, parsed)
		require.Equal(t, keyShare, parsed.KeyShareDIDKey)

		recipSecret, err := DecapsulateMACKey(authorKEM, parsed.KeyShareDIDKey)
		require.NoError(t, err)
		commit := Commit{
			Ver:   CommitVersion,
			Repo:  "did:plc:bob1234567890abcdefgh",
			Space: "at:space/did:plc:alice1234567890abcdef/org.example.forum/default",
			Rev:   "3l7k2xyz56742",
			Data:  EmptyRepoDigest,
		}
		respHdrs := make(http.Header)
		require.NoError(t, SignCommitMAC(respHdrs, commit, parsed, recipSecret))

		// An intermediary appends its own signature on separate lines, and
		// the covered dictionary header arrives split in two.
		respHdrs.Add(HeaderSignatureInput, `proxy=("@status");tag="proxy"`)
		respHdrs.Add(HeaderSignature, `proxy=:AAAA:`)
		covered := respHdrs.Get(HeaderSpaceCommit)
		first, rest, found := cutAtComma(covered)
		require.True(t, found, covered)
		respHdrs.Del(HeaderSpaceCommit)
		respHdrs.Add(HeaderSpaceCommit, first)
		respHdrs.Add(HeaderSpaceCommit, rest)

		require.NoError(t, VerifyCommitMAC(respHdrs, commit, keyShare, senderSecret))
		got, err := VerifyCommitHeaderMAC(respHdrs, commit.Space, commit.Repo, keyShare, senderSecret)
		require.NoError(t, err)
		require.Equal(t, commit, got)

		// Our tag twice across lines is still refused.
		reqHdrs.Add(HeaderAcceptSignature, "dup"+acceptHdr[len(macLabel):])
		_, err = ParseMACRequest(reqHdrs, CommitMACProfile)
		require.ErrorIs(t, err, ErrInvalidSpaceMAC)
	})

	t.Run("empty field lines are ignored", func(t *testing.T) {
		t.Parallel()
		h := make(http.Header)
		h.Add(HeaderAcceptSignature, "")
		got, err := ParseMACRequest(h, CommitMACProfile)
		require.NoError(t, err)
		require.Nil(t, got)
	})

	t.Run("Authorization stays single-valued", func(t *testing.T) {
		t.Parallel()
		key, err := crypto.GenerateP256()
		require.NoError(t, err)
		hdrs, err := SignCredentialRequest(jwt, audience, key)
		require.NoError(t, err)
		h := make(http.Header)
		hdrs.Apply(h)
		h.Add("Authorization", "Bearer extra")
		require.ErrorIs(t, VerifyCredentialRequest(h, audience, key.PublicKey().DIDKey()), ErrInvalidSignature)
	})
}

// cutAtComma splits a serialized dictionary at its first top-level ", ".
func cutAtComma(s string) (string, string, bool) {
	inString := false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"':
			inString = !inString
		case ',':
			if !inString {
				j := i + 1
				for j < len(s) && s[j] == ' ' {
					j++
				}
				return s[:i], s[j:], true
			}
		}
	}
	return "", "", false
}
