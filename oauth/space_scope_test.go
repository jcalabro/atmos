package oauth

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/lexicon"
	"github.com/stretchr/testify/require"
)

func TestSpacePermission_ParseAndMatch(t *testing.T) {
	t.Parallel()

	const (
		aliceDID  = atmos.DID("did:plc:alice1234567890abcdef")
		bobDID    = atmos.DID("did:plc:bob1234567890abcdefgh")
		aliceRef  = atmos.SpaceRef("at:space/did:plc:alice1234567890abcdef/org.example.forum/default")
		bobRef    = atmos.SpaceRef("at:space/did:plc:bob1234567890abcdefgh/org.example.forum/other")
		otherType = atmos.SpaceRef("at:space/did:plc:alice1234567890abcdef/org.example.notes/self")
	)

	t.Run("positional and query-only forms", func(t *testing.T) {
		t.Parallel()
		p1, err := ParseSpacePermission("space:org.example.forum")
		require.NoError(t, err)
		p2, err := ParseSpacePermission("space?spaceType=org.example.forum")
		require.NoError(t, err)
		require.Equal(t, p1.String(), p2.String())
		require.Equal(t, "space:org.example.forum", p1.String())
		require.Equal(t, "self", p1.Authority)
		require.Equal(t, "*", p1.SKey)
		require.Equal(t, defaultSpaceActions, p1.Actions)
		require.Empty(t, p1.Collections)
		require.Empty(t, p1.Manage)
	})

	t.Run("manage preserves default actions", func(t *testing.T) {
		t.Parallel()
		p, err := ParseSpacePermission("space:org.example.forum?manage=create")
		require.NoError(t, err)
		require.Equal(t, defaultSpaceActions, p.Actions)
		require.Equal(t, []SpaceManageOp{SpaceManageCreate}, p.Manage)

		resolved := p.WithAuthority(aliceDID)
		require.True(t, resolved.AllowsManage(aliceRef, SpaceManageCreate))
		require.False(t, resolved.AllowsManage(aliceRef, SpaceManageDelete))
		require.True(t, resolved.AllowsRead(aliceRef))
	})

	t.Run("unresolved self matches nothing until bound", func(t *testing.T) {
		t.Parallel()
		p, err := ParseSpacePermission("space:org.example.forum?collection=org.example.post")
		require.NoError(t, err)
		require.False(t, p.AllowsRead(aliceRef))
		require.False(t, p.AllowsReadSelf(aliceRef))
		require.False(t, p.AllowsWrite(aliceRef, SpaceActionCreate, "org.example.post"))

		bound := p.WithAuthority(aliceDID)
		require.True(t, bound.AllowsRead(aliceRef))
		require.True(t, bound.AllowsReadSelf(aliceRef))
		require.True(t, bound.AllowsWrite(aliceRef, SpaceActionCreate, "org.example.post"))
		require.False(t, bound.AllowsWrite(aliceRef, SpaceActionCreate, "org.example.reply"))
		require.False(t, bound.AllowsRead(bobRef))
	})

	t.Run("read implies read_self and ignores collection; space:* has empty default collections", func(t *testing.T) {
		t.Parallel()
		p, err := ParseSpacePermission("space:*?authority=*")
		require.NoError(t, err)
		require.True(t, p.AllowsRead(aliceRef))
		require.True(t, p.AllowsReadSelf(aliceRef))
		require.True(t, p.AllowsRead(bobRef))
		require.True(t, p.AllowsRead(otherType))
		// Zero record writes without explicit collection!
		require.False(t, p.AllowsWrite(aliceRef, SpaceActionCreate, "org.example.post"))

		pReadSelf, err := ParseSpacePermission("space:org.example.forum?authority=*&action=read_self")
		require.NoError(t, err)
		require.False(t, pReadSelf.AllowsRead(aliceRef))
		require.True(t, pReadSelf.AllowsReadSelf(aliceRef))
	})

	t.Run("plus sign is literal plus not space", func(t *testing.T) {
		t.Parallel()
		// '+' is invalid in RecordKey, so skey=a+b must fail rather than decode to "a b".
		_, err := ParseSpacePermission("space:org.example.forum?skey=a+b")
		require.Error(t, err)
	})

	t.Run("invalid space scopes rejected", func(t *testing.T) {
		t.Parallel()
		invalid := []string{
			"",
			"space:",
			"space?",
			"space:org.example.forum?",
			"space:org.example.forum?spaceType=org.example.forum",
			"space:org.example.forum?authority=self&authority=*",
			"space:org.example.forum?skey=a&skey=b",
			"space:org.example.forum?unknown=1",
			"space:org.example.forum?action=",
			"space:org.example.forum?action=bogus",
			"space:org.example.forum?manage=read",
			"space:short",
			"space:org.example.forum?authority=alice.bsky.social",
			"space:org.example.forum?skey=..",
			"space:org.example.forum?collection=short",
			" space:org.example.forum",
			"space:org.example.forum ",
		}
		for _, raw := range invalid {
			_, err := ParseSpacePermission(raw)
			require.Error(t, err, "should reject %q", raw)
		}
	})

	t.Run("ScopeSet with include: expansion, default collections, and transition:generic", func(t *testing.T) {
		t.Parallel()
		cat := lexicon.NewCatalog()
		spaceSchema, err := lexicon.Parse([]byte(`{
			"lexicon": 1,
			"id": "org.example.forum",
			"defs": {
				"main": {
					"type": "space",
					"key": "tid",
					"collections": ["org.example.post", "org.example.reply"]
				}
			}
		}`))
		require.NoError(t, err)
		permSet, err := lexicon.Parse([]byte(`{
			"lexicon": 1,
			"id": "org.example.authForum",
			"defs": {
				"main": {
					"type": "permission-set",
					"permissions": [
						{
							"type": "permission",
							"resource": "space",
							"spaceType": "org.example.forum",
							"authority": "*",
							"action": ["read", "create"]
						}
					]
				}
			}
		}`))
		require.NoError(t, err)
		require.NoError(t, cat.AddAll([]*lexicon.Schema{spaceSchema, permSet}))

		// transition:generic grants zero space permissions.
		trans := ParseScopeSet("atproto transition:generic", aliceDID, cat)
		require.False(t, trans.AllowsRead(aliceRef))
		require.False(t, trans.AllowsReadSelf(aliceRef))
		require.False(t, trans.AllowsWrite(aliceRef, SpaceActionCreate, "org.example.post"))

		// include: expands permission-set and materializes default collections from space lexicon.
		inc := ParseScopeSet("atproto include:org.example.authForum", aliceDID, cat)
		require.True(t, inc.AllowsRead(bobRef))
		require.True(t, inc.AllowsWrite(bobRef, SpaceActionCreate, "org.example.post"))
		require.True(t, inc.AllowsWrite(bobRef, SpaceActionCreate, "org.example.reply"))
		require.False(t, inc.AllowsWrite(bobRef, SpaceActionDelete, "org.example.post"))
		require.False(t, inc.AllowsWrite(bobRef, SpaceActionCreate, "org.example.other"))
	})

	t.Run("SpaceScopeBuilder fluent API", func(t *testing.T) {
		t.Parallel()
		p, err := NewSpaceScope("org.example.forum").
			Authority("*").
			Actions(SpaceActionReadSelf).
			Manage(SpaceManageUpdate).
			Build()
		require.NoError(t, err)
		require.Equal(t, "space:org.example.forum?authority=*&action=read_self&manage=update", p.String())
	})
}

func TestJWKS_ParseAndSelect(t *testing.T) {
	t.Parallel()
	p256, err := crypto.GenerateP256()
	require.NoError(t, err)
	p256Pub, ok := p256.PublicKey().(*crypto.P256PublicKey)
	require.True(t, ok)

	jwk := PublicJWK(p256Pub)
	jwk.KeyID = "key-1"

	raw, err := json.Marshal(JWKS{Keys: []ECPublicJWK{jwk}})
	require.NoError(t, err)

	jwks, err := ParseJWKS(raw)
	require.NoError(t, err)
	selected := jwks.SelectKeys("key-1")
	require.Len(t, selected, 1)
	require.True(t, p256Pub.Equal(selected[0]))
	require.Empty(t, jwks.SelectKeys("other"))
	require.Len(t, jwks.SelectKeys(""), 1)

	// Off-curve secp256k1 point must be rejected (y^2 != x^3 + 7).
	_, err = ParsePublicJWK(ECPublicJWK{
		KTY: "EC",
		CRV: "secp256k1",
		X:   jwk.X,
		Y:   jwk.Y, // P-256 point, not on secp256k1
	})
	require.Error(t, err)
}

func TestTokenScope_ExactAtprotoMatch(t *testing.T) {
	t.Parallel()
	// Regression check: "space:com.atproto.foo" must NOT satisfy the "atproto" scope token.
	require.False(t, slices.Contains(strings.Fields("space:com.atproto.foo"), "atproto"))
	require.True(t, slices.Contains(strings.Fields("atproto space:com.atproto.foo"), "atproto"))
}

func TestDPoPTransport_RewindsBodyOnNonceRetry(t *testing.T) {
	t.Parallel()
	dpopKey, err := crypto.GenerateP256()
	require.NoError(t, err)

	var attempts atomic.Int32
	var receivedBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if attempts.Add(1) == 1 {
			w.Header().Set("DPoP-Nonce", "fresh-nonce")
			w.Header().Set("WWW-Authenticate", `DPoP error="use_dpop_nonce"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		receivedBody = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tr := &Transport{
		Base:   srv.Client().Transport,
		Source: &StaticTokenSource{AccessToken: "tok", Key: dpopKey},
		Nonces: NewNonceStore(),
	}
	client := &http.Client{Transport: tr}

	const payload = "streaming-star-archive-payload"
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/xrpc/com.atproto.space.importRepo", bytes.NewReader([]byte(payload)))
	require.NoError(t, err)

	resp, err := client.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, int32(2), attempts.Load())
	require.Equal(t, payload, receivedBody)

	// Non-rewindable body (GetBody == nil) must NOT retry with an empty body.
	attempts.Store(0)
	nonRewindReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/xrpc/com.atproto.space.importRepo", io.NopCloser(bytes.NewReader([]byte(payload))))
	require.NoError(t, err)
	nonRewindReq.GetBody = nil
	resp2, err := client.Do(nonRewindReq)
	require.NoError(t, err)
	defer func() { _ = resp2.Body.Close() }()
	require.Equal(t, http.StatusUnauthorized, resp2.StatusCode)
	require.Equal(t, int32(1), attempts.Load())
}

func FuzzParseSpaceScope(f *testing.F) {
	f.Add("space:org.example.forum")
	f.Add("space:*?authority=*&action=read&collection=*")
	f.Add("space?spaceType=org.example.forum&manage=create&action=read_self")
	f.Add("")
	f.Fuzz(func(t *testing.T, raw string) {
		p, err := ParseSpacePermission(raw)
		if err != nil {
			return
		}
		out := p.String()
		p2, err := ParseSpacePermission(out)
		if err != nil {
			t.Fatalf("serialized SpacePermission %q failed re-parse: %v", out, err)
		}
		if p2.String() != out {
			t.Fatalf("canonical SpacePermission not idempotent: %q vs %q", out, p2.String())
		}
	})
}
