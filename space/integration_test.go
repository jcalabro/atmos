package space

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/identity"
	"github.com/jcalabro/atmos/serviceauth"
	"github.com/jcalabro/atmos/star"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/atmos/xrpcserver"
	"github.com/jcalabro/gt"
	"github.com/stretchr/testify/require"
)

type mockRepoState struct {
	mu           sync.Mutex
	rev          atmos.TID
	records      map[string][]byte // "coll/rkey" -> canonical CBOR
	ops          []comatproto.SpaceListRepoOps_OpEntry
	blobs        map[string][]byte // cid -> raw bytes
	tamperBody   bool
	tamperBlob   bool
	repoNotFound bool
}

func (m *mockRepoState) commit(space atmos.SpaceRef, repo atmos.DID) Commit {
	lt := NewLtHash()
	for k, raw := range m.records {
		coll, rk, err := parseRepoStarKey([]byte(k))
		if err != nil {
			continue
		}
		cid := cbor.ComputeCID(cbor.CodecDagCBOR, raw)
		lt.Add(coll, rk, cid.String())
	}
	return Commit{
		Ver:   CommitVersion,
		Repo:  repo,
		Space: space,
		Rev:   m.rev,
		Data:  lt.Digest(),
	}
}

func (m *mockRepoState) put(coll atmos.NSID, rkey atmos.RecordKey, rev atmos.TID, val map[string]any, inlineVal bool) cbor.CID {
	rawCBOR, err := cbor.Marshal(val)
	if err != nil {
		panic(err)
	}
	rawJSON, err := cbor.ToJSON(val)
	if err != nil {
		panic(err)
	}
	cid := cbor.ComputeCID(cbor.CodecDagCBOR, rawCBOR)
	k := string(coll) + "/" + string(rkey)
	var prev gt.Option[string]
	if old, ok := m.records[k]; ok {
		prev = gt.Some(cbor.ComputeCID(cbor.CodecDagCBOR, old).String())
	}
	m.records[k] = rawCBOR
	m.rev = rev
	entry := comatproto.SpaceListRepoOps_OpEntry{
		Rev:        string(rev),
		Collection: string(coll),
		Rkey:       string(rkey),
		Prev:       prev,
		CID:        gt.Some(cid.String()),
	}
	if inlineVal {
		entry.Value = rawJSON
	}
	m.ops = append(m.ops, entry)
	return cid
}

func (m *mockRepoState) del(coll atmos.NSID, rkey atmos.RecordKey, rev atmos.TID) {
	k := string(coll) + "/" + string(rkey)
	old, ok := m.records[k]
	if !ok {
		return
	}
	prevCID := cbor.ComputeCID(cbor.CodecDagCBOR, old).String()
	delete(m.records, k)
	m.rev = rev
	m.ops = append(m.ops, comatproto.SpaceListRepoOps_OpEntry{
		Rev:        string(rev),
		Collection: string(coll),
		Rkey:       string(rkey),
		Prev:       gt.Some(prevCID),
	})
}

func TestFederation_ReaderSyncClientManagerServer(t *testing.T) {
	t.Parallel()

	const (
		aliceDID = atmos.DID("did:plc:alice1234567890abcdef")
		bobDID   = atmos.DID("did:plc:bob1234567890abcdefgh")
		appDID   = atmos.DID("did:plc:app1234567890abcdefgh")
		spaceRef = atmos.SpaceRef("at:space/did:plc:alice1234567890abcdef/org.example.forum/default")
		clientID = "https://app.example.com/client-metadata.json"
	)

	aliceSign, err := crypto.GenerateK256()
	require.NoError(t, err)
	bobSign, err := crypto.GenerateP256()
	require.NoError(t, err)
	bobKEM, err := crypto.GenerateP256()
	require.NoError(t, err)
	bobKEMPub, ok := bobKEM.PublicKey().(*crypto.P256PublicKey)
	require.True(t, ok)

	appClientKey, err := crypto.GenerateP256()
	require.NoError(t, err)
	jwks := &staticJWKSResolver{keys: map[string]crypto.PublicKey{"app-1": appClientKey.PublicKey()}}

	resolver := &staticDIDResolver{docs: make(map[atmos.DID]*identity.DIDDocument)}
	dir := &identity.Directory{Resolver: resolver, Cache: identity.NewLRUCache(32, time.Hour)}
	revocations := NewRevocationSet(time.Hour, 1000)

	// 1. Space Host (Alice's PDS)
	var mintCount atomic.Int32
	var lastListWritersCursor atomic.Value
	lastListWritersCursor.Store("")
	var lastCredentialJTI atomic.Value
	lastCredentialJTI.Store("")

	spaceHostSrv := &xrpcserver.Server{}
	spaceHostSrv.HandleProcedure("com.atproto.space.authorizeSpaceSync", xrpcserver.Procedure(
		func(ctx context.Context, _ xrpcserver.Params, in *comatproto.SpaceAuthorizeSpaceSync_Input) (*comatproto.SpaceAuthorizeSpaceSync_Output, error) {
			ref, err := atmos.ParseSpaceRef(in.Space)
			if err != nil {
				return nil, xrpcserver.InvalidRequest("bad space")
			}
			if in.DelegationToken.HasVal() {
				if _, err := VerifyDelegationToken(ctx, in.DelegationToken.Val(), VerifyDelegationOptions{
					Directory:     dir,
					ExpectedAud:   SpaceHostAudience(aliceDID),
					ExpectedSpace: ref,
				}); err != nil {
					return nil, &xrpc.Error{StatusCode: 401, Name: "InvalidDelegationToken", Message: err.Error()}
				}
			}
			if in.ClientAttestation.HasVal() {
				if _, err := VerifyClientAttestation(ctx, in.ClientAttestation.Val(), VerifyClientAttestationOptions{
					JWKS:        jwks,
					ExpectedAud: SpaceHostAudience(aliceDID),
				}); err != nil {
					return nil, &xrpc.Error{StatusCode: 401, Name: "InvalidClientAttestation", Message: err.Error()}
				}
			}
			cred, err := CreateSpaceCredential(ref, in.CredentialKey, aliceSign, 10*time.Minute)
			if err != nil {
				return nil, xrpcserver.InternalError(err.Error())
			}
			claims, _ := ParseSpaceCredentialUnverified(cred)
			lastCredentialJTI.Store(claims.JTI)
			mintCount.Add(1)
			return &comatproto.SpaceAuthorizeSpaceSync_Output{Credential: cred}, nil
		},
	))
	spaceHostSrv.HandleQuery("com.atproto.space.listWriters", xrpcserver.Query(
		func(_ context.Context, p xrpcserver.Params) (*comatproto.SpaceListWriters_Output, error) {
			lastListWritersCursor.Store(p.StringOr("cursor", ""))
			return &comatproto.SpaceListWriters_Output{
				Repos: []comatproto.SpaceListWriters_Output_Repos{
					{
						SpaceDefs_RepoWrite: gt.SomeRef(comatproto.SpaceDefs_RepoWrite{
							LexiconTypeID: "com.atproto.space.defs#repoWrite",
							Repo:          string(bobDID),
							RepoRev:       "3l7k2xyz56742",
							Data:          EmptyRepoDigest[:],
							SpaceRev:      "3l7k2xyz56743",
						}),
					},
				},
			}, nil
		},
	))
	spaceHostSrv.HandleProcedure("com.atproto.space.createSpace", xrpcserver.Procedure(
		func(_ context.Context, _ xrpcserver.Params, in *comatproto.SpaceCreateSpace_Input) (*comatproto.SpaceCreateSpace_Output, error) {
			skey := in.Skey.ValOr("default")
			return &comatproto.SpaceCreateSpace_Output{
				Space: "at:space/" + string(aliceDID) + "/" + in.SpaceType + "/" + skey,
			}, nil
		},
	))
	spaceHostSrv.HandleProcedure("com.atproto.memberspace.putMembers", xrpcserver.ProcedureEmpty(
		func(_ context.Context, _ *comatproto.MemberspacePutMembers_Input) error { return nil },
	))
	spaceHostSrv.HandleQuery("com.atproto.space.getDelegationToken", xrpcserver.Query(
		func(_ context.Context, p xrpcserver.Params) (*comatproto.SpaceGetDelegationToken_Output, error) {
			ref, err := atmos.ParseSpaceRef(p.StringOr("space", ""))
			if err != nil {
				return nil, xrpcserver.InvalidRequest("bad space")
			}
			tok, err := CreateDelegationToken(aliceDID, ref, aliceSign, 30*time.Second)
			if err != nil {
				return nil, xrpcserver.InternalError(err.Error())
			}
			return &comatproto.SpaceGetDelegationToken_Output{Token: tok}, nil
		},
	))
	spaceHostHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/xrpc/com.atproto.space.listWriters" {
			CredentialAuthMiddleware(dir, aliceDID, revocations)(spaceHostSrv).ServeHTTP(w, r)
			return
		}
		spaceHostSrv.ServeHTTP(w, r)
	}))
	defer spaceHostHTTP.Close()

	// 2. Repo Host (Bob's PDS)
	bobState := &mockRepoState{
		records: make(map[string][]byte),
		blobs:   make(map[string][]byte),
	}
	post1CID := bobState.put("org.example.post", "3l7k2xyz5674a", "3l7k2xyz5674a", map[string]any{
		"$type": "org.example.post",
		"text":  "hello from bob",
	}, true)
	blobBytes := []byte("hello-space-blob-bytes")
	blobCID := cbor.ComputeCID(cbor.CodecRaw, blobBytes)
	bobState.blobs[blobCID.String()] = blobBytes

	macSigner := &MACResponseSigner{KEMKey: bobKEM}
	repoHostSrv := &xrpcserver.Server{}
	repoHostSrv.HandleQuery("com.atproto.space.getRecord", xrpcserver.Query(
		func(ctx context.Context, p xrpcserver.Params) (*comatproto.SpaceGetRecord_Output, error) {
			bobState.mu.Lock()
			defer bobState.mu.Unlock()
			coll := atmos.NSID(p.StringOr("collection", ""))
			rk := atmos.RecordKey(p.StringOr("rkey", ""))
			rawCBOR, ok := bobState.records[string(coll)+"/"+string(rk)]
			if !ok {
				// Set Vary before returning error to verify statusRecorder fix!
				xrpcserver.ResponseHeaders(ctx).Add("Vary", HeaderAcceptSignature)
				return nil, &xrpc.Error{StatusCode: 404, Name: "RecordNotFound", Message: "not found"}
			}
			uri, _ := spaceRef.RecordURI(bobDID, coll, rk)
			cid := cbor.ComputeCID(cbor.CodecDagCBOR, rawCBOR)
			if err := macSigner.SignRecord(xrpcserver.RequestHeaders(ctx), xrpcserver.ResponseHeaders(ctx), uri, cid); err != nil {
				return nil, err
			}
			val, _ := cbor.Unmarshal(rawCBOR)
			rawJSON, _ := cbor.ToJSON(val)
			if bobState.tamperBody {
				rawJSON = json.RawMessage(`{"$type":"org.example.post","text":"TAMPERED"}`)
			}
			return &comatproto.SpaceGetRecord_Output{
				URI:   string(uri),
				CID:   cid.String(),
				Value: rawJSON,
			}, nil
		},
	))
	repoHostSrv.HandleQuery("com.atproto.space.getLatestCommit", xrpcserver.Query(
		func(ctx context.Context, _ xrpcserver.Params) (*comatproto.SpaceGetLatestCommit_Output, error) {
			bobState.mu.Lock()
			c := bobState.commit(spaceRef, bobDID)
			bobState.mu.Unlock()
			if err := macSigner.SignCommit(xrpcserver.RequestHeaders(ctx), xrpcserver.ResponseHeaders(ctx), c); err != nil {
				return nil, err
			}
			return &comatproto.SpaceGetLatestCommit_Output{
				Commit: comatproto.SpaceDefs_Commit{
					Ver: c.Ver, Repo: string(c.Repo), Space: string(c.Space), Rev: string(c.Rev), Data: c.Data[:],
				},
			}, nil
		},
	))
	repoHostSrv.HandleQuery("com.atproto.space.getRepo", xrpcserver.RawQuery(
		func(ctx context.Context, _ xrpcserver.Params, w http.ResponseWriter) error {
			bobState.mu.Lock()
			if bobState.repoNotFound {
				bobState.mu.Unlock()
				return &xrpc.Error{StatusCode: 404, Name: "RepoNotFound", Message: "empty"}
			}
			var recs []RepoStarRecord
			for k, raw := range bobState.records {
				coll, rk, _ := parseRepoStarKey([]byte(k))
				recs = append(recs, RepoStarRecord{Collection: coll, RKey: rk, RawCBOR: raw})
			}
			rev := bobState.rev
			bobState.mu.Unlock()

			var buf bytes.Buffer
			commit, err := WriteRepoStar(&buf, spaceRef, bobDID, rev, recs)
			if err != nil {
				return err
			}
			if err := macSigner.SignCommit(xrpcserver.RequestHeaders(ctx), w.Header(), commit); err != nil {
				return err
			}
			w.Header().Set("Content-Type", star.MediaType)
			_, _ = w.Write(buf.Bytes())
			return nil
		},
	))
	repoHostSrv.HandleQuery("com.atproto.space.listRepoOps", xrpcserver.Query(
		func(ctx context.Context, p xrpcserver.Params) (*comatproto.SpaceListRepoOps_Output, error) {
			bobState.mu.Lock()
			defer bobState.mu.Unlock()
			if bobState.repoNotFound {
				return nil, &xrpc.Error{StatusCode: 404, Name: "RepoNotFound", Message: "empty"}
			}
			since := p.StringOr("since", "")
			var filtered []comatproto.SpaceListRepoOps_OpEntry
			for _, op := range bobState.ops {
				if since == "" || op.Rev > since {
					filtered = append(filtered, op)
				}
			}
			c := bobState.commit(spaceRef, bobDID)
			if err := macSigner.SignCommit(xrpcserver.RequestHeaders(ctx), xrpcserver.ResponseHeaders(ctx), c); err != nil {
				return nil, err
			}
			return &comatproto.SpaceListRepoOps_Output{
				Commit: comatproto.SpaceDefs_Commit{
					Ver: c.Ver, Repo: string(c.Repo), Space: string(c.Space), Rev: string(c.Rev), Data: c.Data[:],
				},
				Ops: filtered,
			}, nil
		},
	))
	repoHostSrv.HandleQuery("com.atproto.space.getBlob", xrpcserver.RawQuery(
		func(_ context.Context, p xrpcserver.Params, w http.ResponseWriter) error {
			bobState.mu.Lock()
			data, ok := bobState.blobs[p.StringOr("cid", "")]
			tamper := bobState.tamperBlob
			bobState.mu.Unlock()
			if !ok {
				return &xrpc.Error{StatusCode: 404, Name: "BlobNotFound", Message: "missing"}
			}
			if tamper {
				data = []byte("corrupted-blob-bytes")
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(data)
			return nil
		},
	))
	repoHostHTTP := httptest.NewServer(CredentialAuthMiddleware(dir, bobDID, revocations)(repoHostSrv))
	defer repoHostHTTP.Close()

	// Register DID docs in directory.
	resolver.docs[aliceDID] = makeDIDDoc(aliceDID, aliceSign.PublicKey(), nil, spaceHostHTTP.URL)
	resolver.docs[bobDID] = makeDIDDoc(bobDID, bobSign.PublicKey(), bobKEMPub, repoHostHTTP.URL)

	// 3. Test Client, Manager, Reader, SyncRepo, Tamper Detection, Revocation & Concurrency!
	aliceXRPC := &xrpc.Client{Host: spaceHostHTTP.URL}
	mgr := NewManager(aliceXRPC, aliceDID)
	createdRef, err := mgr.CreateMemberSpace(t.Context(), "org.example.forum", "default", MemberSpaceOptions{PublishPolicy: true})
	require.NoError(t, err)
	require.Equal(t, spaceRef, createdRef)
	require.NoError(t, mgr.PutMembers(t.Context(), spaceRef, []MemberAccess{{DID: bobDID, Read: true, Write: true}}))

	client, err := NewClient(aliceXRPC, aliceDID, dir,
		WithClientAttestation(clientID, "app-1", appClientKey),
		WithAllowLoopbackForTests(),
	)
	require.NoError(t, err)
	reader := client.Reader()

	// Verified GetRecordInto across PDSes.
	var post struct {
		Text string `json:"text"`
	}
	rec, err := client.GetRecordInto(t.Context(), spaceRef, bobDID, "org.example.post", "3l7k2xyz5674a", &post)
	require.NoError(t, err)
	require.Equal(t, "hello from bob", post.Text)
	require.True(t, post1CID.Equal(rec.CID))

	// Missing record returns 404 RecordNotFound (verifying statusRecorder fix when Vary was set!).
	_, err = reader.GetRecord(t.Context(), spaceRef, bobDID, "org.example.post", "missing")
	var xErr *xrpc.Error
	require.ErrorAs(t, err, &xErr)
	require.Equal(t, 404, xErr.StatusCode)
	require.Equal(t, "RecordNotFound", xErr.Name)

	// Verified GetBlob + tampered blob rejection.
	gotBlob, err := reader.GetBlob(t.Context(), spaceRef, bobDID, blobCID.String())
	require.NoError(t, err)
	require.Equal(t, blobBytes, gotBlob)

	bobState.mu.Lock()
	bobState.tamperBlob = true
	bobState.mu.Unlock()
	_, err = reader.GetBlob(t.Context(), spaceRef, bobDID, blobCID.String())
	require.ErrorIs(t, err, ErrContentIntegrity)
	bobState.mu.Lock()
	bobState.tamperBlob = false
	bobState.mu.Unlock()

	// Tampered record body vs valid MAC -> ErrContentIntegrity!
	bobState.mu.Lock()
	bobState.tamperBody = true
	bobState.mu.Unlock()
	_, err = reader.GetRecord(t.Context(), spaceRef, bobDID, "org.example.post", "3l7k2xyz5674a")
	require.ErrorIs(t, err, ErrContentIntegrity)
	bobState.mu.Lock()
	bobState.tamperBody = false
	bobState.mu.Unlock()

	// ListWriters 72h cursor reset rule.
	_, err = reader.ListWriters(t.Context(), spaceRef, 50, "cur-1", time.Now().Add(-1*time.Hour))
	require.NoError(t, err)
	require.Equal(t, "cur-1", lastListWritersCursor.Load())
	_, err = reader.ListWriters(t.Context(), spaceRef, 50, "cur-1", time.Now().Add(-73*time.Hour))
	require.NoError(t, err)
	require.Equal(t, "", lastListWritersCursor.Load())

	// SyncRepo: initial full STAR download.
	st1, ev1, err := reader.SyncRepo(t.Context(), spaceRef, bobDID, nil)
	require.NoError(t, err)
	require.Len(t, ev1, 1)
	require.Equal(t, atmos.TID("3l7k2xyz5674a"), st1.Rev)

	// Incremental sync: add post2 (omitted value -> fetched via GetRecord), create+delete post3 (net no-op!).
	bobState.mu.Lock()
	bobState.put("org.example.post", "3l7k2xyz5674b", "3l7k2xyz5674b", map[string]any{"$type": "org.example.post", "text": "post2"}, false)
	bobState.put("org.example.post", "3l7k2xyz5674c", "3l7k2xyz5674c", map[string]any{"$type": "org.example.post", "text": "ephemeral"}, true)
	bobState.del("org.example.post", "3l7k2xyz5674c", "3l7k2xyz5674d")
	bobState.mu.Unlock()

	st2, ev2, err := reader.SyncRepo(t.Context(), spaceRef, bobDID, st1)
	require.NoError(t, err)
	require.Equal(t, atmos.TID("3l7k2xyz5674d"), st2.Rev)
	require.Len(t, ev2, 1) // post3 create+delete filtered out!
	require.Equal(t, atmos.RecordKey("3l7k2xyz5674b"), ev2[0].RKey)
	require.NotEmpty(t, ev2[0].RawCBOR)

	// Thundering-herd 401 JTI revocation recovery under -race.
	revokedJTI, _ := lastCredentialJTI.Load().(string)
	revocations.Revoke(spaceRef, revokedJTI)
	beforeMints := mintCount.Load()

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			_, err := reader.GetLatestCommit(t.Context(), spaceRef, bobDID)
			require.NoError(t, err)
		})
	}
	wg.Wait()
	require.GreaterOrEqual(t, mintCount.Load(), beforeMints+1)

	// RepoNotFound treated as empty repo without error.
	bobState.mu.Lock()
	bobState.repoNotFound = true
	bobState.mu.Unlock()
	st3, ev3, err := reader.SyncRepo(t.Context(), spaceRef, bobDID, st2)
	require.NoError(t, err)
	require.Empty(t, st3.Records)
	require.Equal(t, EmptyRepoDigest, st3.LtHash.Digest())
	require.Len(t, ev3, 2) // 2 deletions emitted

	// 4. NotifyHub + ManagedSpaceHandler server helpers.
	var receivedUpdate atomic.Bool
	hub := NewNotifyHub(func(_ context.Context, sp atmos.SpaceRef, _ *comatproto.SpaceNotifySpaceUpdate_Input_Update) error {
		require.Equal(t, spaceRef, sp)
		receivedUpdate.Store(true)
		return nil
	})
	hub.ExpectToken(spaceRef, "secret-token")

	syncerSrv := &xrpcserver.Server{}
	hub.RegisterRoutes(syncerSrv)
	RegisterManagedSpaceHandler(syncerSrv, dir, appDID, func(_ context.Context, sp atmos.SpaceRef, repo atmos.DID, cid string) (bool, bool, error) {
		return sp == spaceRef && repo == bobDID, cid == clientID, nil
	})
	syncerHTTP := httptest.NewServer(syncerSrv)
	defer syncerHTTP.Close()

	syncerClient := &xrpc.Client{Host: syncerHTTP.URL}
	confOut, err := comatproto.SpaceConfirmRegistration(t.Context(), syncerClient, &comatproto.SpaceConfirmRegistration_Input{
		Space:     string(spaceRef),
		Token:     "secret-token",
		Challenge: "chal-123",
	})
	require.NoError(t, err)
	require.Equal(t, "chal-123", confOut.Challenge)

	require.NoError(t, comatproto.SpaceNotifySpaceUpdate(t.Context(), syncerClient, &comatproto.SpaceNotifySpaceUpdate_Input{
		Space: string(spaceRef),
		Token: "secret-token",
		Update: comatproto.SpaceNotifySpaceUpdate_Input_Update{
			SpaceNotifySpaceUpdate_SpaceDeleted: gt.SomeRef(comatproto.SpaceNotifySpaceUpdate_SpaceDeleted{
				LexiconTypeID: "com.atproto.space.notifySpaceUpdate#spaceDeleted",
			}),
		},
	}))
	require.True(t, receivedUpdate.Load())

	// Managed space checkAccess with valid service auth from Alice (space authority).
	svcJWT, err := serviceauth.CreateToken(serviceauth.TokenParams{
		Issuer:    aliceDID,
		Audience:  string(appDID),
		Exp:       time.Now().Add(time.Minute),
		LexMethod: "com.atproto.managedspace.checkAccess",
	}, aliceSign)
	require.NoError(t, err)
	authCtx := xrpc.WithRequestHook(t.Context(), func(req *http.Request) error {
		req.Header.Set("Authorization", "Bearer "+svcJWT)
		return nil
	})
	accOut, err := comatproto.ManagedspaceCheckAccess(authCtx, syncerClient, clientID, string(bobDID), string(spaceRef))
	require.NoError(t, err)
	require.True(t, accOut.Read)
	require.True(t, accOut.Write)
}

func TestSSRFProtection(t *testing.T) {
	t.Parallel()
	blocked := []string{
		"127.0.0.1",
		"::1",
		"169.254.169.254",
		"10.0.0.1",
		"172.16.0.1",
		"192.168.1.1",
		"100.64.0.1",
		"::ffff:127.0.0.1",
		"0.0.0.0",
	}
	for _, s := range blocked {
		addr, err := netip.ParseAddr(s)
		require.NoError(t, err)
		require.True(t, isBlockedAddr(addr), "should block %s", s)
	}
	pubAddr, err := netip.ParseAddr("93.184.216.34")
	require.NoError(t, err)
	require.False(t, isBlockedAddr(pubAddr))

	require.ErrorIs(t, validateEndpointURL("http://example.com", false), errInvalidScheme)
	for _, bad := range []string{
		"https://127.0.0.1",
		"https://127.0.0.1./",
		"https://localhost",
		"https://foo.localhost",
		"https://2130706433/",
		"https://0x7f.1/",
		"https://127.1/",
		"https://0177.0.0.1/",
	} {
		require.ErrorIs(t, validateEndpointURL(bad, false), errBlockedIP, "should block %s", bad)
	}
	require.NoError(t, validateEndpointURL("https://pds.example.com", false))
	require.NoError(t, validateEndpointURL("http://127.0.0.1:8080", true))
}
