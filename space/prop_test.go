package space

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/identity"
	"github.com/jcalabro/atmos/star"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/atmos/xrpcserver"
	"github.com/jcalabro/gt"
	"github.com/stretchr/testify/require"
)

// TestSyncRepo_OplogSnapshotEquivalence runs randomized sequences of creates,
// updates, deletes, omitted-value ops, paginated oplogs, and oplog truncations
// across multiple collections and seeds, verifying that incremental SyncRepo
// converges to the exact ground-truth record map, produces replay-equivalent
// SyncEvents with no net no-ops, and matches a fresh GetRepo STAR snapshot.
func TestSyncRepo_OplogSnapshotEquivalence(t *testing.T) {
	t.Parallel()

	seeds := []uint64{2026, 42, 9001}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			t.Parallel()
			runSyncRepoEquivalence(t, seed)
		})
	}
}

func runSyncRepoEquivalence(t *testing.T, seed uint64) {
	t.Helper()

	const (
		aliceDID = atmos.DID("did:plc:alice1234567890abcdef")
		bobDID   = atmos.DID("did:plc:bob1234567890abcdefgh")
		spaceRef = atmos.SpaceRef("at:space/did:plc:alice1234567890abcdef/org.example.prop/default")
		pageSize = 3
	)

	aliceSign, err := crypto.GenerateK256()
	require.NoError(t, err)
	bobSign, err := crypto.GenerateP256()
	require.NoError(t, err)
	bobKEM, err := crypto.GenerateP256()
	require.NoError(t, err)
	bobKEMPub, _ := bobKEM.PublicKey().(*crypto.P256PublicKey)

	resolver := &staticDIDResolver{docs: make(map[atmos.DID]*identity.DIDDocument)}
	dir := &identity.Directory{Resolver: resolver, Cache: identity.NewLRUCache(16, time.Hour)}

	state := &mockRepoState{records: make(map[string][]byte)}
	macSigner := &MACResponseSigner{KEMKey: bobKEM}
	var getRepoCalls atomic.Int64
	var getRecordCalls atomic.Int64

	spaceHostSrv := &xrpcserver.Server{}
	spaceHostSrv.HandleProcedure("com.atproto.space.authorizeSpaceSync", xrpcserver.Procedure(
		func(_ context.Context, _ xrpcserver.Params, in *comatproto.SpaceAuthorizeSpaceSync_Input) (*comatproto.SpaceAuthorizeSpaceSync_Output, error) {
			cred, err := CreateSpaceCredential(spaceRef, in.CredentialKey, aliceSign, 10*time.Minute)
			if err != nil {
				return nil, err
			}
			return &comatproto.SpaceAuthorizeSpaceSync_Output{Credential: cred}, nil
		},
	))
	spaceHostHTTP := httptest.NewServer(spaceHostSrv)
	defer spaceHostHTTP.Close()

	repoHostSrv := &xrpcserver.Server{}
	repoHostSrv.HandleQuery("com.atproto.space.getRepo", xrpcserver.RawQuery(
		func(ctx context.Context, _ xrpcserver.Params, w http.ResponseWriter) error {
			getRepoCalls.Add(1)
			state.mu.Lock()
			var recs []RepoStarRecord
			for k, raw := range state.records {
				coll, rk, _ := parseRepoStarKey([]byte(k))
				recs = append(recs, RepoStarRecord{Collection: coll, RKey: rk, RawCBOR: raw})
			}
			rev := state.rev
			state.mu.Unlock()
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
	repoHostSrv.HandleQuery("com.atproto.space.getRecord", xrpcserver.Query(
		func(ctx context.Context, p xrpcserver.Params) (*comatproto.SpaceGetRecord_Output, error) {
			getRecordCalls.Add(1)
			coll := atmos.NSID(p.StringOr("collection", ""))
			rkey := atmos.RecordKey(p.StringOr("rkey", ""))
			state.mu.Lock()
			raw, ok := state.records[string(coll)+"/"+string(rkey)]
			state.mu.Unlock()
			if !ok {
				return nil, &xrpc.Error{StatusCode: http.StatusNotFound, Name: "RecordNotFound", Message: "not found"}
			}
			uri, _ := spaceRef.RecordURI(bobDID, coll, rkey)
			cid := cbor.ComputeCID(cbor.CodecDagCBOR, raw)
			if err := macSigner.SignRecord(xrpcserver.RequestHeaders(ctx), xrpcserver.ResponseHeaders(ctx), uri, cid); err != nil {
				return nil, err
			}
			val, _ := cbor.Unmarshal(raw)
			rawJSON, _ := cbor.ToJSON(val)
			return &comatproto.SpaceGetRecord_Output{
				URI:   string(uri),
				CID:   cid.String(),
				Value: rawJSON,
			}, nil
		},
	))
	repoHostSrv.HandleQuery("com.atproto.space.listRepoOps", xrpcserver.Query(
		func(ctx context.Context, p xrpcserver.Params) (*comatproto.SpaceListRepoOps_Output, error) {
			state.mu.Lock()
			defer state.mu.Unlock()
			since := p.StringOr("since", "")
			var filtered []comatproto.SpaceListRepoOps_OpEntry
			for _, op := range state.ops {
				if since == "" || op.Rev > since {
					filtered = append(filtered, op)
				}
			}
			start := 0
			if cur := p.StringOr("cursor", ""); cur != "" {
				if n, err := strconv.Atoi(cur); err == nil && n >= 0 {
					start = n
				}
			}
			var nextCur gt.Option[string]
			var page []comatproto.SpaceListRepoOps_OpEntry
			if start < len(filtered) {
				end := min(start+pageSize, len(filtered))
				page = filtered[start:end]
				if end < len(filtered) {
					nextCur = gt.Some(strconv.Itoa(end))
				}
			}
			c := state.commit(spaceRef, bobDID)
			if err := macSigner.SignCommit(xrpcserver.RequestHeaders(ctx), xrpcserver.ResponseHeaders(ctx), c); err != nil {
				return nil, err
			}
			return &comatproto.SpaceListRepoOps_Output{
				Commit: comatproto.SpaceDefs_Commit{
					Ver: c.Ver, Repo: string(c.Repo), Space: string(c.Space), Rev: string(c.Rev), Data: c.Data[:],
				},
				Ops:    page,
				Cursor: nextCur,
			}, nil
		},
	))
	repoHostHTTP := httptest.NewServer(CredentialAuthMiddleware(dir, bobDID, nil)(repoHostSrv))
	defer repoHostHTTP.Close()

	resolver.docs[aliceDID] = makeDIDDoc(aliceDID, aliceSign.PublicKey(), nil, spaceHostHTTP.URL)
	resolver.docs[bobDID] = makeDIDDoc(bobDID, bobSign.PublicKey(), bobKEMPub, repoHostHTTP.URL)

	reader, err := NewReader(dir, WithAllowLoopbackForTests())
	require.NoError(t, err)

	rng := rand.New(rand.NewPCG(seed, 16))
	collections := []atmos.NSID{"org.example.post", "org.example.reply", "com.atproto.label.record"}
	rkeys := []atmos.RecordKey{"k1", "k2", "k3", "k4", "k5", "k6"}
	clock := atmos.NewTIDClock(0)

	var syncState *RepoSyncState
	var totalFallbackRepos int64
	for round := range 15 {
		state.mu.Lock()
		nOps := 1 + rng.IntN(8)
		for opIdx := range nOps {
			coll := collections[rng.IntN(len(collections))]
			rk := rkeys[rng.IntN(len(rkeys))]
			rev := clock.Next()
			if rng.IntN(3) == 0 {
				state.del(coll, rk, rev)
			} else {
				inline := rng.IntN(3) != 0
				state.put(coll, rk, rev, map[string]any{
					"$type": string(coll),
					"val":   fmt.Sprintf("r%d-o%d-%d", round, opIdx, rng.IntN(1000)),
				}, inline)
			}
		}
		// Periodically truncate oplog to force gap fallback to GetRepo STAR.
		truncated := false
		if round%5 == 3 && len(state.ops) > 2 {
			state.ops = state.ops[len(state.ops)-1:]
			truncated = true
		}
		if state.rev == "" {
			state.rev = clock.Next()
		}
		groundTruth := make(map[string]string, len(state.records))
		for k, raw := range state.records {
			groundTruth[k] = cbor.ComputeCID(cbor.CodecDagCBOR, raw).String()
		}
		state.mu.Unlock()

		prevRecords := make(map[string]string)
		if syncState != nil {
			maps.Copy(prevRecords, syncState.Records)
		}

		beforeGetRepo := getRepoCalls.Load()
		var events []SyncEvent
		syncState, events, err = reader.SyncRepo(t.Context(), spaceRef, bobDID, syncState)
		require.NoError(t, err)
		if truncated && getRepoCalls.Load() > beforeGetRepo {
			totalFallbackRepos++
		}

		// Verify replaying returned events onto prevRecords produces groundTruth
		// and contains no net no-op events.
		replayed := maps.Clone(prevRecords)
		for _, ev := range events {
			k := string(ev.Collection) + "/" + string(ev.RKey)
			if ev.Deleted {
				_, existed := prevRecords[k]
				require.True(t, existed, "delete event for absent key %s", k)
				delete(replayed, k)
			} else {
				prevCID, existed := prevRecords[k]
				if existed {
					require.NotEqual(t, prevCID, ev.CID, "net no-op update event for %s", k)
					require.Equal(t, prevCID, ev.PrevCID)
				} else {
					require.Empty(t, ev.PrevCID)
				}
				require.NotEmpty(t, ev.RawCBOR)
				replayed[k] = ev.CID
			}
		}
		require.Equal(t, groundTruth, replayed, "event replay mismatch on round %d", round)
		require.Equal(t, groundTruth, syncState.Records, "syncState.Records mismatch on round %d", round)

		// Compare incremental SyncRepo state against fresh full GetRepo STAR snapshot.
		snapCommit, snapLt, snapRecs, err := reader.GetRepo(t.Context(), spaceRef, bobDID)
		require.NoError(t, err)
		require.Equal(t, snapCommit.Rev, syncState.Rev)
		require.Equal(t, snapLt.Digest(), syncState.LtHash.Digest())
		require.Len(t, syncState.Records, len(snapRecs))
		for _, rec := range snapRecs {
			k := string(rec.Collection) + "/" + string(rec.RKey)
			require.Equal(t, rec.CID.String(), syncState.Records[k])
		}
	}

	require.Positive(t, totalFallbackRepos, "expected at least one oplog truncation fallback to GetRepo")
	require.Positive(t, getRecordCalls.Load(), "expected at least one omitted-value GetRecord fetch")
}
