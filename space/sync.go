package space

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/xrpc"
)

// RepoSyncState tracks the local verified state of one writer's space repo
// between incremental SyncRepo calls.
type RepoSyncState struct {
	Rev     atmos.TID
	LtHash  *LtHash
	Records map[string]string // "{collection}/{rkey}" -> CID string
}

// Clone returns a deep copy of s.
func (s *RepoSyncState) Clone() *RepoSyncState {
	if s == nil {
		return nil
	}
	cp := &RepoSyncState{
		Rev:     s.Rev,
		Records: make(map[string]string, len(s.Records)),
	}
	if s.LtHash != nil {
		cp.LtHash = s.LtHash.Clone()
	} else {
		cp.LtHash = NewLtHash()
	}
	maps.Copy(cp.Records, s.Records)
	return cp
}

// SyncEvent describes a verified record creation, update, or deletion produced
// by SyncRepo.
type SyncEvent struct {
	Collection atmos.NSID
	RKey       atmos.RecordKey
	PrevCID    string
	CID        string
	RawCBOR    []byte
	Deleted    bool
}

// SyncRepo synchronizes repo's space repository from prev to the latest
// authenticated commit. It uses paginated listRepoOps when prev is present,
// verifies Commit MACs and inlined record CIDs, fetches missing live values
// via GetRecord, detects oplog gaps or LtHash mismatches and falls back to
// full GetRepo STAR download, and treats RepoNotFound as an empty repo.
func (r *Reader) SyncRepo(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, prev *RepoSyncState) (*RepoSyncState, []SyncEvent, error) {
	if prev == nil || prev.Rev == "" || prev.LtHash == nil {
		return r.syncRepoFull(ctx, space, repo, prev)
	}

	next := prev.Clone()
	cursor := ""
	var lastCommit Commit
	hasCommit := false

	type collapsedOp struct {
		collection atmos.NSID
		rkey       atmos.RecordKey
		prevCID    string
		cid        string
		rawCBOR    []byte
	}
	byKey := make(map[string]*collapsedOp)
	var keyOrder []string

	gapDetected := false

	for {
		page, err := r.ListRepoOps(ctx, space, repo, string(prev.Rev), 100, cursor, false)
		if err != nil {
			if isRepoNotFoundXRPC(err) {
				return emptySyncState(prev), deletedAllEvents(prev), nil
			}
			return nil, nil, err
		}

		// Anti-rollback check: commit rev must never go backwards.
		if string(page.Commit.Rev) < string(prev.Rev) {
			return nil, nil, fmt.Errorf("%w: commit rev rollback %q < %q", ErrContentIntegrity, page.Commit.Rev, prev.Rev)
		}
		if hasCommit && string(page.Commit.Rev) < string(lastCommit.Rev) {
			return nil, nil, fmt.Errorf("%w: mid-pagination rev rollback %q < %q", ErrContentIntegrity, page.Commit.Rev, lastCommit.Rev)
		}
		lastCommit = page.Commit
		hasCommit = true

		for _, op := range page.Ops {
			k := string(op.Collection) + "/" + string(op.RKey)
			curLocalCID := next.Records[k]
			if curLocalCID != op.Prev {
				// Oplog gap: fall back to full STAR snapshot.
				gapDetected = true
				break
			}

			next.LtHash.ApplyOp(RepoOp{
				Collection: op.Collection,
				RKey:       op.RKey,
				Prev:       op.Prev,
				CID:        op.CID,
			})
			if op.CID == "" {
				delete(next.Records, k)
			} else {
				next.Records[k] = op.CID
			}

			if existing, ok := byKey[k]; ok {
				existing.cid = op.CID
				existing.rawCBOR = op.RawCBOR
			} else {
				byKey[k] = &collapsedOp{
					collection: op.Collection,
					rkey:       op.RKey,
					prevCID:    op.Prev,
					cid:        op.CID,
					rawCBOR:    op.RawCBOR,
				}
				keyOrder = append(keyOrder, k)
			}
		}
		if gapDetected {
			break
		}

		if page.Cursor == "" {
			break
		}
		cursor = page.Cursor
	}

	if gapDetected || !hasCommit || !next.LtHash.Matches(lastCommit) {
		return r.syncRepoFull(ctx, space, repo, prev)
	}

	next.Rev = lastCommit.Rev
	var events []SyncEvent
	for _, k := range keyOrder {
		op := byKey[k]
		// Filter net no-ops (create+delete or update back to identical CID in the same window).
		if op.prevCID == op.cid {
			continue
		}
		if op.cid == "" {
			events = append(events, SyncEvent{
				Collection: op.collection,
				RKey:       op.rkey,
				PrevCID:    op.prevCID,
				Deleted:    true,
			})
			continue
		}
		rawCBOR := op.rawCBOR
		if rawCBOR == nil {
			// Value omitted on live record; fetch and verify via GetRecord.
			rec, err := r.GetRecord(ctx, space, repo, op.collection, op.rkey)
			if err != nil {
				if isRecordNotFoundXRPC(err) {
					return r.syncRepoFull(ctx, space, repo, prev)
				}
				return nil, nil, err
			}
			if rec.CID.String() != op.cid {
				return r.syncRepoFull(ctx, space, repo, prev)
			}
			rawCBOR = rec.RawCBOR
		}
		events = append(events, SyncEvent{
			Collection: op.collection,
			RKey:       op.rkey,
			PrevCID:    op.prevCID,
			CID:        op.cid,
			RawCBOR:    rawCBOR,
		})
	}

	return next, events, nil
}

func (r *Reader) syncRepoFull(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, prev *RepoSyncState) (*RepoSyncState, []SyncEvent, error) {
	commit, lt, recs, err := r.GetRepo(ctx, space, repo)
	if err != nil {
		if isRepoNotFoundXRPC(err) {
			return emptySyncState(prev), deletedAllEvents(prev), nil
		}
		return nil, nil, err
	}
	if prev != nil && prev.Rev != "" && string(commit.Rev) < string(prev.Rev) {
		return nil, nil, fmt.Errorf("%w: snapshot rev rollback %q < %q", ErrContentIntegrity, commit.Rev, prev.Rev)
	}

	next := &RepoSyncState{
		Rev:     commit.Rev,
		LtHash:  lt,
		Records: make(map[string]string, len(recs)),
	}

	var events []SyncEvent
	for _, rec := range recs {
		k := string(rec.Collection) + "/" + string(rec.RKey)
		cidStr := rec.CID.String()
		next.Records[k] = cidStr
		var prevCID string
		if prev != nil {
			prevCID = prev.Records[k]
		}
		if prevCID != cidStr {
			events = append(events, SyncEvent{
				Collection: rec.Collection,
				RKey:       rec.RKey,
				PrevCID:    prevCID,
				CID:        cidStr,
				RawCBOR:    rec.RawCBOR,
			})
		}
	}

	if prev != nil {
		for k, oldCID := range prev.Records {
			if _, stillPresent := next.Records[k]; !stillPresent {
				coll, rk, err := parseRepoStarKey([]byte(k))
				if err == nil {
					events = append(events, SyncEvent{
						Collection: coll,
						RKey:       rk,
						PrevCID:    oldCID,
						Deleted:    true,
					})
				}
			}
		}
	}

	return next, events, nil
}

func emptySyncState(prev *RepoSyncState) *RepoSyncState {
	var rev atmos.TID
	if prev != nil {
		rev = prev.Rev
	}
	return &RepoSyncState{
		Rev:     rev,
		LtHash:  NewLtHash(),
		Records: make(map[string]string),
	}
}

func deletedAllEvents(prev *RepoSyncState) []SyncEvent {
	if prev == nil || len(prev.Records) == 0 {
		return nil
	}
	events := make([]SyncEvent, 0, len(prev.Records))
	for k, oldCID := range prev.Records {
		coll, rk, err := parseRepoStarKey([]byte(k))
		if err == nil {
			events = append(events, SyncEvent{
				Collection: coll,
				RKey:       rk,
				PrevCID:    oldCID,
				Deleted:    true,
			})
		}
	}
	return events
}

func isRepoNotFoundXRPC(err error) bool {
	xe, ok := errors.AsType[*xrpc.Error](err)
	return ok && xe.Name == "RepoNotFound"
}

func isRecordNotFoundXRPC(err error) bool {
	xe, ok := errors.AsType[*xrpc.Error](err)
	return ok && xe.Name == "RecordNotFound"
}

// VerifyRecordCBORBytes checks canonical ATProto CBOR and returns its CIDv1.
func VerifyRecordCBORBytes(rawCBOR []byte) (cbor.CID, error) {
	if err := cbor.ValidateATProtoRecord(rawCBOR); err != nil {
		return cbor.CID{}, fmt.Errorf("%w: %w", ErrContentIntegrity, err)
	}
	return cbor.ComputeCID(cbor.CodecDagCBOR, rawCBOR), nil
}
