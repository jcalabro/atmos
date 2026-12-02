package space

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/star"
)

var spaceStarReadOptions = star.ReadOptions{
	MaxMetaLength:  MaxStarMetaLength,
	MaxKeyLength:   MaxStarKeyLength,
	MaxValueLength: MaxStarValueLength,
}

// RepoStarRecord is a single verified record from an atproto-space-repo STAR archive.
type RepoStarRecord struct {
	Collection atmos.NSID
	RKey       atmos.RecordKey
	CID        cbor.CID
	RawCBOR    []byte
}

// WriteRepoStar encodes a space repository snapshot as an atproto-space-repo
// STAR archive, sorting records in strict lexicographic key order and computing
// the LtHash digest automatically.
func WriteRepoStar(w io.Writer, space atmos.SpaceRef, repo atmos.DID, rev atmos.TID, records []RepoStarRecord) (Commit, error) {
	if err := space.Validate(); err != nil {
		return Commit{}, fmt.Errorf("%w: invalid space: %w", ErrInvalidArchive, err)
	}
	if _, err := atmos.ParseDID(string(repo)); err != nil {
		return Commit{}, fmt.Errorf("%w: invalid repo DID: %w", ErrInvalidArchive, err)
	}
	if _, err := atmos.ParseTID(string(rev)); err != nil {
		return Commit{}, fmt.Errorf("%w: invalid rev TID: %w", ErrInvalidArchive, err)
	}

	type entry struct {
		key []byte
		val []byte
	}
	entries := make([]entry, len(records))
	lt := NewLtHash()
	for i, rec := range records {
		if _, err := atmos.ParseNSID(string(rec.Collection)); err != nil {
			return Commit{}, fmt.Errorf("%w: invalid collection %q: %w", ErrInvalidArchive, rec.Collection, err)
		}
		if _, err := atmos.ParseRecordKey(string(rec.RKey)); err != nil {
			return Commit{}, fmt.Errorf("%w: invalid rkey %q: %w", ErrInvalidArchive, rec.RKey, err)
		}
		if err := cbor.ValidateATProtoRecord(rec.RawCBOR); err != nil {
			return Commit{}, fmt.Errorf("%w: invalid record CBOR at %s/%s: %w", ErrInvalidArchive, rec.Collection, rec.RKey, err)
		}
		cid := cbor.ComputeCID(cbor.CodecDagCBOR, rec.RawCBOR)
		lt.Add(rec.Collection, rec.RKey, cid.String())
		entries[i] = entry{
			key: []byte(string(rec.Collection) + "/" + string(rec.RKey)),
			val: rec.RawCBOR,
		}
	}
	slices.SortFunc(entries, func(a, b entry) int {
		return bytes.Compare(a.key, b.key)
	})
	for i := 1; i < len(entries); i++ {
		if bytes.Equal(entries[i-1].key, entries[i].key) {
			return Commit{}, fmt.Errorf("%w: duplicate record key %q", ErrInvalidArchive, string(entries[i].key))
		}
	}

	digest := lt.Digest()
	metaBytes, err := cbor.Marshal(map[string]any{
		"$type": RepoStarType,
		"ver":   int64(CommitVersion),
		"repo":  string(repo),
		"space": string(space),
		"rev":   string(rev),
		"data":  digest[:],
	})
	if err != nil {
		return Commit{}, err
	}

	sw, err := star.NewWriter(w, metaBytes)
	if err != nil {
		return Commit{}, err
	}
	for _, e := range entries {
		if err := sw.WritePair(e.key, e.val); err != nil {
			return Commit{}, err
		}
	}
	if err := sw.Close(); err != nil {
		return Commit{}, err
	}

	return Commit{
		Ver:   CommitVersion,
		Repo:  repo,
		Space: space,
		Rev:   rev,
		Data:  digest,
	}, nil
}

// ReadRepoStar streams and verifies an atproto-space-repo STAR archive,
// invoking fn for each record and asserting that the recomputed LtHash digest
// matches the archive header at EOF. Callers must not commit streamed records
// until ReadRepoStar returns a nil error.
func ReadRepoStar(r io.Reader, fn func(RepoStarRecord) error) (Commit, *LtHash, error) {
	sr, err := star.Open(r, spaceStarReadOptions)
	if err != nil {
		return Commit{}, nil, fmt.Errorf("%w: %w", ErrInvalidArchive, err)
	}
	commit, err := parseRepoStarMeta(sr.Meta())
	if err != nil {
		return Commit{}, nil, err
	}

	lt := NewLtHash()
	var prevKey []byte
	for pair, err := range sr.Pairs() {
		if err != nil {
			return Commit{}, nil, fmt.Errorf("%w: %w", ErrInvalidArchive, err)
		}
		if prevKey != nil && bytes.Compare(pair.Key, prevKey) <= 0 {
			return Commit{}, nil, fmt.Errorf("%w: duplicate or out-of-order key %q", ErrInvalidArchive, string(pair.Key))
		}
		prevKey = pair.Key

		coll, rkey, err := parseRepoStarKey(pair.Key)
		if err != nil {
			return Commit{}, nil, err
		}
		if err := cbor.ValidateATProtoRecord(pair.Value); err != nil {
			return Commit{}, nil, fmt.Errorf("%w: invalid record CBOR at %s/%s: %w", ErrInvalidArchive, coll, rkey, err)
		}
		cid := cbor.ComputeCID(cbor.CodecDagCBOR, pair.Value)
		lt.Add(coll, rkey, cid.String())

		if fn != nil {
			if err := fn(RepoStarRecord{
				Collection: coll,
				RKey:       rkey,
				CID:        cid,
				RawCBOR:    pair.Value,
			}); err != nil {
				return Commit{}, nil, err
			}
		}
	}

	if !lt.Matches(commit) {
		return Commit{}, nil, fmt.Errorf("%w: LtHash digest mismatch", ErrContentIntegrity)
	}
	return commit, lt, nil
}

// VerifyRepoStar reads and verifies an atproto-space-repo STAR archive,
// returning its Commit, LtHash, and all records only after the full archive
// passes LtHash integrity verification.
func VerifyRepoStar(r io.Reader) (Commit, *LtHash, []RepoStarRecord, error) {
	var records []RepoStarRecord
	commit, lt, err := ReadRepoStar(r, func(rec RepoStarRecord) error {
		records = append(records, rec)
		return nil
	})
	if err != nil {
		return Commit{}, nil, nil, err
	}
	return commit, lt, records, nil
}

func parseRepoStarMeta(m map[string]any) (Commit, error) {
	typ, _ := m["$type"].(string)
	if typ != RepoStarType {
		return Commit{}, fmt.Errorf("%w: expected $type %q, got %q", ErrInvalidArchive, RepoStarType, typ)
	}
	ver, ok := m["ver"].(int64)
	if !ok || ver != CommitVersion {
		return Commit{}, fmt.Errorf("%w: unsupported ver %v", ErrInvalidArchive, m["ver"])
	}
	repoStr, _ := m["repo"].(string)
	repo, err := atmos.ParseDID(repoStr)
	if err != nil {
		return Commit{}, fmt.Errorf("%w: invalid meta repo: %w", ErrInvalidArchive, err)
	}
	spaceStr, _ := m["space"].(string)
	spaceRef, err := atmos.ParseSpaceRef(spaceStr)
	if err != nil {
		return Commit{}, fmt.Errorf("%w: invalid meta space: %w", ErrInvalidArchive, err)
	}
	revStr, _ := m["rev"].(string)
	rev, err := atmos.ParseTID(revStr)
	if err != nil {
		return Commit{}, fmt.Errorf("%w: invalid meta rev: %w", ErrInvalidArchive, err)
	}
	dataBytes, ok := m["data"].([]byte)
	if !ok || len(dataBytes) != 32 {
		return Commit{}, fmt.Errorf("%w: meta data must be 32 bytes", ErrInvalidArchive)
	}
	var digest [32]byte
	copy(digest[:], dataBytes)
	return Commit{
		Ver:   ver,
		Repo:  repo,
		Space: spaceRef,
		Rev:   rev,
		Data:  digest,
	}, nil
}

func parseRepoStarKey(key []byte) (atmos.NSID, atmos.RecordKey, error) {
	s := string(key)
	slash := strings.IndexByte(s, '/')
	if slash <= 0 || slash == len(s)-1 || strings.IndexByte(s[slash+1:], '/') >= 0 {
		return "", "", fmt.Errorf("%w: invalid repo key %q", ErrInvalidArchive, s)
	}
	coll, err := atmos.ParseNSID(s[:slash])
	if err != nil {
		return "", "", fmt.Errorf("%w: invalid collection in key %q: %w", ErrInvalidArchive, s, err)
	}
	rkey, err := atmos.ParseRecordKey(s[slash+1:])
	if err != nil {
		return "", "", fmt.Errorf("%w: invalid rkey in key %q: %w", ErrInvalidArchive, s, err)
	}
	return coll, rkey, nil
}

// SpaceMetaArchive holds a space authority's host-side state exported via
// atproto-space-meta STAR.
type SpaceMetaArchive struct {
	Space       atmos.SpaceRef
	Policy      map[string]any
	PolicyState []PolicyStateEntry
	Writers     []SpaceMetaWriter
}

// PolicyStateEntry is a single policy-specific state entry (e.g.
// "com.atproto.memberspace.member/{didRkey}") in an atproto-space-meta archive.
type PolicyStateEntry struct {
	Key   string
	Value map[string]any
}

// SpaceMetaWriter is a single writer-set entry in an atproto-space-meta archive.
type SpaceMetaWriter struct {
	DID      atmos.DID
	RepoRev  atmos.TID
	Data     [32]byte
	SpaceRev atmos.TID
}

const (
	spaceMetaPolicyKey    = "policy"
	spaceMetaWriterPrefix = "writer/"
)

// WriteSpaceMetaStar encodes archive into the three-section atproto-space-meta
// STAR profile: (1) "policy", (2) sorted policy-state entries, (3) sorted "writer/{did}".
func WriteSpaceMetaStar(w io.Writer, archive *SpaceMetaArchive) error {
	if archive == nil {
		return fmt.Errorf("%w: nil SpaceMetaArchive", ErrInvalidArchive)
	}
	if err := archive.Space.Validate(); err != nil {
		return fmt.Errorf("%w: invalid space: %w", ErrInvalidArchive, err)
	}
	if archive.Policy == nil {
		return fmt.Errorf("%w: missing policy", ErrInvalidArchive)
	}

	metaBytes, err := cbor.Marshal(map[string]any{
		"$type": SpaceMetaStarType,
		"ver":   int64(SpaceMetaVersion),
		"space": string(archive.Space),
	})
	if err != nil {
		return err
	}
	policyBytes, err := cbor.Marshal(archive.Policy)
	if err != nil {
		return fmt.Errorf("%w: encode policy: %w", ErrInvalidArchive, err)
	}

	type kv struct {
		key []byte
		val []byte
	}
	statePairs := make([]kv, len(archive.PolicyState))
	for i, ps := range archive.PolicyState {
		if ps.Key == spaceMetaPolicyKey || strings.HasPrefix(ps.Key, spaceMetaWriterPrefix) {
			return fmt.Errorf("%w: invalid policyState key %q", ErrInvalidArchive, ps.Key)
		}
		b, err := cbor.Marshal(ps.Value)
		if err != nil {
			return fmt.Errorf("%w: encode policyState %q: %w", ErrInvalidArchive, ps.Key, err)
		}
		statePairs[i] = kv{key: []byte(ps.Key), val: b}
	}
	slices.SortFunc(statePairs, func(a, b kv) int { return bytes.Compare(a.key, b.key) })
	for i := 1; i < len(statePairs); i++ {
		if bytes.Equal(statePairs[i-1].key, statePairs[i].key) {
			return fmt.Errorf("%w: duplicate policyState key %q", ErrInvalidArchive, string(statePairs[i].key))
		}
	}

	writerPairs := make([]kv, len(archive.Writers))
	for i, wr := range archive.Writers {
		if _, err := atmos.ParseDID(string(wr.DID)); err != nil {
			return fmt.Errorf("%w: invalid writer DID %q: %w", ErrInvalidArchive, wr.DID, err)
		}
		if _, err := atmos.ParseTID(string(wr.RepoRev)); err != nil {
			return fmt.Errorf("%w: invalid writer repoRev: %w", ErrInvalidArchive, err)
		}
		if _, err := atmos.ParseTID(string(wr.SpaceRev)); err != nil {
			return fmt.Errorf("%w: invalid writer spaceRev: %w", ErrInvalidArchive, err)
		}
		b, err := cbor.Marshal(map[string]any{
			"repoRev":  string(wr.RepoRev),
			"data":     wr.Data[:],
			"spaceRev": string(wr.SpaceRev),
		})
		if err != nil {
			return fmt.Errorf("%w: encode writer %s: %w", ErrInvalidArchive, wr.DID, err)
		}
		writerPairs[i] = kv{key: []byte(spaceMetaWriterPrefix + string(wr.DID)), val: b}
	}
	slices.SortFunc(writerPairs, func(a, b kv) int { return bytes.Compare(a.key, b.key) })
	for i := 1; i < len(writerPairs); i++ {
		if bytes.Equal(writerPairs[i-1].key, writerPairs[i].key) {
			return fmt.Errorf("%w: duplicate writer key %q", ErrInvalidArchive, string(writerPairs[i].key))
		}
	}

	sw, err := star.NewWriter(w, metaBytes)
	if err != nil {
		return err
	}
	if err := sw.WritePair([]byte(spaceMetaPolicyKey), policyBytes); err != nil {
		return err
	}
	for _, p := range statePairs {
		if err := sw.WritePair(p.key, p.val); err != nil {
			return err
		}
	}
	for _, p := range writerPairs {
		if err := sw.WritePair(p.key, p.val); err != nil {
			return err
		}
	}
	return sw.Close()
}

// ReadSpaceMetaStar decodes and validates an atproto-space-meta STAR archive,
// enforcing section order (policy -> policyState -> writers) and strict
// intra-section byte ordering.
func ReadSpaceMetaStar(r io.Reader) (*SpaceMetaArchive, error) {
	sr, err := star.Open(r, spaceStarReadOptions)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidArchive, err)
	}
	meta := sr.Meta()
	typ, _ := meta["$type"].(string)
	if typ != SpaceMetaStarType {
		return nil, fmt.Errorf("%w: expected $type %q, got %q", ErrInvalidArchive, SpaceMetaStarType, typ)
	}
	ver, ok := meta["ver"].(int64)
	if !ok || ver != SpaceMetaVersion {
		return nil, fmt.Errorf("%w: unsupported ver %v", ErrInvalidArchive, meta["ver"])
	}
	spaceStr, _ := meta["space"].(string)
	spaceRef, err := atmos.ParseSpaceRef(spaceStr)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid meta space: %w", ErrInvalidArchive, err)
	}

	const (
		secNone        = 0
		secPolicy      = 1
		secPolicyState = 2
		secWriters     = 3
	)

	out := &SpaceMetaArchive{Space: spaceRef}
	curSection := secNone
	var prevKey []byte

	for pair, err := range sr.Pairs() {
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidArchive, err)
		}
		keyStr := string(pair.Key)
		var keySection int
		switch {
		case keyStr == spaceMetaPolicyKey:
			keySection = secPolicy
		case strings.HasPrefix(keyStr, spaceMetaWriterPrefix):
			keySection = secWriters
		default:
			keySection = secPolicyState
		}

		if keySection != curSection {
			if keySection < curSection {
				return nil, fmt.Errorf("%w: section out of order at key %q", ErrInvalidArchive, keyStr)
			}
			curSection = keySection
			prevKey = nil
		}
		if prevKey != nil && bytes.Compare(pair.Key, prevKey) <= 0 {
			return nil, fmt.Errorf("%w: duplicate or out-of-order key %q", ErrInvalidArchive, keyStr)
		}
		prevKey = pair.Key

		val, err := cbor.Unmarshal(pair.Value)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid CBOR at %q: %w", ErrInvalidArchive, keyStr, err)
		}
		valMap, ok := val.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: value at %q must be a CBOR map", ErrInvalidArchive, keyStr)
		}

		switch keySection {
		case secPolicy:
			out.Policy = valMap
		case secPolicyState:
			out.PolicyState = append(out.PolicyState, PolicyStateEntry{Key: keyStr, Value: valMap})
		case secWriters:
			w, err := parseSpaceMetaWriter(keyStr, valMap)
			if err != nil {
				return nil, err
			}
			out.Writers = append(out.Writers, w)
		}
	}

	if out.Policy == nil {
		return nil, fmt.Errorf("%w: missing required policy entry", ErrInvalidArchive)
	}
	return out, nil
}

func parseSpaceMetaWriter(key string, m map[string]any) (SpaceMetaWriter, error) {
	didStr := strings.TrimPrefix(key, spaceMetaWriterPrefix)
	did, err := atmos.ParseDID(didStr)
	if err != nil {
		return SpaceMetaWriter{}, fmt.Errorf("%w: invalid DID in writer key %q: %w", ErrInvalidArchive, key, err)
	}
	repoRevStr, _ := m["repoRev"].(string)
	repoRev, err := atmos.ParseTID(repoRevStr)
	if err != nil {
		return SpaceMetaWriter{}, fmt.Errorf("%w: invalid writer repoRev at %q: %w", ErrInvalidArchive, key, err)
	}
	spaceRevStr, _ := m["spaceRev"].(string)
	spaceRev, err := atmos.ParseTID(spaceRevStr)
	if err != nil {
		return SpaceMetaWriter{}, fmt.Errorf("%w: invalid writer spaceRev at %q: %w", ErrInvalidArchive, key, err)
	}
	dataBytes, ok := m["data"].([]byte)
	if !ok || len(dataBytes) != 32 {
		return SpaceMetaWriter{}, fmt.Errorf("%w: writer data at %q must be 32 bytes", ErrInvalidArchive, key)
	}
	var digest [32]byte
	copy(digest[:], dataBytes)
	return SpaceMetaWriter{
		DID:      did,
		RepoRev:  repoRev,
		Data:     digest,
		SpaceRev: spaceRev,
	}, nil
}
