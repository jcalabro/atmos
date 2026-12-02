package space

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/identity"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
)

const (
	defaultReaderMaxResponseBody = 64 << 20 // 64 MiB for listRepoOps with inlined records
	writerCursorMaxAge           = 72 * time.Hour
)

// DelegationSource mints a single-use delegation token for reading space.
type DelegationSource func(ctx context.Context, space atmos.SpaceRef) (string, error)

// NotifyConfig configures optional push-notification registration during
// authorizeSpaceSync.
type NotifyConfig struct {
	Endpoint string
	Token    string
}

// ReaderOption configures a Space Reader.
type ReaderOption func(*Reader)

// WithClientAttestation configures an OAuth confidential client attestation
// signer used during authorizeSpaceSync.
func WithClientAttestation(clientID, kid string, key crypto.PrivateKey) ReaderOption {
	return func(r *Reader) {
		r.clientID = clientID
		r.clientKid = kid
		r.clientKey = key
	}
}

// WithDelegationSource sets the callback that obtains single-use delegation
// tokens for spaces requiring user-level authorization.
func WithDelegationSource(fn DelegationSource) ReaderOption {
	return func(r *Reader) {
		r.delegation = fn
	}
}

// WithNotifyRegistration attaches notification endpoint registration to
// authorizeSpaceSync calls.
func WithNotifyRegistration(cfg NotifyConfig) ReaderOption {
	return func(r *Reader) {
		r.notify = &cfg
	}
}

// WithAllowLoopbackForTests permits HTTP and loopback/private IP connections.
// Intended strictly for tests against local httptest servers.
func WithAllowLoopbackForTests() ReaderOption {
	return func(r *Reader) {
		r.allowLoopback = true
	}
}

// WithMaxResponseBody sets the JSON response size cap on remote PDS clients.
func WithMaxResponseBody(n int64) ReaderOption {
	return func(r *Reader) {
		if n > 0 {
			r.maxResponseBody = n
		}
	}
}

// VerifiedRecord is a space record whose Atproto-Space-Record MAC and
// canonical ATProto CBOR CID have been cryptographically verified.
type VerifiedRecord struct {
	URI     atmos.ATURI
	CID     cbor.CID
	RawJSON json.RawMessage
	RawCBOR []byte
}

// ListRepoOpsResult holds a verified page from com.atproto.space.listRepoOps.
type ListRepoOpsResult struct {
	Commit Commit
	Ops    []VerifiedOpEntry
	Cursor string
}

// VerifiedOpEntry is a single oplog entry whose inlined value (when present)
// has been verified against its CID.
type VerifiedOpEntry struct {
	Rev        atmos.TID
	Collection atmos.NSID
	RKey       atmos.RecordKey
	Prev       string
	CID        string
	RawJSON    json.RawMessage
	RawCBOR    []byte
}

type cachedCredential struct {
	jwt        string
	key        *crypto.P256PrivateKey
	issuedAt   time.Time
	expiry     time.Time
	mu         sync.RWMutex
	popHeaders map[atmos.DID]CredentialRequestHeaders
}

func (c *cachedCredential) needsRefresh(now time.Time) bool {
	ttl := c.expiry.Sub(c.issuedAt)
	lead := min(ttl/2, 60*time.Second)
	return !now.Add(lead).Before(c.expiry)
}

func (c *cachedCredential) headersFor(audience atmos.DID) (CredentialRequestHeaders, error) {
	c.mu.RLock()
	hdrs, ok := c.popHeaders[audience]
	c.mu.RUnlock()
	if ok {
		return hdrs, nil
	}
	hdrs, err := SignCredentialRequest(c.jwt, audience, c.key)
	if err != nil {
		return CredentialRequestHeaders{}, err
	}
	c.mu.Lock()
	if c.popHeaders == nil {
		c.popHeaders = make(map[atmos.DID]CredentialRequestHeaders)
	}
	c.popHeaders[audience] = hdrs
	c.mu.Unlock()
	return hdrs, nil
}

type credFlight struct {
	done chan struct{}
	cred *cachedCredential
	err  error
}

// Reader reads and cryptographically verifies space records, commits, blobs,
// and repositories across remote PDSes using Space Credentials and deniable
// HPKE HMAC-SHA256 MACs. Safe for concurrent use.
type Reader struct {
	dir             *identity.Directory
	clientID        string
	clientKid       string
	clientKey       crypto.PrivateKey
	delegation      DelegationSource
	notify          *NotifyConfig
	allowLoopback   bool
	maxResponseBody int64
	httpClient      *http.Client
	now             func() time.Time

	credsMu sync.RWMutex
	creds   map[atmos.SpaceRef]*cachedCredential

	flightsMu sync.Mutex
	flights   map[atmos.SpaceRef]*credFlight

	clientsMu sync.RWMutex
	clients   map[string]*xrpc.Client
}

// NewReader creates a Space Reader backed by dir.
func NewReader(dir *identity.Directory, opts ...ReaderOption) (*Reader, error) {
	if dir == nil {
		return nil, errors.New("space: identity directory is required")
	}
	r := &Reader{
		dir:             dir,
		maxResponseBody: defaultReaderMaxResponseBody,
		now:             time.Now,
		creds:           make(map[atmos.SpaceRef]*cachedCredential),
		flights:         make(map[atmos.SpaceRef]*credFlight),
		clients:         make(map[string]*xrpc.Client),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	r.httpClient = newSafeHTTPClient(r.allowLoopback, 30*time.Second)
	return r, nil
}

// InvalidateCredential evicts any cached Space Credential for space.
func (r *Reader) InvalidateCredential(space atmos.SpaceRef) {
	r.credsMu.Lock()
	delete(r.creds, space)
	r.credsMu.Unlock()
}

func (r *Reader) xrpcClientForHost(host string) (*xrpc.Client, error) {
	if err := validateEndpointURL(host, r.allowLoopback); err != nil {
		return nil, err
	}
	r.clientsMu.RLock()
	c, ok := r.clients[host]
	r.clientsMu.RUnlock()
	if ok {
		return c, nil
	}
	c = &xrpc.Client{
		Host:            host,
		HTTPClient:      gt.Some(r.httpClient),
		MaxResponseBody: r.maxResponseBody,
	}
	r.clientsMu.Lock()
	if existing, ok := r.clients[host]; ok {
		r.clientsMu.Unlock()
		return existing, nil
	}
	r.clients[host] = c
	r.clientsMu.Unlock()
	return c, nil
}

func (r *Reader) resolvePDSClient(ctx context.Context, did atmos.DID, forceRefresh bool) (*xrpc.Client, *identity.Identity, error) {
	if forceRefresh {
		r.dir.Purge(ctx, did)
	}
	id, err := r.dir.LookupDIDDoc(ctx, did)
	if err != nil {
		return nil, nil, fmt.Errorf("space: resolve DID %s: %w", did, err)
	}
	pds := id.PDSEndpoint()
	if pds == "" {
		return nil, nil, fmt.Errorf("space: DID %s has no #atproto_pds service", did)
	}
	c, err := r.xrpcClientForHost(pds)
	if err != nil {
		return nil, nil, err
	}
	return c, id, nil
}

func (r *Reader) invalidateCredentialIf(space atmos.SpaceRef, stale *cachedCredential) {
	r.credsMu.Lock()
	if r.creds[space] == stale {
		delete(r.creds, space)
	}
	r.credsMu.Unlock()
}

func (r *Reader) getCredential(ctx context.Context, space atmos.SpaceRef, stale *cachedCredential) (*cachedCredential, error) {
	r.credsMu.RLock()
	c := r.creds[space]
	r.credsMu.RUnlock()
	if c != nil && c != stale && !c.needsRefresh(r.now()) {
		return c, nil
	}

	r.flightsMu.Lock()
	if f, ok := r.flights[space]; ok {
		r.flightsMu.Unlock()
		select {
		case <-f.done:
			return f.cred, f.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f := &credFlight{done: make(chan struct{})}
	r.flights[space] = f
	r.flightsMu.Unlock()

	defer func() {
		r.flightsMu.Lock()
		delete(r.flights, space)
		r.flightsMu.Unlock()
		close(f.done)
	}()

	// Detach from the first caller's cancellation so one caller cancelling does
	// not fail other goroutines coalesced onto the same flight.
	mintCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()

	f.cred, f.err = r.mintCredential(mintCtx, space)
	if f.err == nil && f.cred != nil {
		r.credsMu.Lock()
		r.creds[space] = f.cred
		r.credsMu.Unlock()
	}

	return f.cred, f.err
}

func (r *Reader) mintCredential(ctx context.Context, space atmos.SpaceRef) (*cachedCredential, error) {
	if err := space.Validate(); err != nil {
		return nil, err
	}
	spaceDID := space.SpaceDID()
	hostClient, _, err := r.resolvePDSClient(ctx, spaceDID, false)
	if err != nil {
		return nil, err
	}

	// Fresh ephemeral P-256 credentialKey per authorizeSpaceSync call.
	credKey, err := crypto.GenerateP256()
	if err != nil {
		return nil, fmt.Errorf("space: generate ephemeral credential key: %w", err)
	}
	credKeyDID := credKey.PublicKey().DIDKey()

	in := &comatproto.SpaceAuthorizeSpaceSync_Input{
		Space:         string(space),
		CredentialKey: credKeyDID,
	}
	if r.delegation != nil {
		tok, err := r.delegation(ctx, space)
		if err != nil {
			return nil, fmt.Errorf("space: obtain delegation token: %w", err)
		}
		if tok != "" {
			in.DelegationToken = gt.Some(tok)
		}
	}
	if r.clientKey != nil && r.clientID != "" {
		att, err := CreateClientAttestation(r.clientID, spaceDID, r.clientKid, r.clientKey, MaxClientAttestationTTL)
		if err != nil {
			return nil, fmt.Errorf("space: create client attestation: %w", err)
		}
		in.ClientAttestation = gt.Some(att)
	}
	if r.notify != nil && r.notify.Endpoint != "" {
		in.Notify = gt.Some(comatproto.SpaceAuthorizeSpaceSync_Notify{
			Endpoint: r.notify.Endpoint,
			Token:    r.notify.Token,
		})
	}

	out, err := comatproto.SpaceAuthorizeSpaceSync(ctx, hostClient, in)
	if err != nil {
		return nil, err
	}

	claims, err := ParseSpaceCredentialUnverified(out.Credential)
	if err != nil {
		return nil, fmt.Errorf("space: invalid credential returned by space host: %w", err)
	}
	if claims.CredentialKey != credKeyDID {
		return nil, fmt.Errorf("%w: returned credential cnf.kid does not match ephemeral key", ErrInvalidToken)
	}
	if claims.Space != space {
		return nil, fmt.Errorf("%w: returned credential sub %q does not match %q", ErrInvalidToken, claims.Space, space)
	}

	return &cachedCredential{
		jwt:      out.Credential,
		key:      credKey,
		issuedAt: claims.IssuedAt,
		expiry:   claims.Expiry,
	}, nil
}

func isUnauthorizedXRPC(err error) bool {
	xe, ok := errors.AsType[*xrpc.Error](err)
	return ok && xe.StatusCode == http.StatusUnauthorized
}

func (r *Reader) withCredentialRetry(ctx context.Context, space atmos.SpaceRef, audience atmos.DID, fn func(hdrs CredentialRequestHeaders) error) error {
	cred, err := r.getCredential(ctx, space, nil)
	if err != nil {
		return err
	}
	hdrs, err := cred.headersFor(audience)
	if err != nil {
		return err
	}
	err = fn(hdrs)
	if err == nil || !isUnauthorizedXRPC(err) {
		return err
	}
	// Single transparent re-auth retry on 401; only evict if still the failed credential.
	r.invalidateCredentialIf(space, cred)
	cred2, err2 := r.getCredential(ctx, space, cred)
	if err2 != nil {
		return err2
	}
	hdrs2, err2 := cred2.headersFor(audience)
	if err2 != nil {
		return err2
	}
	return fn(hdrs2)
}

type macAttemptState struct {
	mu       sync.Mutex
	keyShare string
	secret   [32]byte
}

func (m *macAttemptState) set(ks string, sec [32]byte) {
	m.mu.Lock()
	m.keyShare = ks
	m.secret = sec
	m.mu.Unlock()
}

func (m *macAttemptState) get() (string, [32]byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.keyShare, m.secret
}

// GetRecord fetches a record from repo's PDS, verifying both the deniable
// Atproto-Space-Record MAC and that the record's canonical ATProto CBOR hashes
// to the authenticated CID.
func (r *Reader) GetRecord(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, collection atmos.NSID, rkey atmos.RecordKey) (*VerifiedRecord, error) {
	expectedURI, err := space.RecordURI(repo, collection, rkey)
	if err != nil {
		return nil, err
	}
	pdsClient, id, err := r.resolvePDSClient(ctx, repo, false)
	if err != nil {
		return nil, err
	}
	kemPub, err := id.KEMKey()
	if err != nil {
		return nil, err
	}

	var out *comatproto.SpaceGetRecord_Output
	var respHdrs http.Header
	macState := &macAttemptState{}

	err = r.withCredentialRetry(ctx, space, repo, func(pop CredentialRequestHeaders) error {
		callCtx := xrpc.WithResponseHeaders(ctx, &respHdrs)
		callCtx = xrpc.WithRequestHook(callCtx, func(req *http.Request) error {
			req.Header.Del("Atproto-Proxy")
			req.Header.Del("Atproto-Accept-Labelers")
			pop.Apply(req.Header)
			ks, sec, err := EncapsulateMACKey(kemPub)
			if err != nil {
				return err
			}
			accept, err := FormatMACRequest(RecordMACProfile, ks)
			if err != nil {
				return err
			}
			req.Header.Set(HeaderAcceptSignature, accept)
			macState.set(ks, sec)
			return nil
		})
		var callErr error
		out, callErr = comatproto.SpaceGetRecord(callCtx, pdsClient, string(collection), string(repo), string(rkey), string(space))
		return callErr
	})
	if err != nil {
		return nil, err
	}

	if out.URI != string(expectedURI) {
		return nil, fmt.Errorf("%w: response URI %q does not match requested %q", ErrContentIntegrity, out.URI, expectedURI)
	}
	recCID, err := cbor.ParseCIDString(out.CID)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid response CID %q: %w", ErrContentIntegrity, out.CID, err)
	}
	rawCBOR, err := jsonToCanonicalCBOR(out.Value)
	if err != nil {
		return nil, fmt.Errorf("%w: convert record JSON to canonical CBOR: %w", ErrContentIntegrity, err)
	}
	ks, sec := macState.get()
	if err := VerifyRecordMAC(respHdrs, expectedURI, recCID, rawCBOR, ks, sec); err != nil {
		return nil, err
	}

	return &VerifiedRecord{
		URI:     expectedURI,
		CID:     recCID,
		RawJSON: out.Value,
		RawCBOR: rawCBOR,
	}, nil
}

// GetRecordInto calls GetRecord and JSON-unmarshals the verified record into dst.
func (r *Reader) GetRecordInto(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, collection atmos.NSID, rkey atmos.RecordKey, dst any) (*VerifiedRecord, error) {
	rec, err := r.GetRecord(ctx, space, repo, collection, rkey)
	if err != nil {
		return nil, err
	}
	if dst != nil {
		if err := json.Unmarshal(rec.RawJSON, dst); err != nil {
			return nil, fmt.Errorf("space: decode record into %T: %w", dst, err)
		}
	}
	return rec, nil
}

// ListRecords lists records from repo's space repository on its PDS.
func (r *Reader) ListRecords(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, collection atmos.NSID, limit int64, cursor string, excludeValues bool) (*comatproto.SpaceListRecords_Output, error) {
	pdsClient, _, err := r.resolvePDSClient(ctx, repo, false)
	if err != nil {
		return nil, err
	}
	var out *comatproto.SpaceListRecords_Output
	err = r.withCredentialRetry(ctx, space, repo, func(pop CredentialRequestHeaders) error {
		callCtx := xrpc.WithRequestHook(ctx, func(req *http.Request) error {
			req.Header.Del("Atproto-Proxy")
			req.Header.Del("Atproto-Accept-Labelers")
			pop.Apply(req.Header)
			return nil
		})
		var callErr error
		out, callErr = comatproto.SpaceListRecords(callCtx, pdsClient, string(collection), cursor, excludeValues, limit, string(repo), string(space))
		return callErr
	})
	return out, err
}

// GetLatestCommit fetches and MAC-verifies the latest commit of repo in space.
func (r *Reader) GetLatestCommit(ctx context.Context, space atmos.SpaceRef, repo atmos.DID) (Commit, error) {
	pdsClient, id, err := r.resolvePDSClient(ctx, repo, false)
	if err != nil {
		return Commit{}, err
	}
	kemPub, err := id.KEMKey()
	if err != nil {
		return Commit{}, err
	}

	var out *comatproto.SpaceGetLatestCommit_Output
	var respHdrs http.Header
	macState := &macAttemptState{}

	err = r.withCredentialRetry(ctx, space, repo, func(pop CredentialRequestHeaders) error {
		callCtx := xrpc.WithResponseHeaders(ctx, &respHdrs)
		callCtx = xrpc.WithRequestHook(callCtx, func(req *http.Request) error {
			req.Header.Del("Atproto-Proxy")
			req.Header.Del("Atproto-Accept-Labelers")
			pop.Apply(req.Header)
			ks, sec, err := EncapsulateMACKey(kemPub)
			if err != nil {
				return err
			}
			accept, err := FormatMACRequest(CommitMACProfile, ks)
			if err != nil {
				return err
			}
			req.Header.Set(HeaderAcceptSignature, accept)
			macState.set(ks, sec)
			return nil
		})
		var callErr error
		out, callErr = comatproto.SpaceGetLatestCommit(callCtx, pdsClient, string(repo), string(space))
		return callErr
	})
	if err != nil {
		return Commit{}, err
	}

	commit, err := decodeAPICommit(out.Commit)
	if err != nil {
		return Commit{}, err
	}
	if err := ValidateCommitTarget(commit, space, repo); err != nil {
		return Commit{}, err
	}
	ks, sec := macState.get()
	if err := VerifyCommitMAC(respHdrs, commit, ks, sec); err != nil {
		return Commit{}, err
	}
	return commit, nil
}

// GetRepoStream streams a full repository snapshot (atproto-space-repo STAR),
// verifying both the Atproto-Space-Commit MAC and the recomputed LtHash digest.
func (r *Reader) GetRepoStream(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, fn func(RepoStarRecord) error) (Commit, *LtHash, error) {
	pdsClient, id, err := r.resolvePDSClient(ctx, repo, false)
	if err != nil {
		return Commit{}, nil, err
	}
	kemPub, err := id.KEMKey()
	if err != nil {
		return Commit{}, nil, err
	}

	var stream io.ReadCloser
	var respHdrs http.Header
	macState := &macAttemptState{}

	err = r.withCredentialRetry(ctx, space, repo, func(pop CredentialRequestHeaders) error {
		callCtx := xrpc.WithRequestHook(ctx, func(req *http.Request) error {
			req.Header.Del("Atproto-Proxy")
			req.Header.Del("Atproto-Accept-Labelers")
			pop.Apply(req.Header)
			ks, sec, err := EncapsulateMACKey(kemPub)
			if err != nil {
				return err
			}
			accept, err := FormatMACRequest(CommitMACProfile, ks)
			if err != nil {
				return err
			}
			req.Header.Set(HeaderAcceptSignature, accept)
			macState.set(ks, sec)
			return nil
		})
		var callErr error
		stream, respHdrs, callErr = pdsClient.QueryStreamWithHeaders(callCtx, "com.atproto.space.getRepo", map[string]any{
			"space": string(space),
			"repo":  string(repo),
		})
		return callErr
	})
	if err != nil {
		return Commit{}, nil, err
	}
	defer func() { _ = stream.Close() }()

	ks, sec := macState.get()
	hdrCommit, err := VerifyCommitHeaderMAC(respHdrs, space, repo, ks, sec)
	if err != nil {
		return Commit{}, nil, err
	}

	starCommit, lt, err := ReadRepoStar(stream, fn)
	if err != nil {
		return Commit{}, nil, err
	}
	if starCommit != hdrCommit {
		return Commit{}, nil, fmt.Errorf("%w: STAR metadata commit does not match authenticated MAC header", ErrContentIntegrity)
	}
	return starCommit, lt, nil
}

// GetRepo downloads and verifies a complete space repository snapshot.
func (r *Reader) GetRepo(ctx context.Context, space atmos.SpaceRef, repo atmos.DID) (Commit, *LtHash, []RepoStarRecord, error) {
	var records []RepoStarRecord
	commit, lt, err := r.GetRepoStream(ctx, space, repo, func(rec RepoStarRecord) error {
		records = append(records, rec)
		return nil
	})
	if err != nil {
		return Commit{}, nil, nil, err
	}
	return commit, lt, records, nil
}

// ListRepoOps fetches one page of space repository oplog entries, verifying
// the Atproto-Space-Commit MAC and every inlined record value against its CID.
func (r *Reader) ListRepoOps(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, since string, limit int64, cursor string, excludeValues bool) (*ListRepoOpsResult, error) {
	pdsClient, id, err := r.resolvePDSClient(ctx, repo, false)
	if err != nil {
		return nil, err
	}
	kemPub, err := id.KEMKey()
	if err != nil {
		return nil, err
	}

	var out *comatproto.SpaceListRepoOps_Output
	var respHdrs http.Header
	macState := &macAttemptState{}

	err = r.withCredentialRetry(ctx, space, repo, func(pop CredentialRequestHeaders) error {
		callCtx := xrpc.WithResponseHeaders(ctx, &respHdrs)
		callCtx = xrpc.WithRequestHook(callCtx, func(req *http.Request) error {
			req.Header.Del("Atproto-Proxy")
			req.Header.Del("Atproto-Accept-Labelers")
			pop.Apply(req.Header)
			ks, sec, err := EncapsulateMACKey(kemPub)
			if err != nil {
				return err
			}
			accept, err := FormatMACRequest(CommitMACProfile, ks)
			if err != nil {
				return err
			}
			req.Header.Set(HeaderAcceptSignature, accept)
			macState.set(ks, sec)
			return nil
		})
		var callErr error
		out, callErr = comatproto.SpaceListRepoOps(callCtx, pdsClient, cursor, excludeValues, limit, string(repo), since, string(space))
		return callErr
	})
	if err != nil {
		return nil, err
	}

	commit, err := decodeAPICommit(out.Commit)
	if err != nil {
		return nil, err
	}
	if err := ValidateCommitTarget(commit, space, repo); err != nil {
		return nil, err
	}
	ks, sec := macState.get()
	if err := VerifyCommitMAC(respHdrs, commit, ks, sec); err != nil {
		return nil, err
	}

	ops := make([]VerifiedOpEntry, len(out.Ops))
	for i, op := range out.Ops {
		rev, err := atmos.ParseTID(op.Rev)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid op rev %q: %w", ErrContentIntegrity, op.Rev, err)
		}
		coll, err := atmos.ParseNSID(op.Collection)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid op collection %q: %w", ErrContentIntegrity, op.Collection, err)
		}
		rk, err := atmos.ParseRecordKey(op.Rkey)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid op rkey %q: %w", ErrContentIntegrity, op.Rkey, err)
		}
		cidStr := op.CID.ValOr("")
		var rawCBOR []byte
		if len(op.Value) > 0 && string(bytes.TrimSpace(op.Value)) != "null" {
			if cidStr == "" {
				return nil, fmt.Errorf("%w: op has value without cid", ErrContentIntegrity)
			}
			wantCID, err := cbor.ParseCIDString(cidStr)
			if err != nil || wantCID.Codec() != cbor.CodecDagCBOR {
				return nil, fmt.Errorf("%w: invalid op cid %q", ErrContentIntegrity, cidStr)
			}
			rawCBOR, err = jsonToCanonicalCBOR(op.Value)
			if err != nil {
				return nil, fmt.Errorf("%w: convert op value to CBOR: %w", ErrContentIntegrity, err)
			}
			if err := cbor.ValidateATProtoRecord(rawCBOR); err != nil {
				return nil, fmt.Errorf("%w: invalid op value CBOR: %w", ErrContentIntegrity, err)
			}
			computed := cbor.ComputeCID(cbor.CodecDagCBOR, rawCBOR)
			if !computed.Equal(wantCID) {
				return nil, fmt.Errorf("%w: op value CID %s does not match %s", ErrContentIntegrity, computed, wantCID)
			}
		}
		ops[i] = VerifiedOpEntry{
			Rev:        rev,
			Collection: coll,
			RKey:       rk,
			Prev:       op.Prev.ValOr(""),
			CID:        cidStr,
			RawJSON:    op.Value,
			RawCBOR:    rawCBOR,
		}
	}

	return &ListRepoOpsResult{
		Commit: commit,
		Ops:    ops,
		Cursor: out.Cursor.ValOr(""),
	}, nil
}

// GetBlob fetches a blob from repo's space repository and verifies that cidStr
// is a CIDv1 raw (0x55) SHA-256 CID matching SHA-256 of the downloaded bytes.
func (r *Reader) GetBlob(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, cidStr string) ([]byte, error) {
	cid, err := cbor.ParseCIDString(cidStr)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid blob CID %q: %w", ErrContentIntegrity, cidStr, err)
	}
	if cid.Codec() != cbor.CodecRaw {
		return nil, fmt.Errorf("%w: blob CID must use raw codec (0x55)", ErrContentIntegrity)
	}
	pdsClient, _, err := r.resolvePDSClient(ctx, repo, false)
	if err != nil {
		return nil, err
	}

	var data []byte
	err = r.withCredentialRetry(ctx, space, repo, func(pop CredentialRequestHeaders) error {
		callCtx := xrpc.WithRequestHook(ctx, func(req *http.Request) error {
			req.Header.Del("Atproto-Proxy")
			req.Header.Del("Atproto-Accept-Labelers")
			pop.Apply(req.Header)
			return nil
		})
		var callErr error
		data, callErr = comatproto.SpaceGetBlob(callCtx, pdsClient, cidStr, string(repo), string(space))
		return callErr
	})
	if err != nil {
		return nil, err
	}

	sum := sha256.Sum256(data)
	if sum != cid.Hash() {
		return nil, fmt.Errorf("%w: blob SHA-256 does not match CID %s", ErrContentIntegrity, cidStr)
	}
	return data, nil
}

// ListBlobs lists blob CIDs referenced by repo's space repository.
func (r *Reader) ListBlobs(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, limit int64, cursor string) (*comatproto.SpaceListBlobs_Output, error) {
	pdsClient, _, err := r.resolvePDSClient(ctx, repo, false)
	if err != nil {
		return nil, err
	}
	var out *comatproto.SpaceListBlobs_Output
	err = r.withCredentialRetry(ctx, space, repo, func(pop CredentialRequestHeaders) error {
		callCtx := xrpc.WithRequestHook(ctx, func(req *http.Request) error {
			req.Header.Del("Atproto-Proxy")
			req.Header.Del("Atproto-Accept-Labelers")
			pop.Apply(req.Header)
			return nil
		})
		var callErr error
		out, callErr = comatproto.SpaceListBlobs(callCtx, pdsClient, cursor, limit, string(repo), string(space))
		return callErr
	})
	return out, err
}

// ListWriters lists writers in space from the Space Host. If lastSyncAt is
// non-zero and older than 72 hours, cursor is discarded automatically per the
// 72h removed-writer GC window so removals are not missed.
func (r *Reader) ListWriters(ctx context.Context, space atmos.SpaceRef, limit int64, cursor string, lastSyncAt time.Time) (*comatproto.SpaceListWriters_Output, error) {
	if err := space.Validate(); err != nil {
		return nil, err
	}
	if !lastSyncAt.IsZero() && r.now().Sub(lastSyncAt) > writerCursorMaxAge {
		cursor = ""
	}
	spaceDID := space.SpaceDID()
	hostClient, _, err := r.resolvePDSClient(ctx, spaceDID, false)
	if err != nil {
		return nil, err
	}
	var out *comatproto.SpaceListWriters_Output
	err = r.withCredentialRetry(ctx, space, spaceDID, func(pop CredentialRequestHeaders) error {
		callCtx := xrpc.WithRequestHook(ctx, func(req *http.Request) error {
			req.Header.Del("Atproto-Proxy")
			req.Header.Del("Atproto-Accept-Labelers")
			pop.Apply(req.Header)
			return nil
		})
		var callErr error
		out, callErr = comatproto.SpaceListWriters(callCtx, hostClient, cursor, limit, string(space))
		return callErr
	})
	return out, err
}

func decodeAPICommit(c comatproto.SpaceDefs_Commit) (Commit, error) {
	if len(c.Data) != 32 {
		return Commit{}, fmt.Errorf("%w: commit data must be 32 bytes, got %d", ErrContentIntegrity, len(c.Data))
	}
	repo, err := atmos.ParseDID(c.Repo)
	if err != nil {
		return Commit{}, fmt.Errorf("%w: invalid commit repo: %w", ErrContentIntegrity, err)
	}
	sp, err := atmos.ParseSpaceRef(c.Space)
	if err != nil {
		return Commit{}, fmt.Errorf("%w: invalid commit space: %w", ErrContentIntegrity, err)
	}
	rev, err := atmos.ParseTID(c.Rev)
	if err != nil {
		return Commit{}, fmt.Errorf("%w: invalid commit rev: %w", ErrContentIntegrity, err)
	}
	var digest [32]byte
	copy(digest[:], c.Data)
	return Commit{
		Ver:   c.Ver,
		Repo:  repo,
		Space: sp,
		Rev:   rev,
		Data:  digest,
	}, nil
}

func jsonToCanonicalCBOR(raw json.RawMessage) ([]byte, error) {
	val, err := cbor.FromJSON(raw)
	if err != nil {
		return nil, err
	}
	return cbor.Marshal(val)
}
