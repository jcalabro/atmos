package space

import (
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/identity"
)

const (
	// DelegationTokenTyp is the JWT typ for single-use space delegation tokens.
	DelegationTokenTyp = "atproto-space-delegation+jwt"
	// SpaceCredentialTyp is the JWT typ for key-bound space credentials.
	SpaceCredentialTyp = "atproto-space-credential+jwt"
	// ClientAttestationTyp is the JWT typ for OAuth client attestations.
	ClientAttestationTyp = "atproto-client-attestation+jwt"

	// DefaultClockSkew is the allowed clock tolerance when validating Space JWT timestamps.
	DefaultClockSkew = 5 * time.Second
	// MaxDelegationTTL is the maximum lifetime for delegation tokens.
	MaxDelegationTTL = 60 * time.Second
	// MaxClientAttestationTTL is the maximum lifetime for client attestations.
	MaxClientAttestationTTL = 60 * time.Second
	// DefaultSpaceCredentialTTL is the default lifetime for issued space credentials.
	DefaultSpaceCredentialTTL = 10 * time.Minute
	// MaxSpaceCredentialTTL is the maximum lifetime for issued space credentials.
	MaxSpaceCredentialTTL = 60 * time.Minute

	atprotoKeyFragment = "#atproto"
)

// SpaceHostAudience returns the canonical audience string "{spaceDID}#atproto_pds"
// used by delegation tokens and client attestations targeting a space host.
func SpaceHostAudience(spaceDID atmos.DID) string {
	return string(spaceDID) + "#atproto_pds"
}

// ReplayStore records single-use JWT JTIs until their expiry to prevent replays.
type ReplayStore interface {
	// Consume records key until expiresAt. It returns false if key was already seen.
	Consume(key string, expiresAt time.Time) bool
}

type replayItem struct {
	key       string
	expiresAt time.Time
}

type replayHeap []replayItem

func (h replayHeap) Len() int           { return len(h) }
func (h replayHeap) Less(i, j int) bool { return h[i].expiresAt.Before(h[j].expiresAt) }
func (h replayHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *replayHeap) Push(x any) {
	if item, ok := x.(replayItem); ok {
		*h = append(*h, item)
	}
}
func (h *replayHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// MemoryReplayStore is a concurrency-safe, bounded in-memory ReplayStore with
// O(log n) expired-entry eviction. When at capacity with only unexpired
// entries, Consume fails closed (returns false) rather than evicting live JTIs.
type MemoryReplayStore struct {
	mu         sync.Mutex
	entries    map[string]time.Time
	expHeap    replayHeap
	maxEntries int
	now        func() time.Time
}

// NewMemoryReplayStore creates a MemoryReplayStore capped at maxEntries
// (defaulting to 100,000 if <= 0).
func NewMemoryReplayStore(maxEntries int) *MemoryReplayStore {
	if maxEntries <= 0 {
		maxEntries = 100_000
	}
	return &MemoryReplayStore{
		entries:    make(map[string]time.Time),
		maxEntries: maxEntries,
		now:        time.Now,
	}
}

// Consume marks key as used until expiresAt, returning false on replay or when
// the store is at capacity with unexpired entries.
func (s *MemoryReplayStore) Consume(key string, expiresAt time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now()
	for len(s.expHeap) > 0 && !now.Before(s.expHeap[0].expiresAt) {
		item, _ := heap.Pop(&s.expHeap).(replayItem)
		if cur, ok := s.entries[item.key]; ok && !now.Before(cur) {
			delete(s.entries, item.key)
		}
	}

	if exp, exists := s.entries[key]; exists {
		if now.Before(exp) {
			return false
		}
		delete(s.entries, key)
	}

	if len(s.entries) >= s.maxEntries {
		return false
	}

	s.entries[key] = expiresAt
	heap.Push(&s.expHeap, replayItem{key: key, expiresAt: expiresAt})
	return true
}

// ClientJWKSResolver resolves candidate public signing keys for an OAuth
// client_id (matching kid when non-empty). When forceRefresh is true, any
// cached JWKS should be re-fetched.
type ClientJWKSResolver interface {
	ResolveClientKeys(ctx context.Context, clientID, kid string, forceRefresh bool) ([]crypto.PublicKey, error)
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Typ string `json:"typ"`
	Kid string `json:"kid,omitempty"`
}

type jwtCnf struct {
	Kid string `json:"kid"`
}

type jwtClaims struct {
	Iss string  `json:"iss"`
	Sub string  `json:"sub"`
	Aud string  `json:"aud,omitempty"`
	Cnf *jwtCnf `json:"cnf,omitempty"`
	Iat int64   `json:"iat"`
	Exp int64   `json:"exp"`
	Jti string  `json:"jti"`
}

// rawJWTClaims is used for strict decoding so we can distinguish an omitted
// "aud" from a present/array "aud" and enforce exact JSON types.
type rawJWTClaims struct {
	Iss string           `json:"iss"`
	Sub string           `json:"sub"`
	Aud *json.RawMessage `json:"aud"`
	Cnf *jwtCnf          `json:"cnf"`
	Iat *int64           `json:"iat"`
	Exp *int64           `json:"exp"`
	Jti string           `json:"jti"`
}

// DelegationTokenClaims holds the verified claims of an atproto-space-delegation+jwt.
type DelegationTokenClaims struct {
	Issuer   atmos.DID
	Space    atmos.SpaceRef
	Audience string
	IssuedAt time.Time
	Expiry   time.Time
	JTI      string
}

// SpaceCredentialClaims holds the verified claims of an atproto-space-credential+jwt.
type SpaceCredentialClaims struct {
	Issuer        atmos.DID
	Space         atmos.SpaceRef
	CredentialKey string
	IssuedAt      time.Time
	Expiry        time.Time
	JTI           string
}

// ClientAttestationClaims holds the verified claims of an atproto-client-attestation+jwt.
type ClientAttestationClaims struct {
	ClientID string
	Audience string
	IssuedAt time.Time
	Expiry   time.Time
	JTI      string
	Kid      string
}

// CreateDelegationToken signs a single-use atproto-space-delegation+jwt.
func CreateDelegationToken(userDID atmos.DID, space atmos.SpaceRef, key crypto.PrivateKey, ttl time.Duration) (string, error) {
	if _, err := atmos.ParseDID(string(userDID)); err != nil {
		return "", fmt.Errorf("%w: invalid user DID: %w", ErrInvalidToken, err)
	}
	if err := space.Validate(); err != nil {
		return "", fmt.Errorf("%w: invalid space ref: %w", ErrInvalidToken, err)
	}
	if ttl == 0 {
		ttl = MaxDelegationTTL
	}
	if ttl < time.Second || ttl > MaxDelegationTTL {
		return "", fmt.Errorf("%w: delegation TTL %v out of range [1s, %v]", ErrInvalidToken, ttl, MaxDelegationTTL)
	}
	now := time.Now().Unix()
	jti, err := randomJTI()
	if err != nil {
		return "", err
	}
	return signSpaceJWT(jwtHeader{
		Typ: DelegationTokenTyp,
		Kid: atprotoKeyFragment,
	}, jwtClaims{
		Iss: string(userDID),
		Sub: string(space),
		Aud: SpaceHostAudience(space.SpaceDID()),
		Iat: now,
		Exp: now + int64(ttl.Seconds()),
		Jti: jti,
	}, key)
}

// CreateSpaceCredential signs a key-bound atproto-space-credential+jwt.
// The credential omits aud and binds cnf.kid to the holder's ephemeral P-256 did:key.
func CreateSpaceCredential(space atmos.SpaceRef, credentialKeyDIDKey string, authorityKey crypto.PrivateKey, ttl time.Duration) (string, error) {
	if err := space.Validate(); err != nil {
		return "", fmt.Errorf("%w: invalid space ref: %w", ErrInvalidToken, err)
	}
	if _, err := crypto.ParseP256DIDKey(credentialKeyDIDKey); err != nil {
		return "", fmt.Errorf("%w: cnf.kid must be a P-256 did:key: %w", ErrInvalidToken, err)
	}
	if ttl == 0 {
		ttl = DefaultSpaceCredentialTTL
	}
	if ttl < time.Second || ttl > MaxSpaceCredentialTTL {
		return "", fmt.Errorf("%w: credential TTL %v out of range [1s, %v]", ErrInvalidToken, ttl, MaxSpaceCredentialTTL)
	}
	now := time.Now().Unix()
	jti, err := randomJTI()
	if err != nil {
		return "", err
	}
	return signSpaceJWT(jwtHeader{
		Typ: SpaceCredentialTyp,
		Kid: atprotoKeyFragment,
	}, jwtClaims{
		Iss: string(space.SpaceDID()),
		Sub: string(space),
		Cnf: &jwtCnf{Kid: credentialKeyDIDKey},
		Iat: now,
		Exp: now + int64(ttl.Seconds()),
		Jti: jti,
	}, authorityKey)
}

// CreateClientAttestation signs a single-use atproto-client-attestation+jwt.
func CreateClientAttestation(clientID string, spaceDID atmos.DID, kid string, key crypto.PrivateKey, ttl time.Duration) (string, error) {
	if err := validateClientID(clientID); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	if _, err := atmos.ParseDID(string(spaceDID)); err != nil {
		return "", fmt.Errorf("%w: invalid space DID: %w", ErrInvalidToken, err)
	}
	if ttl == 0 {
		ttl = MaxClientAttestationTTL
	}
	if ttl < time.Second || ttl > MaxClientAttestationTTL {
		return "", fmt.Errorf("%w: client attestation TTL %v out of range [1s, %v]", ErrInvalidToken, ttl, MaxClientAttestationTTL)
	}
	now := time.Now().Unix()
	jti, err := randomJTI()
	if err != nil {
		return "", err
	}
	return signSpaceJWT(jwtHeader{
		Typ: ClientAttestationTyp,
		Kid: kid,
	}, jwtClaims{
		Iss: clientID,
		Sub: clientID,
		Aud: SpaceHostAudience(spaceDID),
		Iat: now,
		Exp: now + int64(ttl.Seconds()),
		Jti: jti,
	}, key)
}

// VerifyDelegationOptions configures VerifyDelegationToken.
type VerifyDelegationOptions struct {
	Directory     *identity.Directory
	ExpectedAud   string
	ExpectedSpace atmos.SpaceRef
	ReplayStore   ReplayStore
	Now           func() time.Time
}

// VerifyDelegationToken verifies an atproto-space-delegation+jwt against the
// issuer's #atproto key (with one DID cache-purge retry on signature mismatch).
func VerifyDelegationToken(ctx context.Context, token string, opts VerifyDelegationOptions) (*DelegationTokenClaims, error) {
	hdr, raw, signingInput, sig, err := parseSpaceJWT(token)
	if err != nil {
		return nil, err
	}
	if hdr.Typ != DelegationTokenTyp {
		return nil, fmt.Errorf("%w: unexpected typ %q", ErrInvalidToken, hdr.Typ)
	}
	if hdr.Kid != atprotoKeyFragment {
		return nil, fmt.Errorf("%w: unexpected kid %q", ErrInvalidToken, hdr.Kid)
	}
	iss, err := atmos.ParseDID(raw.Iss)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid iss: %w", ErrInvalidToken, err)
	}
	spaceRef, err := atmos.ParseSpaceRef(raw.Sub)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid sub: %w", ErrInvalidToken, err)
	}
	if opts.ExpectedSpace != "" && spaceRef != opts.ExpectedSpace {
		return nil, fmt.Errorf("%w: sub %q does not match expected %q", ErrInvalidToken, spaceRef, opts.ExpectedSpace)
	}
	aud, err := decodeRequiredStringAud(raw.Aud)
	if err != nil {
		return nil, err
	}
	expectedAud := opts.ExpectedAud
	if expectedAud == "" {
		expectedAud = SpaceHostAudience(spaceRef.SpaceDID())
	}
	if aud != expectedAud {
		return nil, fmt.Errorf("%w: aud %q does not match expected %q", ErrInvalidToken, aud, expectedAud)
	}
	iat, exp, err := verifyTimestamps(raw.Iat, raw.Exp, MaxDelegationTTL, opts.Now)
	if err != nil {
		return nil, err
	}
	if raw.Jti == "" {
		return nil, fmt.Errorf("%w: missing jti", ErrInvalidToken)
	}
	if err := verifyDIDSignature(ctx, opts.Directory, iss, hdr.Alg, signingInput, sig); err != nil {
		return nil, err
	}
	if opts.ReplayStore != nil {
		if !opts.ReplayStore.Consume("delegation:"+string(iss)+":"+raw.Jti, exp.Add(DefaultClockSkew)) {
			return nil, ErrTokenReplay
		}
	}
	return &DelegationTokenClaims{
		Issuer:   iss,
		Space:    spaceRef,
		Audience: aud,
		IssuedAt: iat,
		Expiry:   exp,
		JTI:      raw.Jti,
	}, nil
}

// VerifyCredentialOptions configures VerifySpaceCredential.
type VerifyCredentialOptions struct {
	Directory     *identity.Directory
	ExpectedSpace atmos.SpaceRef
	Now           func() time.Time
}

// VerifySpaceCredential verifies an atproto-space-credential+jwt against the
// space authority's #atproto key (with one DID cache-purge retry on mismatch).
func VerifySpaceCredential(ctx context.Context, token string, opts VerifyCredentialOptions) (*SpaceCredentialClaims, error) {
	hdr, raw, signingInput, sig, err := parseSpaceJWT(token)
	if err != nil {
		return nil, err
	}
	if hdr.Typ != SpaceCredentialTyp {
		return nil, fmt.Errorf("%w: unexpected typ %q", ErrInvalidToken, hdr.Typ)
	}
	if hdr.Kid != atprotoKeyFragment {
		return nil, fmt.Errorf("%w: unexpected kid %q", ErrInvalidToken, hdr.Kid)
	}
	if raw.Aud != nil {
		return nil, fmt.Errorf("%w: space credential must not contain aud", ErrInvalidToken)
	}
	iss, err := atmos.ParseDID(raw.Iss)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid iss: %w", ErrInvalidToken, err)
	}
	spaceRef, err := atmos.ParseSpaceRef(raw.Sub)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid sub: %w", ErrInvalidToken, err)
	}
	if iss != spaceRef.SpaceDID() {
		return nil, fmt.Errorf("%w: iss %q does not match space authority %q", ErrInvalidToken, iss, spaceRef.SpaceDID())
	}
	if opts.ExpectedSpace != "" && spaceRef != opts.ExpectedSpace {
		return nil, fmt.Errorf("%w: sub %q does not match expected %q", ErrInvalidToken, spaceRef, opts.ExpectedSpace)
	}
	if raw.Cnf == nil || raw.Cnf.Kid == "" {
		return nil, fmt.Errorf("%w: missing cnf.kid", ErrInvalidToken)
	}
	if _, err := crypto.ParseP256DIDKey(raw.Cnf.Kid); err != nil {
		return nil, fmt.Errorf("%w: invalid cnf.kid: %w", ErrInvalidToken, err)
	}
	iat, exp, err := verifyTimestamps(raw.Iat, raw.Exp, MaxSpaceCredentialTTL, opts.Now)
	if err != nil {
		return nil, err
	}
	if raw.Jti == "" {
		return nil, fmt.Errorf("%w: missing jti", ErrInvalidToken)
	}
	if err := verifyDIDSignature(ctx, opts.Directory, iss, hdr.Alg, signingInput, sig); err != nil {
		return nil, err
	}
	return &SpaceCredentialClaims{
		Issuer:        iss,
		Space:         spaceRef,
		CredentialKey: raw.Cnf.Kid,
		IssuedAt:      iat,
		Expiry:        exp,
		JTI:           raw.Jti,
	}, nil
}

// ParseSpaceCredentialUnverified parses claims of an atproto-space-credential+jwt
// without verifying its signature. Useful for clients inspecting exp and cnf.kid
// of a credential returned by authorizeSpaceSync.
func ParseSpaceCredentialUnverified(token string) (*SpaceCredentialClaims, error) {
	hdr, raw, _, _, err := parseSpaceJWT(token)
	if err != nil {
		return nil, err
	}
	if hdr.Typ != SpaceCredentialTyp {
		return nil, fmt.Errorf("%w: unexpected typ %q", ErrInvalidToken, hdr.Typ)
	}
	if raw.Aud != nil {
		return nil, fmt.Errorf("%w: space credential must not contain aud", ErrInvalidToken)
	}
	iss, err := atmos.ParseDID(raw.Iss)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid iss: %w", ErrInvalidToken, err)
	}
	spaceRef, err := atmos.ParseSpaceRef(raw.Sub)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid sub: %w", ErrInvalidToken, err)
	}
	if iss != spaceRef.SpaceDID() {
		return nil, fmt.Errorf("%w: iss %q does not match space authority %q", ErrInvalidToken, iss, spaceRef.SpaceDID())
	}
	if raw.Cnf == nil || raw.Cnf.Kid == "" {
		return nil, fmt.Errorf("%w: missing cnf.kid", ErrInvalidToken)
	}
	if _, err := crypto.ParseP256DIDKey(raw.Cnf.Kid); err != nil {
		return nil, fmt.Errorf("%w: invalid cnf.kid: %w", ErrInvalidToken, err)
	}
	if raw.Iat == nil || raw.Exp == nil || *raw.Exp <= *raw.Iat {
		return nil, fmt.Errorf("%w: invalid iat/exp", ErrInvalidToken)
	}
	if raw.Jti == "" {
		return nil, fmt.Errorf("%w: missing jti", ErrInvalidToken)
	}
	return &SpaceCredentialClaims{
		Issuer:        iss,
		Space:         spaceRef,
		CredentialKey: raw.Cnf.Kid,
		IssuedAt:      time.Unix(*raw.Iat, 0),
		Expiry:        time.Unix(*raw.Exp, 0),
		JTI:           raw.Jti,
	}, nil
}

// VerifyClientAttestationOptions configures VerifyClientAttestation.
type VerifyClientAttestationOptions struct {
	JWKS        ClientJWKSResolver
	ExpectedAud string
	ReplayStore ReplayStore
	Now         func() time.Time
}

// VerifyClientAttestation verifies an atproto-client-attestation+jwt against
// the OAuth client's JWKS (with one forced refresh retry on signature mismatch).
func VerifyClientAttestation(ctx context.Context, token string, opts VerifyClientAttestationOptions) (*ClientAttestationClaims, error) {
	if opts.JWKS == nil {
		return nil, fmt.Errorf("%w: nil JWKS resolver", ErrInvalidToken)
	}
	hdr, raw, signingInput, sig, err := parseSpaceJWT(token)
	if err != nil {
		return nil, err
	}
	if hdr.Typ != ClientAttestationTyp {
		return nil, fmt.Errorf("%w: unexpected typ %q", ErrInvalidToken, hdr.Typ)
	}
	if raw.Iss == "" || raw.Iss != raw.Sub {
		return nil, fmt.Errorf("%w: client attestation iss and sub must both be client_id", ErrInvalidToken)
	}
	if err := validateClientID(raw.Iss); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	aud, err := decodeRequiredStringAud(raw.Aud)
	if err != nil {
		return nil, err
	}
	if opts.ExpectedAud != "" && aud != opts.ExpectedAud {
		return nil, fmt.Errorf("%w: aud %q does not match expected %q", ErrInvalidToken, aud, opts.ExpectedAud)
	}
	iat, exp, err := verifyTimestamps(raw.Iat, raw.Exp, MaxClientAttestationTTL, opts.Now)
	if err != nil {
		return nil, err
	}
	if raw.Jti == "" {
		return nil, fmt.Errorf("%w: missing jti", ErrInvalidToken)
	}

	keys, err := opts.JWKS.ResolveClientKeys(ctx, raw.Iss, hdr.Kid, false)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve client JWKS: %w", ErrInvalidToken, err)
	}
	if !verifyWithAnyKey(keys, hdr.Alg, signingInput, sig, true) {
		freshKeys, err := opts.JWKS.ResolveClientKeys(ctx, raw.Iss, hdr.Kid, true)
		if err != nil || !verifyWithAnyKey(freshKeys, hdr.Alg, signingInput, sig, true) {
			return nil, fmt.Errorf("%w: signature verification failed", ErrInvalidToken)
		}
	}
	if opts.ReplayStore != nil {
		if !opts.ReplayStore.Consume("attestation:"+raw.Iss+":"+raw.Jti, exp.Add(DefaultClockSkew)) {
			return nil, ErrTokenReplay
		}
	}
	return &ClientAttestationClaims{
		ClientID: raw.Iss,
		Audience: aud,
		IssuedAt: iat,
		Expiry:   exp,
		JTI:      raw.Jti,
		Kid:      hdr.Kid,
	}, nil
}

func signSpaceJWT(hdr jwtHeader, claims jwtClaims, key crypto.PrivateKey) (string, error) {
	if key == nil {
		return "", fmt.Errorf("%w: nil signing key", ErrInvalidToken)
	}
	alg, err := jwtAlgForPrivateKey(key)
	if err != nil {
		return "", err
	}
	hdr.Alg = alg

	hdrBytes, err := json.Marshal(hdr)
	if err != nil {
		return "", err
	}
	claimsBytes, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	signingInput := base64.RawURLEncoding.EncodeToString(hdrBytes) + "." + base64.RawURLEncoding.EncodeToString(claimsBytes)
	sig, err := key.HashAndSign([]byte(signingInput))
	if err != nil {
		return "", fmt.Errorf("%w: sign JWT: %w", ErrInvalidToken, err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

func parseSpaceJWT(token string) (jwtHeader, rawJWTClaims, []byte, []byte, error) {
	var hdr jwtHeader
	var claims rawJWTClaims

	p1 := strings.IndexByte(token, '.')
	if p1 <= 0 {
		return hdr, claims, nil, nil, fmt.Errorf("%w: malformed JWT", ErrInvalidToken)
	}
	rest := token[p1+1:]
	p2 := strings.IndexByte(rest, '.')
	if p2 <= 0 {
		return hdr, claims, nil, nil, fmt.Errorf("%w: malformed JWT", ErrInvalidToken)
	}
	if strings.IndexByte(rest[p2+1:], '.') >= 0 {
		return hdr, claims, nil, nil, fmt.Errorf("%w: malformed JWT", ErrInvalidToken)
	}

	hdrB64 := token[:p1]
	payloadB64 := rest[:p2]
	sigB64 := rest[p2+1:]

	hdrJSON, err := base64.RawURLEncoding.DecodeString(hdrB64)
	if err != nil {
		return hdr, claims, nil, nil, fmt.Errorf("%w: invalid header encoding", ErrInvalidToken)
	}
	if err := json.Unmarshal(hdrJSON, &hdr); err != nil {
		return hdr, claims, nil, nil, fmt.Errorf("%w: invalid header JSON", ErrInvalidToken)
	}
	if hdr.Alg != "ES256" && hdr.Alg != "ES256K" {
		return hdr, claims, nil, nil, fmt.Errorf("%w: unsupported alg %q", ErrInvalidToken, hdr.Alg)
	}

	payloadJSON, err := base64.RawURLEncoding.DecodeString(payloadB64)
	if err != nil {
		return hdr, claims, nil, nil, fmt.Errorf("%w: invalid payload encoding", ErrInvalidToken)
	}
	if err := json.Unmarshal(payloadJSON, &claims); err != nil {
		return hdr, claims, nil, nil, fmt.Errorf("%w: invalid payload JSON", ErrInvalidToken)
	}

	sig, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		return hdr, claims, nil, nil, fmt.Errorf("%w: invalid signature encoding", ErrInvalidToken)
	}

	return hdr, claims, []byte(token[:p1+1+p2]), sig, nil
}

func decodeRequiredStringAud(raw *json.RawMessage) (string, error) {
	if raw == nil {
		return "", fmt.Errorf("%w: missing aud", ErrInvalidToken)
	}
	var aud string
	if err := json.Unmarshal(*raw, &aud); err != nil || aud == "" {
		return "", fmt.Errorf("%w: aud must be a non-empty JSON string", ErrInvalidToken)
	}
	return aud, nil
}

func verifyTimestamps(iatPtr, expPtr *int64, maxTTL time.Duration, nowFn func() time.Time) (time.Time, time.Time, error) {
	if iatPtr == nil || expPtr == nil {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: missing iat or exp", ErrInvalidToken)
	}
	iat := time.Unix(*iatPtr, 0)
	exp := time.Unix(*expPtr, 0)
	if !exp.After(iat) {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: exp must be after iat", ErrInvalidToken)
	}
	if exp.Sub(iat) > maxTTL {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: token lifetime %v exceeds max %v", ErrInvalidToken, exp.Sub(iat), maxTTL)
	}
	now := time.Now()
	if nowFn != nil {
		now = nowFn()
	}
	if iat.After(now.Add(DefaultClockSkew)) {
		return time.Time{}, time.Time{}, fmt.Errorf("%w: token issued in the future", ErrInvalidToken)
	}
	if !now.Add(-DefaultClockSkew).Before(exp) {
		return time.Time{}, time.Time{}, ErrTokenExpired
	}
	return iat, exp, nil
}

func verifyDIDSignature(ctx context.Context, dir *identity.Directory, iss atmos.DID, alg string, signingInput, sig []byte) error {
	if dir == nil {
		return fmt.Errorf("%w: nil identity directory", ErrInvalidToken)
	}
	id, err := dir.LookupDIDDoc(ctx, iss)
	if err != nil {
		return fmt.Errorf("%w: lookup issuer %s: %w", ErrInvalidToken, iss, err)
	}
	pub, err := id.PublicKey()
	if err == nil && verifyKeyWithAlg(pub, alg, signingInput, sig, false) {
		return nil
	}
	// Single retry after purging cache in case the issuer rotated #atproto.
	dir.Purge(ctx, iss)
	id2, err := dir.LookupDIDDoc(ctx, iss)
	if err != nil {
		return fmt.Errorf("%w: re-lookup issuer %s: %w", ErrInvalidToken, iss, err)
	}
	pub2, err := id2.PublicKey()
	if err != nil {
		return fmt.Errorf("%w: issuer %s signing key: %w", ErrInvalidToken, iss, err)
	}
	if !verifyKeyWithAlg(pub2, alg, signingInput, sig, false) {
		return fmt.Errorf("%w: invalid signature", ErrInvalidToken)
	}
	return nil
}

func verifyWithAnyKey(keys []crypto.PublicKey, alg string, signingInput, sig []byte, lenientP256 bool) bool {
	for _, k := range keys {
		if verifyKeyWithAlg(k, alg, signingInput, sig, lenientP256) {
			return true
		}
	}
	return false
}

func verifyKeyWithAlg(pub crypto.PublicKey, alg string, signingInput, sig []byte, lenientP256 bool) bool {
	switch alg {
	case "ES256":
		p, ok := pub.(*crypto.P256PublicKey)
		if !ok {
			return false
		}
		if lenientP256 {
			return p.HashAndVerifyLenient(signingInput, sig) == nil
		}
		return p.HashAndVerify(signingInput, sig) == nil
	case "ES256K":
		k, ok := pub.(*crypto.K256PublicKey)
		if !ok {
			return false
		}
		return k.HashAndVerify(signingInput, sig) == nil
	default:
		return false
	}
}

func jwtAlgForPrivateKey(key crypto.PrivateKey) (string, error) {
	switch key.(type) {
	case *crypto.P256PrivateKey:
		return "ES256", nil
	case *crypto.K256PrivateKey:
		return "ES256K", nil
	default:
		return "", fmt.Errorf("%w: unsupported key type %T", ErrInvalidToken, key)
	}
}

func validateClientID(clientID string) error {
	u, err := url.Parse(clientID)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return errors.New("client_id must be a valid http(s) URL")
	}
	return nil
}

func randomJTI() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b[:]), nil
}
