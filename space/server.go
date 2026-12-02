package space

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/identity"
	"github.com/jcalabro/atmos/serviceauth"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/atmos/xrpcserver"
)

// RevocationSet tracks revoked Space Credential JTIs with bounded capacity and
// TTL retention (defaulting to 65 minutes, exceeding the 60-minute max credential TTL).
type RevocationSet struct {
	mu         sync.RWMutex
	entries    map[string]time.Time
	ttl        time.Duration
	maxEntries int
	now        func() time.Time
}

// NewRevocationSet creates a bounded RevocationSet.
func NewRevocationSet(ttl time.Duration, maxEntries int) *RevocationSet {
	if ttl <= 0 {
		ttl = MaxSpaceCredentialTTL + 5*time.Minute
	}
	if maxEntries <= 0 {
		maxEntries = 100_000
	}
	return &RevocationSet{
		entries:    make(map[string]time.Time),
		ttl:        ttl,
		maxEntries: maxEntries,
		now:        time.Now,
	}
}

// Revoke adds one or more credential JTIs for space to the revocation set.
func (s *RevocationSet) Revoke(space atmos.SpaceRef, jtis ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	exp := now.Add(s.ttl)
	if len(s.entries)+len(jtis) > s.maxEntries {
		for k, v := range s.entries {
			if !now.Before(v) {
				delete(s.entries, k)
			}
		}
	}
	for _, jti := range jtis {
		if jti == "" {
			continue
		}
		s.entries[string(space)+":"+jti] = exp
	}
}

// IsRevoked reports whether jti has been revoked for space.
func (s *RevocationSet) IsRevoked(space atmos.SpaceRef, jti string) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	exp, ok := s.entries[string(space)+":"+jti]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	return s.now().Before(exp)
}

type ctxKeyCredentialClaims struct{}

// CredentialClaimsFromContext extracts verified SpaceCredentialClaims attached
// by CredentialAuthMiddleware.
func CredentialClaimsFromContext(ctx context.Context) (*SpaceCredentialClaims, bool) {
	c, ok := ctx.Value(ctxKeyCredentialClaims{}).(*SpaceCredentialClaims)
	return c, ok
}

// CredentialAuthMiddleware verifies Space Credential JWTs and their RFC 9421
// proof-of-possession signatures targeting audience, rejecting revoked JTIs.
// Downstream handlers MUST verify that claims.Space matches the requested space
// query parameter.
func CredentialAuthMiddleware(dir *identity.Directory, audience atmos.DID, revocations *RevocationSet) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			auth := r.Header.Get("Authorization")
			jwtStr, ok := strings.CutPrefix(auth, CredentialAuthScheme+" ")
			if !ok || jwtStr == "" {
				writeXRPCAuthError(w, "AuthRequired", "missing Atproto-Space-Credential authorization")
				return
			}
			claims, err := VerifySpaceCredential(r.Context(), jwtStr, VerifyCredentialOptions{
				Directory: dir,
			})
			if err != nil {
				writeXRPCAuthError(w, "ExpiredToken", "invalid or expired space credential")
				return
			}
			if revocations != nil && revocations.IsRevoked(claims.Space, claims.JTI) {
				writeXRPCAuthError(w, "ExpiredToken", "space credential revoked")
				return
			}
			if err := VerifyCredentialRequest(r.Header, audience, claims.CredentialKey); err != nil {
				writeXRPCAuthError(w, "AuthRequired", "invalid space credential proof-of-possession")
				return
			}
			ctx := context.WithValue(r.Context(), ctxKeyCredentialClaims{}, claims)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func writeXRPCAuthError(w http.ResponseWriter, name, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusUnauthorized)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error":   name,
		"message": msg,
	})
}

// MACResponseSigner helps Repo Host handlers fulfill Accept-Signature requests
// by decapsulating HPKE secrets and signing Commit or Record response MACs.
type MACResponseSigner struct {
	KEMKey *crypto.P256PrivateKey
}

// SignCommit parses Accept-Signature on reqHeaders and, if a commit MAC was
// requested, decapsulates the shared secret and writes MAC headers to dst.
// Returns an *xrpc.Error ("InvalidSpaceMac") if Accept-Signature is malformed.
func (s *MACResponseSigner) SignCommit(reqHeaders, dst http.Header, commit Commit) error {
	macReq, err := ParseMACRequest(reqHeaders, CommitMACProfile)
	if err != nil {
		return &xrpc.Error{StatusCode: http.StatusBadRequest, Name: "InvalidSpaceMac", Message: err.Error()}
	}
	if macReq == nil {
		return nil
	}
	if s.KEMKey == nil {
		return xrpcserver.InternalError("KEM key not configured")
	}
	secret, err := DecapsulateMACKey(s.KEMKey, macReq.KeyShareDIDKey)
	if err != nil {
		return &xrpc.Error{StatusCode: http.StatusBadRequest, Name: "InvalidSpaceMac", Message: err.Error()}
	}
	return SignCommitMAC(dst, commit, macReq, secret)
}

// SignRecord parses Accept-Signature on reqHeaders and, if a record MAC was
// requested, decapsulates the shared secret and writes MAC headers to dst.
func (s *MACResponseSigner) SignRecord(reqHeaders, dst http.Header, uri atmos.ATURI, cid cbor.CID) error {
	macReq, err := ParseMACRequest(reqHeaders, RecordMACProfile)
	if err != nil {
		return &xrpc.Error{StatusCode: http.StatusBadRequest, Name: "InvalidSpaceMac", Message: err.Error()}
	}
	if macReq == nil {
		return nil
	}
	if s.KEMKey == nil {
		return xrpcserver.InternalError("KEM key not configured")
	}
	secret, err := DecapsulateMACKey(s.KEMKey, macReq.KeyShareDIDKey)
	if err != nil {
		return &xrpc.Error{StatusCode: http.StatusBadRequest, Name: "InvalidSpaceMac", Message: err.Error()}
	}
	return SignRecordMAC(dst, uri, cid, macReq, secret)
}

// NotifyHub handles incoming com.atproto.space.confirmRegistration and
// com.atproto.space.notifySpaceUpdate callbacks on a Syncer's xrpcserver.
type NotifyHub struct {
	mu       sync.RWMutex
	tokens   map[atmos.SpaceRef]string
	onUpdate func(ctx context.Context, space atmos.SpaceRef, update *comatproto.SpaceNotifySpaceUpdate_Input_Update) error
}

// NewNotifyHub creates a NotifyHub that dispatches verified space updates to onUpdate.
func NewNotifyHub(onUpdate func(ctx context.Context, space atmos.SpaceRef, update *comatproto.SpaceNotifySpaceUpdate_Input_Update) error) *NotifyHub {
	return &NotifyHub{
		tokens:   make(map[atmos.SpaceRef]string),
		onUpdate: onUpdate,
	}
}

// ExpectToken registers the opaque notification token expected for space.
func (h *NotifyHub) ExpectToken(space atmos.SpaceRef, token string) {
	h.mu.Lock()
	h.tokens[space] = token
	h.mu.Unlock()
}

// RemoveToken unregisters the expected token for space.
func (h *NotifyHub) RemoveToken(space atmos.SpaceRef) {
	h.mu.Lock()
	delete(h.tokens, space)
	h.mu.Unlock()
}

func (h *NotifyHub) verifyToken(space atmos.SpaceRef, got string) bool {
	h.mu.RLock()
	want, ok := h.tokens[space]
	h.mu.RUnlock()
	if !ok || want == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(want), []byte(got)) == 1
}

// RegisterRoutes mounts com.atproto.space.confirmRegistration and
// com.atproto.space.notifySpaceUpdate on srv.
func (h *NotifyHub) RegisterRoutes(srv *xrpcserver.Server) {
	srv.HandleProcedure("com.atproto.space.confirmRegistration", xrpcserver.Procedure(
		func(_ context.Context, _ xrpcserver.Params, in *comatproto.SpaceConfirmRegistration_Input) (*comatproto.SpaceConfirmRegistration_Output, error) {
			ref, err := atmos.ParseSpaceRef(in.Space)
			if err != nil {
				return nil, xrpcserver.InvalidRequest("invalid space ref")
			}
			if !h.verifyToken(ref, in.Token) {
				return nil, xrpcserver.AuthRequired("invalid registration token")
			}
			return &comatproto.SpaceConfirmRegistration_Output{Challenge: in.Challenge}, nil
		},
	))
	srv.HandleProcedure("com.atproto.space.notifySpaceUpdate", xrpcserver.ProcedureEmpty(
		func(ctx context.Context, in *comatproto.SpaceNotifySpaceUpdate_Input) error {
			ref, err := atmos.ParseSpaceRef(in.Space)
			if err != nil {
				return xrpcserver.InvalidRequest("invalid space ref")
			}
			if !h.verifyToken(ref, in.Token) {
				return xrpcserver.AuthRequired("invalid notification token")
			}
			if h.onUpdate != nil {
				return h.onUpdate(ctx, ref, &in.Update)
			}
			return nil
		},
	))
}

// AccessChecker evaluates read and write access for a com.atproto.managedspace.checkAccess call.
type AccessChecker func(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, clientID string) (read, write bool, err error)

// RegisterManagedSpaceHandler mounts com.atproto.managedspace.checkAccess on
// srv, verifying that the incoming service-auth JWT is signed by space.SpaceDID().
func RegisterManagedSpaceHandler(srv *xrpcserver.Server, dir *identity.Directory, selfDID atmos.DID, check AccessChecker) {
	srv.HandleQuery("com.atproto.managedspace.checkAccess", xrpcserver.Query(
		func(ctx context.Context, p xrpcserver.Params) (*comatproto.ManagedspaceCheckAccess_Output, error) {
			hdrs := xrpcserver.RequestHeaders(ctx)
			auth := hdrs.Get("Authorization")
			jwtStr, ok := strings.CutPrefix(auth, "Bearer ")
			if !ok || jwtStr == "" {
				return nil, xrpcserver.AuthRequired("missing service auth token")
			}
			claims, err := serviceauth.VerifyToken(ctx, jwtStr, serviceauth.VerifyOptions{
				Audience:  string(selfDID),
				Identity:  dir,
				LexMethod: "com.atproto.managedspace.checkAccess",
			})
			if err != nil {
				return nil, xrpcserver.AuthRequired("invalid service auth token")
			}
			spaceRef, err := atmos.ParseSpaceRef(p.StringOr("space", ""))
			if err != nil {
				return nil, xrpcserver.InvalidRequest("invalid space ref")
			}
			if claims.Issuer != spaceRef.SpaceDID() {
				return nil, xrpcserver.Forbidden("service auth issuer does not match space authority")
			}
			var repo atmos.DID
			if rawRepo := p.StringOr("repo", ""); rawRepo != "" {
				repo, err = atmos.ParseDID(rawRepo)
				if err != nil {
					return nil, xrpcserver.InvalidRequest("invalid repo DID")
				}
			}
			read, write, err := check(ctx, spaceRef, repo, p.StringOr("clientId", ""))
			if err != nil {
				return nil, err
			}
			return &comatproto.ManagedspaceCheckAccess_Output{
				Read:  read,
				Write: write,
			}, nil
		},
	))
}
