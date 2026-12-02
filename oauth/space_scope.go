package oauth

import (
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/lexicon"
)

// SpaceAction is a data-plane action in a "space:" OAuth scope.
type SpaceAction string

const (
	SpaceActionReadSelf SpaceAction = "read_self"
	SpaceActionRead     SpaceAction = "read"
	SpaceActionCreate   SpaceAction = "create"
	SpaceActionUpdate   SpaceAction = "update"
	SpaceActionDelete   SpaceAction = "delete"
)

// SpaceManageOp is a control-plane management operation in a "space:" OAuth scope.
type SpaceManageOp string

const (
	SpaceManageCreate SpaceManageOp = "create"
	SpaceManageUpdate SpaceManageOp = "update"
	SpaceManageDelete SpaceManageOp = "delete"
)

var (
	allSpaceActions     = []SpaceAction{SpaceActionReadSelf, SpaceActionRead, SpaceActionCreate, SpaceActionUpdate, SpaceActionDelete}
	defaultSpaceActions = []SpaceAction{SpaceActionRead, SpaceActionCreate, SpaceActionUpdate, SpaceActionDelete}
	allSpaceManageOps   = []SpaceManageOp{SpaceManageCreate, SpaceManageUpdate, SpaceManageDelete}
)

// SpacePermission represents a parsed "space:" OAuth scope permission.
type SpacePermission struct {
	SpaceType   string          // NSID or "*"
	Authority   string          // DID, "self", or "*"
	SKey        string          // RecordKey or "*"
	Collections []string        // NSIDs or ["*"]; empty means no record writes allowed
	Actions     []SpaceAction   // non-empty, canonical order
	Manage      []SpaceManageOp // optional, canonical order
}

// ParseSpacePermission parses a single "space:<spaceType>[?...]" or
// "space?spaceType=<spaceType>[&...]" OAuth scope token.
func ParseSpacePermission(raw string) (*SpacePermission, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.ContainsAny(raw, " \t\r\n") {
		return nil, errors.New("oauth: space scope must be a single non-whitespace token")
	}

	var positionalType string
	var hasPositional bool
	var qs string

	switch {
	case strings.HasPrefix(raw, "space:"):
		rest := raw[len("space:"):]
		if qIdx := strings.IndexByte(rest, '?'); qIdx >= 0 {
			decoded, err := decodeRFC3986(rest[:qIdx])
			if err != nil || decoded == "" {
				return nil, errors.New("oauth: invalid positional spaceType")
			}
			positionalType = decoded
			hasPositional = true
			qs = rest[qIdx+1:]
			if qs == "" {
				return nil, errors.New("oauth: trailing '?' without query parameters")
			}
		} else {
			decoded, err := decodeRFC3986(rest)
			if err != nil || decoded == "" {
				return nil, errors.New("oauth: invalid positional spaceType")
			}
			positionalType = decoded
			hasPositional = true
		}
	case strings.HasPrefix(raw, "space?"):
		qs = raw[len("space?"):]
		if qs == "" {
			return nil, errors.New("oauth: missing query parameters after 'space?'")
		}
	default:
		return nil, errors.New("oauth: space scope must start with 'space:' or 'space?'")
	}

	singles := make(map[string]string, 3)
	var collections []string
	var actions []SpaceAction
	var manage []SpaceManageOp

	if qs != "" {
		for pair := range strings.SplitSeq(qs, "&") {
			eq := strings.IndexByte(pair, '=')
			if eq <= 0 {
				return nil, fmt.Errorf("oauth: malformed scope parameter %q", pair)
			}
			k, err := decodeRFC3986(pair[:eq])
			if err != nil {
				return nil, fmt.Errorf("oauth: invalid scope parameter key %q: %w", pair[:eq], err)
			}
			v, err := decodeRFC3986(pair[eq+1:])
			if err != nil || v == "" {
				return nil, fmt.Errorf("oauth: invalid or empty scope parameter value for %q", k)
			}
			switch k {
			case "spaceType", "authority", "skey":
				if _, dup := singles[k]; dup {
					return nil, fmt.Errorf("oauth: duplicate single-value scope parameter %q", k)
				}
				singles[k] = v
			case "collection":
				collections = append(collections, v)
			case "action":
				actions = append(actions, SpaceAction(v))
			case "manage":
				manage = append(manage, SpaceManageOp(v))
			default:
				return nil, fmt.Errorf("oauth: unknown space scope parameter %q", k)
			}
		}
	}

	if hasPositional {
		if _, dup := singles["spaceType"]; dup {
			return nil, errors.New("oauth: spaceType cannot be specified both positionally and as a query parameter")
		}
		singles["spaceType"] = positionalType
	}

	return buildSpacePermission(singles["spaceType"], singles["authority"], singles["skey"], collections, actions, manage)
}

func buildSpacePermission(spaceType, authority, skey string, collections []string, actions []SpaceAction, manage []SpaceManageOp) (*SpacePermission, error) {
	if spaceType == "" || (spaceType != "*" && !isValidNSID(spaceType)) {
		return nil, fmt.Errorf("oauth: invalid spaceType %q", spaceType)
	}
	if authority == "" {
		authority = "self"
	} else if authority != "self" && authority != "*" && !isValidDID(authority) {
		return nil, fmt.Errorf("oauth: invalid authority %q", authority)
	}
	if skey == "" {
		skey = "*"
	} else if skey != "*" && !isValidRecordKey(skey) {
		return nil, fmt.Errorf("oauth: invalid skey %q", skey)
	}

	for _, c := range collections {
		if c != "*" && !isValidNSID(c) {
			return nil, fmt.Errorf("oauth: invalid collection %q", c)
		}
	}
	var normCollections []string
	if len(collections) > 0 {
		if slices.Contains(collections, "*") {
			normCollections = []string{"*"}
		} else {
			normCollections = slices.Clone(collections)
			slices.Sort(normCollections)
			normCollections = slices.Compact(normCollections)
		}
	}

	var normActions []SpaceAction
	if len(actions) == 0 {
		// Default actions ALWAYS apply when omitted, even if manage is set.
		normActions = slices.Clone(defaultSpaceActions)
	} else {
		for _, a := range actions {
			if !slices.Contains(allSpaceActions, a) {
				return nil, fmt.Errorf("oauth: invalid space action %q", a)
			}
		}
		for _, cand := range allSpaceActions {
			if slices.Contains(actions, cand) {
				normActions = append(normActions, cand)
			}
		}
	}

	var normManage []SpaceManageOp
	if len(manage) > 0 {
		for _, m := range manage {
			if !slices.Contains(allSpaceManageOps, m) {
				return nil, fmt.Errorf("oauth: invalid space manage op %q", m)
			}
		}
		for _, cand := range allSpaceManageOps {
			if slices.Contains(manage, cand) {
				normManage = append(normManage, cand)
			}
		}
	}

	return &SpacePermission{
		SpaceType:   spaceType,
		Authority:   authority,
		SKey:        skey,
		Collections: normCollections,
		Actions:     normActions,
		Manage:      normManage,
	}, nil
}

// WithAuthority returns a copy of p with authority "self" resolved to userDID.
func (p *SpacePermission) WithAuthority(userDID atmos.DID) *SpacePermission {
	if p.Authority != "self" {
		return p
	}
	cp := *p
	cp.Authority = string(userDID)
	return &cp
}

// WithDefaultCollections materializes a space lexicon's declared collections
// when p has no explicit collection parameter and SpaceType is not "*".
func (p *SpacePermission) WithDefaultCollections(cat *lexicon.Catalog) *SpacePermission {
	if len(p.Collections) > 0 || p.SpaceType == "*" || cat == nil {
		return p
	}
	s := cat.Schema(p.SpaceType)
	if s == nil {
		return p
	}
	main := s.Defs["main"]
	if main == nil || main.Type != "space" || len(main.Collections) == 0 {
		return p
	}
	colls := slices.Clone(main.Collections)
	slices.Sort(colls)
	colls = slices.Compact(colls)
	cp := *p
	cp.Collections = colls
	return &cp
}

func (p *SpacePermission) matchesSpace(space atmos.SpaceRef) bool {
	if err := space.Validate(); err != nil {
		return false
	}
	if p.SpaceType != "*" && p.SpaceType != string(space.SpaceType()) {
		return false
	}
	// Unresolved "self" matches no concrete DID.
	if p.Authority != "*" && p.Authority != string(space.SpaceDID()) {
		return false
	}
	if p.SKey != "*" && p.SKey != string(space.SpaceKey()) {
		return false
	}
	return true
}

// AllowsRead reports whether p grants full space read access (including getDelegationToken).
func (p *SpacePermission) AllowsRead(space atmos.SpaceRef) bool {
	return p.matchesSpace(space) && slices.Contains(p.Actions, SpaceActionRead)
}

// AllowsReadSelf reports whether p grants own-repo read access.
// "read" implies "read_self".
func (p *SpacePermission) AllowsReadSelf(space atmos.SpaceRef) bool {
	return p.matchesSpace(space) && (slices.Contains(p.Actions, SpaceActionRead) || slices.Contains(p.Actions, SpaceActionReadSelf))
}

// AllowsWrite reports whether p grants create, update, or delete on collection in space.
func (p *SpacePermission) AllowsWrite(space atmos.SpaceRef, action SpaceAction, collection string) bool {
	if action != SpaceActionCreate && action != SpaceActionUpdate && action != SpaceActionDelete {
		return false
	}
	if !p.matchesSpace(space) || !slices.Contains(p.Actions, action) {
		return false
	}
	if len(p.Collections) == 0 {
		return false
	}
	return slices.Contains(p.Collections, "*") || slices.Contains(p.Collections, collection)
}

// AllowsManage reports whether p grants the given control-plane manage op on space.
func (p *SpacePermission) AllowsManage(space atmos.SpaceRef, op SpaceManageOp) bool {
	return p.matchesSpace(space) && slices.Contains(p.Manage, op)
}

// String serializes p in canonical "space:<spaceType>[?...]" form.
func (p *SpacePermission) String() string {
	var params []string
	if p.Authority != "" && p.Authority != "self" {
		params = append(params, "authority="+encodeRFC3986(p.Authority))
	}
	if p.SKey != "" && p.SKey != "*" {
		params = append(params, "skey="+encodeRFC3986(p.SKey))
	}
	for _, c := range p.Collections {
		params = append(params, "collection="+encodeRFC3986(c))
	}
	if !slices.Equal(p.Actions, defaultSpaceActions) {
		for _, a := range p.Actions {
			params = append(params, "action="+string(a))
		}
	}
	for _, m := range p.Manage {
		params = append(params, "manage="+string(m))
	}
	base := "space:" + p.SpaceType
	if len(params) == 0 {
		return base
	}
	return base + "?" + strings.Join(params, "&")
}

// SpaceScopeBuilder constructs validated SpacePermission scopes fluently.
type SpaceScopeBuilder struct {
	spaceType   string
	authority   string
	skey        string
	collections []string
	actions     []SpaceAction
	manage      []SpaceManageOp
}

// NewSpaceScope starts building a SpacePermission for spaceType (NSID or "*").
func NewSpaceScope(spaceType string) *SpaceScopeBuilder {
	return &SpaceScopeBuilder{spaceType: spaceType}
}

// Authority sets the authority parameter (DID, "self", or "*").
func (b *SpaceScopeBuilder) Authority(authority string) *SpaceScopeBuilder {
	b.authority = authority
	return b
}

// SKey sets the skey parameter (RecordKey or "*").
func (b *SpaceScopeBuilder) SKey(skey string) *SpaceScopeBuilder {
	b.skey = skey
	return b
}

// Collections sets the allowed record collections (NSIDs or "*").
func (b *SpaceScopeBuilder) Collections(colls ...string) *SpaceScopeBuilder {
	b.collections = append(b.collections, colls...)
	return b
}

// Actions sets the allowed data-plane actions.
func (b *SpaceScopeBuilder) Actions(actions ...SpaceAction) *SpaceScopeBuilder {
	b.actions = append(b.actions, actions...)
	return b
}

// Manage sets the allowed control-plane management operations.
func (b *SpaceScopeBuilder) Manage(ops ...SpaceManageOp) *SpaceScopeBuilder {
	b.manage = append(b.manage, ops...)
	return b
}

// Build validates and returns the SpacePermission.
func (b *SpaceScopeBuilder) Build() (*SpacePermission, error) {
	return buildSpacePermission(b.spaceType, b.authority, b.skey, b.collections, b.actions, b.manage)
}

// ScopeSet evaluates space permissions from a space-delimited OAuth scope
// string, expanding "include:" permission-sets via an optional Lexicon catalog.
// Legacy "transition:*" scopes grant zero space permissions.
type ScopeSet struct {
	Spaces []*SpacePermission
}

// ParseScopeSet parses all space permissions from a space-delimited OAuth scope
// string. When userDID is non-empty, authority="self" is resolved to userDID.
// When cat is non-nil, "include:<nsid>" scopes are expanded and default space
// collections are materialized.
func ParseScopeSet(scope string, userDID atmos.DID, cat *lexicon.Catalog) *ScopeSet {
	set := &ScopeSet{}
	for tok := range strings.FieldsSeq(scope) {
		switch {
		case strings.HasPrefix(tok, "space:") || strings.HasPrefix(tok, "space?"):
			p, err := ParseSpacePermission(tok)
			if err != nil {
				continue
			}
			set.Spaces = append(set.Spaces, finalizePermission(p, userDID, cat))
		case strings.HasPrefix(tok, "include:") && cat != nil:
			expanded := expandIncludeSpacePermissions(tok, userDID, cat)
			set.Spaces = append(set.Spaces, expanded...)
		}
	}
	return set
}

func finalizePermission(p *SpacePermission, userDID atmos.DID, cat *lexicon.Catalog) *SpacePermission {
	if userDID != "" {
		p = p.WithAuthority(userDID)
	}
	if cat != nil {
		p = p.WithDefaultCollections(cat)
	}
	return p
}

func expandIncludeSpacePermissions(tok string, userDID atmos.DID, cat *lexicon.Catalog) []*SpacePermission {
	rest := tok[len("include:"):]
	if q := strings.IndexByte(rest, '?'); q >= 0 {
		rest = rest[:q]
	}
	s := cat.Schema(rest)
	if s == nil {
		return nil
	}
	main := s.Defs["main"]
	if main == nil || main.Type != "permission-set" {
		return nil
	}
	var out []*SpacePermission
	for _, perm := range main.Permissions {
		if perm.Resource != "space" {
			continue
		}
		spaceType, ok := perm.Params["spaceType"].(string)
		if !ok || !lexicon.IsParentAuthorityOf(s.ID, spaceType) {
			continue
		}
		authority, ok := optionalStringParam(perm.Params, "authority")
		if !ok {
			continue
		}
		skey, ok := optionalStringParam(perm.Params, "skey")
		if !ok {
			continue
		}
		colls, ok := optionalStringListParam(perm.Params, "collection")
		if !ok {
			continue
		}
		rawActions, ok := optionalStringListParam(perm.Params, "action")
		if !ok {
			continue
		}
		actions := make([]SpaceAction, len(rawActions))
		for i, a := range rawActions {
			actions[i] = SpaceAction(a)
		}
		rawManage, ok := optionalStringListParam(perm.Params, "manage")
		if !ok {
			continue
		}
		manage := make([]SpaceManageOp, len(rawManage))
		for i, m := range rawManage {
			manage[i] = SpaceManageOp(m)
		}
		p, err := buildSpacePermission(spaceType, authority, skey, colls, actions, manage)
		if err != nil {
			continue
		}
		out = append(out, finalizePermission(p, userDID, cat))
	}
	return out
}

func optionalStringParam(params map[string]any, key string) (string, bool) {
	v, exists := params[key]
	if !exists {
		return "", true
	}
	s, ok := v.(string)
	if !ok || s == "" {
		return "", false
	}
	return s, true
}

func optionalStringListParam(params map[string]any, key string) ([]string, bool) {
	v, exists := params[key]
	if !exists {
		return nil, true
	}
	switch x := v.(type) {
	case string:
		if x == "" {
			return nil, false
		}
		return []string{x}, true
	case []string:
		if len(x) == 0 {
			return nil, false
		}
		return x, true
	case []any:
		if len(x) == 0 {
			return nil, false
		}
		out := make([]string, 0, len(x))
		for _, item := range x {
			s, ok := item.(string)
			if !ok || s == "" {
				return nil, false
			}
			out = append(out, s)
		}
		return out, true
	default:
		return nil, false
	}
}

// AllowsRead reports whether any granted permission allows reading space.
func (s *ScopeSet) AllowsRead(space atmos.SpaceRef) bool {
	for _, p := range s.Spaces {
		if p.AllowsRead(space) {
			return true
		}
	}
	return false
}

// AllowsReadSelf reports whether any granted permission allows own-repo reads in space.
func (s *ScopeSet) AllowsReadSelf(space atmos.SpaceRef) bool {
	for _, p := range s.Spaces {
		if p.AllowsReadSelf(space) {
			return true
		}
	}
	return false
}

// AllowsWrite reports whether any granted permission allows action on collection in space.
func (s *ScopeSet) AllowsWrite(space atmos.SpaceRef, action SpaceAction, collection string) bool {
	for _, p := range s.Spaces {
		if p.AllowsWrite(space, action, collection) {
			return true
		}
	}
	return false
}

// AllowsManage reports whether any granted permission allows op on space.
func (s *ScopeSet) AllowsManage(space atmos.SpaceRef, op SpaceManageOp) bool {
	for _, p := range s.Spaces {
		if p.AllowsManage(space, op) {
			return true
		}
	}
	return false
}

// decodeRFC3986 percent-decodes s where '+' is preserved as literal '+' (not space).
func decodeRFC3986(s string) (string, error) {
	return url.PathUnescape(s)
}

func encodeRFC3986(s string) string {
	if s == "*" {
		return "*"
	}
	// Keep unreserved + DID colon characters readable when safe; percent-encode delimiters.
	escaped := url.PathEscape(s)
	return strings.ReplaceAll(escaped, "%3A", ":")
}

func isValidNSID(s string) bool {
	_, err := atmos.ParseNSID(s)
	return err == nil
}

func isValidDID(s string) bool {
	_, err := atmos.ParseDID(s)
	return err == nil
}

func isValidRecordKey(s string) bool {
	_, err := atmos.ParseRecordKey(s)
	return err == nil
}
