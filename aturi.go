package atmos

import "strings"

// ATURI represents an AT Protocol URI, either a public repository URI
// ("at://{did|handle}[/{collection}[/{rkey}]]") or a space URI
// ("at:space/{spaceDid}/{spaceType}/{skey}[/{authorDid}/{collection}/{rkey}]").
type ATURI string

// ParseATURI validates and returns an ATURI.
func ParseATURI(raw string) (ATURI, error) {
	if len(raw) == 0 {
		return "", syntaxErr("ATURI", raw, "empty")
	}
	if len(raw) > 8192 {
		return "", syntaxErr("ATURI", raw, "too long")
	}
	if strings.HasPrefix(raw, spaceURIPrefix) {
		return parseSpaceATURI(raw)
	}
	if len(raw) < 5 || raw[:5] != "at://" {
		return "", syntaxErr("ATURI", raw, "must start with \"at://\" or \"at:space/\"")
	}

	rest := raw[5:]
	if len(rest) == 0 {
		return "", syntaxErr("ATURI", raw, "empty authority")
	}

	// Find the first slash to separate authority from path.
	slash1 := strings.IndexByte(rest, '/')
	var authority string
	if slash1 < 0 {
		authority = rest
	} else {
		authority = rest[:slash1]
	}

	if _, err := ParseATIdentifier(authority); err != nil {
		if hasQueryOrFragment(rest) {
			return "", syntaxErr("ATURI", raw, "query and fragment not allowed")
		}
		return "", syntaxErr("ATURI", raw, "invalid authority: "+err.Error())
	}

	// No path — just authority.
	if slash1 < 0 {
		return ATURI(raw), nil
	}

	afterAuth := rest[slash1+1:]
	if len(afterAuth) == 0 {
		return "", syntaxErr("ATURI", raw, "trailing slash without collection")
	}

	// Find second slash to separate collection from rkey.
	slash2 := strings.IndexByte(afterAuth, '/')
	var collection string
	if slash2 < 0 {
		collection = afterAuth
	} else {
		collection = afterAuth[:slash2]
	}

	if _, err := ParseNSID(collection); err != nil {
		if hasQueryOrFragment(afterAuth) {
			return "", syntaxErr("ATURI", raw, "query and fragment not allowed")
		}
		return "", syntaxErr("ATURI", raw, "invalid collection: "+err.Error())
	}

	// No record key.
	if slash2 < 0 {
		return ATURI(raw), nil
	}

	afterColl := afterAuth[slash2+1:]
	if len(afterColl) == 0 {
		return "", syntaxErr("ATURI", raw, "trailing slash without record key")
	}

	// Reject additional path segments.
	if strings.IndexByte(afterColl, '/') >= 0 {
		if hasQueryOrFragment(afterColl) {
			return "", syntaxErr("ATURI", raw, "query and fragment not allowed")
		}
		return "", syntaxErr("ATURI", raw, "too many path segments")
	}

	if _, err := ParseRecordKey(afterColl); err != nil {
		if hasQueryOrFragment(afterColl) {
			return "", syntaxErr("ATURI", raw, "query and fragment not allowed")
		}
		return "", syntaxErr("ATURI", raw, "invalid record key: "+err.Error())
	}

	return ATURI(raw), nil
}

func hasQueryOrFragment(s string) bool {
	for i := range len(s) {
		if s[i] == '?' || s[i] == '#' {
			return true
		}
	}
	return false
}

func parseSpaceATURI(raw string) (ATURI, error) {
	rest := raw[len(spaceURIPrefix):]
	fail := func(reason string) (ATURI, error) {
		if hasQueryOrFragment(rest) {
			return "", syntaxErr("ATURI", raw, "query and fragment not allowed")
		}
		return "", syntaxErr("ATURI", raw, reason)
	}

	s1 := strings.IndexByte(rest, '/')
	if s1 <= 0 {
		return fail("space URI requires 3 or 6 segments")
	}
	spaceDID := rest[:s1]
	afterDID := rest[s1+1:]

	s2 := strings.IndexByte(afterDID, '/')
	if s2 <= 0 {
		return fail("space URI requires 3 or 6 segments")
	}
	spaceType := afterDID[:s2]
	afterType := afterDID[s2+1:]

	s3 := strings.IndexByte(afterType, '/')
	var skey string
	if s3 < 0 {
		skey = afterType
	} else {
		skey = afterType[:s3]
	}
	if len(skey) == 0 {
		return fail("empty skey segment")
	}

	if _, err := ParseDID(spaceDID); err != nil {
		return fail("invalid spaceDid: " + err.Error())
	}
	if _, err := ParseNSID(spaceType); err != nil {
		return fail("invalid spaceType: " + err.Error())
	}
	if _, err := ParseRecordKey(skey); err != nil {
		return fail("invalid skey: " + err.Error())
	}

	if s3 < 0 {
		return ATURI(raw), nil
	}

	afterSkey := afterType[s3+1:]
	if len(afterSkey) == 0 {
		return fail("trailing slash not allowed")
	}

	s4 := strings.IndexByte(afterSkey, '/')
	if s4 <= 0 {
		return fail("space URI requires 3 or 6 segments")
	}
	authorDID := afterSkey[:s4]
	afterAuthor := afterSkey[s4+1:]

	s5 := strings.IndexByte(afterAuthor, '/')
	if s5 <= 0 {
		return fail("space URI requires 3 or 6 segments")
	}
	collection := afterAuthor[:s5]
	rkey := afterAuthor[s5+1:]

	if len(rkey) == 0 {
		return fail("trailing slash not allowed")
	}
	if strings.IndexByte(rkey, '/') >= 0 {
		return fail("too many path segments")
	}

	if _, err := ParseDID(authorDID); err != nil {
		return fail("invalid authorDid: " + err.Error())
	}
	if _, err := ParseNSID(collection); err != nil {
		return fail("invalid collection: " + err.Error())
	}
	if _, err := ParseRecordKey(rkey); err != nil {
		return fail("invalid rkey: " + err.Error())
	}

	return ATURI(raw), nil
}

// IsSpace reports whether the URI addresses a space or a record in a space.
func (a ATURI) IsSpace() bool {
	return strings.HasPrefix(string(a), spaceURIPrefix)
}

func (a ATURI) splitSpace() (spaceDID, spaceType, skey, authorDID, collection, rkey string, hasRecord, ok bool) {
	s := string(a)
	if !strings.HasPrefix(s, spaceURIPrefix) {
		return "", "", "", "", "", "", false, false
	}
	rest := s[len(spaceURIPrefix):]
	s1 := strings.IndexByte(rest, '/')
	if s1 < 0 {
		return "", "", "", "", "", "", false, false
	}
	afterDID := rest[s1+1:]
	s2 := strings.IndexByte(afterDID, '/')
	if s2 < 0 {
		return "", "", "", "", "", "", false, false
	}
	afterType := afterDID[s2+1:]
	s3 := strings.IndexByte(afterType, '/')
	if s3 < 0 {
		return rest[:s1], afterDID[:s2], afterType, "", "", "", false, true
	}
	afterSkey := afterType[s3+1:]
	s4 := strings.IndexByte(afterSkey, '/')
	if s4 < 0 {
		return "", "", "", "", "", "", false, false
	}
	afterAuthor := afterSkey[s4+1:]
	s5 := strings.IndexByte(afterAuthor, '/')
	if s5 < 0 {
		return "", "", "", "", "", "", false, false
	}
	rkey = afterAuthor[s5+1:]
	if strings.IndexByte(rkey, '/') >= 0 {
		return "", "", "", "", "", "", false, false
	}
	return rest[:s1], afterDID[:s2], afterType[:s3], afterSkey[:s4], afterAuthor[:s5], rkey, true, true
}

// IsSpaceRef reports whether the URI is a 3-segment space reference (not a space record URI).
func (a ATURI) IsSpaceRef() bool {
	_, _, _, _, _, _, hasRecord, ok := a.splitSpace()
	return ok && !hasRecord
}

// SpaceRef returns the 3-segment space reference prefix for both 3-segment and
// 6-segment space URIs.
func (a ATURI) SpaceRef() (SpaceRef, bool) {
	sd, st, sk, _, _, _, _, ok := a.splitSpace()
	if !ok {
		return "", false
	}
	end := len(spaceURIPrefix) + len(sd) + 1 + len(st) + 1 + len(sk)
	return SpaceRef(string(a)[:end]), true
}

// SpaceDID returns the space authority DID segment, or empty for public URIs.
func (a ATURI) SpaceDID() DID {
	d, _, _, _, _, _, _, ok := a.splitSpace()
	if !ok {
		return ""
	}
	return DID(d)
}

// SpaceType returns the space type NSID segment, or empty for public URIs.
func (a ATURI) SpaceType() NSID {
	_, st, _, _, _, _, _, ok := a.splitSpace()
	if !ok {
		return ""
	}
	return NSID(st)
}

// SpaceKey returns the space key (skey) segment, or empty for public URIs.
func (a ATURI) SpaceKey() RecordKey {
	_, _, sk, _, _, _, _, ok := a.splitSpace()
	if !ok {
		return ""
	}
	return RecordKey(sk)
}

// AuthorDID returns the record author DID for 6-segment space URIs and
// DID-authority public URIs.
func (a ATURI) AuthorDID() (DID, bool) {
	if a.IsSpace() {
		_, _, _, author, _, _, hasRecord, ok := a.splitSpace()
		if !ok || !hasRecord {
			return "", false
		}
		return DID(author), true
	}
	auth := a.Authority()
	if auth.IsDID() {
		return DID(auth), true
	}
	return "", false
}

// Authority returns the parsed authority portion for public "at://" URIs.
// For space URIs it returns empty so callers do not confuse spaceDid with authorDid.
func (a ATURI) Authority() ATIdentifier {
	s := string(a)
	if len(s) < 5 || s[:5] != "at://" {
		return ""
	}
	rest := s[5:]
	idx := strings.IndexByte(rest, '/')
	if idx < 0 {
		return ATIdentifier(rest)
	}
	return ATIdentifier(rest[:idx])
}

// Path returns the path portion without a leading slash for public "at://"
// URIs. For space URIs it returns empty, matching Authority().
func (a ATURI) Path() string {
	s := string(a)
	if len(s) < 5 || s[:5] != "at://" {
		return ""
	}
	rest := s[5:]
	idx := strings.IndexByte(rest, '/')
	if idx < 0 {
		return ""
	}
	return rest[idx+1:]
}

// Collection returns the collection NSID, or empty if not present.
func (a ATURI) Collection() NSID {
	if a.IsSpace() {
		_, _, _, _, coll, _, hasRecord, ok := a.splitSpace()
		if !ok || !hasRecord {
			return ""
		}
		return NSID(coll)
	}
	p := a.Path()
	if p == "" {
		return ""
	}
	idx := strings.IndexByte(p, '/')
	if idx < 0 {
		return NSID(p)
	}
	return NSID(p[:idx])
}

// RecordKey returns the record key, or empty if not present.
func (a ATURI) RecordKey() RecordKey {
	if a.IsSpace() {
		_, _, _, _, _, rkey, hasRecord, ok := a.splitSpace()
		if !ok || !hasRecord {
			return ""
		}
		return RecordKey(rkey)
	}
	p := a.Path()
	if p == "" {
		return ""
	}
	idx := strings.IndexByte(p, '/')
	if idx < 0 {
		return ""
	}
	return RecordKey(p[idx+1:])
}

// Normalize normalizes the authority (or spaceType) and collection segments.
func (a ATURI) Normalize() ATURI {
	if a.IsSpace() {
		sd, st, sk, author, coll, rkey, hasRecord, ok := a.splitSpace()
		if !ok {
			return a
		}
		result := spaceURIPrefix + sd + "/" + string(NSID(st).Normalize()) + "/" + sk
		if hasRecord {
			result += "/" + author + "/" + string(NSID(coll).Normalize()) + "/" + rkey
		}
		return ATURI(result)
	}
	authority := a.Authority().Normalize()
	collection := a.Collection().Normalize()
	rkey := a.RecordKey()

	result := "at://" + string(authority)
	if collection != "" {
		result += "/" + string(collection)
		if rkey != "" {
			result += "/" + string(rkey)
		}
	}
	return ATURI(result)
}

func (a ATURI) String() string {
	return string(a)
}

func (a ATURI) MarshalText() ([]byte, error) {
	return []byte(a), nil
}

func (a *ATURI) UnmarshalText(b []byte) error {
	parsed, err := ParseATURI(string(b))
	if err != nil {
		return err
	}
	*a = parsed
	return nil
}
