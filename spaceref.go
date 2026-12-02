package atmos

import "strings"

const spaceURIPrefix = "at:space/"

// SpaceRef is a validated AT Protocol space reference of the form
// "at:space/{spaceDid}/{spaceType}/{skey}".
type SpaceRef string

// ParseSpaceRef validates and returns a SpaceRef.
func ParseSpaceRef(raw string) (SpaceRef, error) {
	if len(raw) == 0 {
		return "", syntaxErr("SpaceRef", raw, "empty")
	}
	if len(raw) > 8192 {
		return "", syntaxErr("SpaceRef", raw, "too long")
	}
	if !strings.HasPrefix(raw, spaceURIPrefix) {
		return "", syntaxErr("SpaceRef", raw, "must start with \"at:space/\"")
	}
	for i := len(spaceURIPrefix); i < len(raw); i++ {
		if raw[i] == '?' || raw[i] == '#' {
			return "", syntaxErr("SpaceRef", raw, "query and fragment not allowed")
		}
	}

	rest := raw[len(spaceURIPrefix):]
	s1 := strings.IndexByte(rest, '/')
	if s1 <= 0 {
		return "", syntaxErr("SpaceRef", raw, "missing spaceType and skey segments")
	}
	spaceDID := rest[:s1]
	afterDID := rest[s1+1:]

	s2 := strings.IndexByte(afterDID, '/')
	if s2 <= 0 {
		return "", syntaxErr("SpaceRef", raw, "missing skey segment")
	}
	spaceType := afterDID[:s2]
	skey := afterDID[s2+1:]

	if len(skey) == 0 {
		return "", syntaxErr("SpaceRef", raw, "trailing slash without skey")
	}
	if strings.IndexByte(skey, '/') >= 0 {
		return "", syntaxErr("SpaceRef", raw, "expected exactly 3 segments after \"at:space/\"")
	}

	if _, err := ParseDID(spaceDID); err != nil {
		return "", syntaxErr("SpaceRef", raw, "invalid spaceDid: "+err.Error())
	}
	if _, err := ParseNSID(spaceType); err != nil {
		return "", syntaxErr("SpaceRef", raw, "invalid spaceType: "+err.Error())
	}
	if _, err := ParseRecordKey(skey); err != nil {
		return "", syntaxErr("SpaceRef", raw, "invalid skey: "+err.Error())
	}

	return SpaceRef(raw), nil
}

// NewSpaceRef constructs and validates a SpaceRef from its component parts.
func NewSpaceRef(spaceDID DID, spaceType NSID, skey RecordKey) (SpaceRef, error) {
	if _, err := ParseDID(string(spaceDID)); err != nil {
		return "", syntaxErr("SpaceRef", string(spaceDID), "invalid spaceDid: "+err.Error())
	}
	if _, err := ParseNSID(string(spaceType)); err != nil {
		return "", syntaxErr("SpaceRef", string(spaceType), "invalid spaceType: "+err.Error())
	}
	if _, err := ParseRecordKey(string(skey)); err != nil {
		return "", syntaxErr("SpaceRef", string(skey), "invalid skey: "+err.Error())
	}
	raw := spaceURIPrefix + string(spaceDID) + "/" + string(spaceType) + "/" + string(skey)
	if len(raw) > 8192 {
		return "", syntaxErr("SpaceRef", raw, "too long")
	}
	return SpaceRef(raw), nil
}

func (s SpaceRef) splitParts() (spaceDID, spaceType, skey string, ok bool) {
	raw := string(s)
	if !strings.HasPrefix(raw, spaceURIPrefix) {
		return "", "", "", false
	}
	rest := raw[len(spaceURIPrefix):]
	s1 := strings.IndexByte(rest, '/')
	if s1 < 0 {
		return "", "", "", false
	}
	afterDID := rest[s1+1:]
	s2 := strings.IndexByte(afterDID, '/')
	if s2 < 0 {
		return "", "", "", false
	}
	skey = afterDID[s2+1:]
	if strings.IndexByte(skey, '/') >= 0 {
		return "", "", "", false
	}
	return rest[:s1], afterDID[:s2], skey, true
}

// SpaceDID returns the space authority DID segment.
func (s SpaceRef) SpaceDID() DID {
	d, _, _, ok := s.splitParts()
	if !ok {
		return ""
	}
	return DID(d)
}

// SpaceType returns the space type NSID segment.
func (s SpaceRef) SpaceType() NSID {
	_, st, _, ok := s.splitParts()
	if !ok {
		return ""
	}
	return NSID(st)
}

// SpaceKey returns the space key (skey) segment.
func (s SpaceRef) SpaceKey() RecordKey {
	_, _, sk, ok := s.splitParts()
	if !ok {
		return ""
	}
	return RecordKey(sk)
}

// Normalize returns a SpaceRef with its NSID segment normalized while
// preserving the "at:space/" prefix.
func (s SpaceRef) Normalize() SpaceRef {
	d, st, sk, ok := s.splitParts()
	if !ok {
		return s
	}
	return SpaceRef(spaceURIPrefix + d + "/" + string(NSID(st).Normalize()) + "/" + sk)
}

// RecordURI builds and validates a 6-segment space record ATURI within this space.
func (s SpaceRef) RecordURI(author DID, collection NSID, rkey RecordKey) (ATURI, error) {
	if err := s.Validate(); err != nil {
		return "", err
	}
	if _, err := ParseDID(string(author)); err != nil {
		return "", syntaxErr("ATURI", string(author), "invalid authorDid: "+err.Error())
	}
	if _, err := ParseNSID(string(collection)); err != nil {
		return "", syntaxErr("ATURI", string(collection), "invalid collection: "+err.Error())
	}
	if _, err := ParseRecordKey(string(rkey)); err != nil {
		return "", syntaxErr("ATURI", string(rkey), "invalid rkey: "+err.Error())
	}
	raw := string(s) + "/" + string(author) + "/" + string(collection) + "/" + string(rkey)
	if len(raw) > 8192 {
		return "", syntaxErr("ATURI", raw, "too long")
	}
	return ATURI(raw), nil
}

// Validate checks that s is a syntactically valid SpaceRef.
func (s SpaceRef) Validate() error {
	_, err := ParseSpaceRef(string(s))
	return err
}

// String returns the string form of the SpaceRef.
func (s SpaceRef) String() string {
	return string(s)
}

// MarshalText encodes the SpaceRef as UTF-8 text.
func (s SpaceRef) MarshalText() ([]byte, error) {
	return []byte(s), nil
}

// UnmarshalText parses and validates a SpaceRef from UTF-8 text.
func (s *SpaceRef) UnmarshalText(b []byte) error {
	parsed, err := ParseSpaceRef(string(b))
	if err != nil {
		return err
	}
	*s = parsed
	return nil
}
