package atmos

import "strings"

// Character class bitmasks packed into a single 512-byte lookup table (8 cache lines)
// shared across DID, Handle, NSID, TID, RecordKey, and Language parsers. Every class
// has its own dedicated single bit so multi-byte bitwise AND works across all classes.
const (
	charLower       uint16 = 1 << 0
	charUpper       uint16 = 1 << 1
	charDigit       uint16 = 1 << 2
	charAlpha       uint16 = 1 << 3
	charAlnum       uint16 = 1 << 4
	charAlnumHyphen uint16 = 1 << 5
	charDIDIdent    uint16 = 1 << 6
	charRecordKey   uint16 = 1 << 7
	charTID         uint16 = 1 << 8
	charTIDFirst    uint16 = 1 << 9
)

var charTable = func() [256]uint16 {
	var t [256]uint16
	for c := range 256 {
		var m uint16
		if c >= 'a' && c <= 'z' {
			m |= charLower | charAlpha | charAlnum | charAlnumHyphen | charDIDIdent | charRecordKey | charTID
			if c <= 'j' {
				m |= charTIDFirst
			}
		}
		if c >= 'A' && c <= 'Z' {
			m |= charUpper | charAlpha | charAlnum | charAlnumHyphen | charDIDIdent | charRecordKey
		}
		if c >= '0' && c <= '9' {
			m |= charDigit | charAlnum | charAlnumHyphen | charDIDIdent | charRecordKey
			if c >= '2' && c <= '7' {
				m |= charTID | charTIDFirst
			}
		}
		switch c {
		case '-':
			m |= charAlnumHyphen | charDIDIdent | charRecordKey
		case '.', '_', ':':
			m |= charDIDIdent | charRecordKey
		case '%':
			m |= charDIDIdent
		case '~':
			m |= charRecordKey
		}
		t[c] = m
	}
	return t
}()

// DID represents a Decentralized Identifier (e.g., "did:plc:abcde1234").
type DID string

// ParseDID validates and returns a DID.
func ParseDID(raw string) (DID, error) {
	n := len(raw)
	// Fast path for standard 32-byte did:plc:<24-char-id> identifiers.
	if n == 32 && raw[:8] == "did:plc:" {
		_ = raw[31]
		ok := charTable[raw[8]] & charTable[raw[9]] & charTable[raw[10]] & charTable[raw[11]] &
			charTable[raw[12]] & charTable[raw[13]] & charTable[raw[14]] & charTable[raw[15]] &
			charTable[raw[16]] & charTable[raw[17]] & charTable[raw[18]] & charTable[raw[19]] &
			charTable[raw[20]] & charTable[raw[21]] & charTable[raw[22]] & charTable[raw[23]] &
			charTable[raw[24]] & charTable[raw[25]] & charTable[raw[26]] & charTable[raw[27]] &
			charTable[raw[28]] & charTable[raw[29]] & charTable[raw[30]] & charTable[raw[31]]
		last := raw[31]
		if ok&charDIDIdent != 0 && last != ':' && last != '%' {
			return DID(raw), nil
		}
	}

	if n == 0 {
		return "", syntaxErr("DID", raw, "empty")
	}
	if n > 2048 {
		return "", syntaxErr("DID", raw, "too long")
	}

	// Must start with "did:".
	if n < 4 || raw[:4] != "did:" {
		return "", syntaxErr("DID", raw, "must start with \"did:\"")
	}

	// Find the method segment (lowercase alpha only).
	i := 4
	for i < n && raw[i] != ':' {
		if charTable[raw[i]]&charLower == 0 {
			return "", syntaxErr("DID", raw, "method must be lowercase alpha")
		}
		i++
	}
	if i == 4 {
		return "", syntaxErr("DID", raw, "empty method")
	}
	if i >= n {
		return "", syntaxErr("DID", raw, "missing identifier after method")
	}

	// Skip the colon after method.
	i++
	if i >= n {
		return "", syntaxErr("DID", raw, "empty identifier")
	}

	// Validate identifier: [a-zA-Z0-9._:%-]* ending with [a-zA-Z0-9._-].
	j := i
	for ; j+4 <= n; j += 4 {
		if (charTable[raw[j]]&charTable[raw[j+1]]&charTable[raw[j+2]]&charTable[raw[j+3]])&charDIDIdent == 0 {
			return "", syntaxErr("DID", raw, "invalid character in identifier")
		}
	}
	for ; j < n; j++ {
		if charTable[raw[j]]&charDIDIdent == 0 {
			return "", syntaxErr("DID", raw, "invalid character in identifier")
		}
	}

	// Last char cannot be ':' or '%' (a DID must not end mid-percent-encoding).
	last := raw[n-1]
	if last == ':' || last == '%' {
		return "", syntaxErr("DID", raw, "identifier cannot end with ':' or '%'")
	}

	return DID(raw), nil
}

// Method returns the DID method (e.g., "plc" for "did:plc:abc123").
func (d DID) Method() string {
	s := string(d)
	if !strings.HasPrefix(s, "did:") {
		return ""
	}
	rest := s[4:]
	idx := strings.IndexByte(rest, ':')
	if idx < 0 {
		return ""
	}
	return rest[:idx]
}

// Identifier returns the method-specific identifier (e.g., "abc123" for "did:plc:abc123").
func (d DID) Identifier() string {
	s := string(d)
	if !strings.HasPrefix(s, "did:") {
		return ""
	}
	rest := s[4:]
	idx := strings.IndexByte(rest, ':')
	if idx < 0 {
		return ""
	}
	return rest[idx+1:]
}

// ATIdentifier converts the DID to an [ATIdentifier].
func (d DID) ATIdentifier() ATIdentifier {
	return ATIdentifier(d)
}

// Validate reports whether d satisfies the DID syntax. Useful for
// values constructed by string casts (rather than [ParseDID]) that
// need a post-hoc syntax check. Returns nil on success or a typed
// syntax error that names the offending input.
func (d DID) Validate() error {
	_, err := ParseDID(string(d))
	return err
}

// ValidatePLC reports whether d is a syntactically valid did:plc DID:
// method "plc" with an identifier of exactly 24 lowercase base32
// characters ([a-z2-7]), per the did:plc specification. This is stricter
// than the generic DID grammar, which permits characters (notably '%')
// that change URL path boundaries when a DID is interpolated into an
// HTTP request path — validate with this before building PLC URLs.
func (d DID) ValidatePLC() error {
	if _, err := ParseDID(string(d)); err != nil {
		return err
	}
	if d.Method() != "plc" {
		return syntaxErr("DID", string(d), "unsupported DID method \""+d.Method()+"\"")
	}
	id := d.Identifier()
	if len(id) != 24 {
		return syntaxErr("DID", string(d), "did:plc identifier must be exactly 24 characters")
	}
	for i := range 24 {
		if charTable[id[i]]&charTID == 0 {
			return syntaxErr("DID", string(d), "did:plc identifier must be lowercase base32 ([a-z2-7])")
		}
	}
	return nil
}

func (d DID) String() string {
	return string(d)
}

func (d DID) MarshalText() ([]byte, error) {
	return []byte(d), nil
}

func (d *DID) UnmarshalText(b []byte) error {
	parsed, err := ParseDID(string(b))
	if err != nil {
		return err
	}
	*d = parsed
	return nil
}

func isAlpha(c byte) bool {
	return charTable[c]&charAlpha != 0
}

func isDigit(c byte) bool {
	return charTable[c]&charDigit != 0
}
