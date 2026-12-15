package atmos

import "strings"

// Handle represents a domain-name-based user identifier (e.g., "alice.bsky.social").
type Handle string

// HandleInvalid is the sentinel value for failed handle resolution.
const HandleInvalid = Handle("handle.invalid")

var disallowedTLDs = map[string]bool{
	"local":     true,
	"arpa":      true,
	"invalid":   true,
	"localhost": true,
	"internal":  true,
	"example":   true,
	"onion":     true,
	"alt":       true,
}

// ParseHandle validates and returns a Handle.
func ParseHandle(raw string) (Handle, error) {
	n := len(raw)
	if n == 0 {
		return "", syntaxErr("Handle", raw, "empty")
	}
	if n > 253 {
		return "", syntaxErr("Handle", raw, "too long")
	}

	// Walk through dot-separated labels in a single pass.
	labelCount := 0
	start := 0
	for i := 0; i <= n; i++ {
		if i == n || raw[i] == '.' {
			labelLen := i - start
			if labelLen == 0 {
				return "", syntaxErr("Handle", raw, "empty label")
			}
			if labelLen > 63 {
				return "", syntaxErr("Handle", raw, "label too long")
			}
			if charTable[raw[start]]&charAlnum == 0 {
				return "", syntaxErr("Handle", raw, "label must start with alphanumeric")
			}
			if charTable[raw[i-1]]&charAlnum == 0 {
				return "", syntaxErr("Handle", raw, "label must end with alphanumeric")
			}
			j := start + 1
			end := i - 1
			for ; j+4 <= end; j += 4 {
				if (charTable[raw[j]]&charTable[raw[j+1]]&charTable[raw[j+2]]&charTable[raw[j+3]])&charAlnumHyphen == 0 {
					return "", syntaxErr("Handle", raw, "invalid character in label")
				}
			}
			for ; j < end; j++ {
				if charTable[raw[j]]&charAlnumHyphen == 0 {
					return "", syntaxErr("Handle", raw, "invalid character in label")
				}
			}
			labelCount++
			if i == n {
				if labelCount < 2 {
					return "", syntaxErr("Handle", raw, "must have at least two labels")
				}
				// TLD (last label) must start with a letter.
				if charTable[raw[start]]&charAlpha == 0 {
					return "", syntaxErr("Handle", raw, "TLD must start with a letter")
				}
			}
			start = i + 1
		}
	}

	return Handle(raw), nil
}

// Normalize returns the handle lowercased.
func (h Handle) Normalize() Handle {
	return Handle(strings.ToLower(string(h)))
}

// TLD returns the top-level domain label, lowercased.
func (h Handle) TLD() string {
	s := string(h)
	idx := strings.LastIndexByte(s, '.')
	if idx < 0 {
		return ""
	}
	return strings.ToLower(s[idx+1:])
}

// AllowedTLD returns false for TLDs that should not be used in production handles.
func (h Handle) AllowedTLD() bool {
	return !disallowedTLDs[h.TLD()]
}

// IsInvalidHandle returns true if this is the "handle.invalid" sentinel.
func (h Handle) IsInvalidHandle() bool {
	return h.Normalize() == HandleInvalid
}

// ATIdentifier converts the Handle to an [ATIdentifier].
func (h Handle) ATIdentifier() ATIdentifier {
	return ATIdentifier(h)
}

// Validate reports whether h satisfies the Handle syntax. Useful
// for values constructed by string casts (rather than [ParseHandle])
// that need a post-hoc syntax check. Returns nil on success or a
// typed syntax error that names the offending input.
func (h Handle) Validate() error {
	_, err := ParseHandle(string(h))
	return err
}

func (h Handle) String() string {
	return string(h)
}

func (h Handle) MarshalText() ([]byte, error) {
	return []byte(h), nil
}

func (h *Handle) UnmarshalText(b []byte) error {
	parsed, err := ParseHandle(string(b))
	if err != nil {
		return err
	}
	*h = parsed
	return nil
}
