package atmos

import "strings"

// NSID represents a Namespaced Identifier (e.g., "app.bsky.feed.post").
type NSID string

// ParseNSID validates and returns an NSID.
func ParseNSID(raw string) (NSID, error) {
	n := len(raw)
	if n == 0 {
		return "", syntaxErr("NSID", raw, "empty")
	}
	if n > 317 {
		return "", syntaxErr("NSID", raw, "too long")
	}

	// Single-pass validation: walk segments separated by '.'.
	segCount := 0
	start := 0
	lastDot := -1
	for i := 0; i < n; i++ {
		if raw[i] != '.' {
			continue
		}
		segLen := i - start
		segCount++
		if segLen == 0 {
			return "", syntaxErr("NSID", raw, "empty label")
		}
		if segLen > 63 {
			return "", syntaxErr("NSID", raw, "label too long")
		}
		if charTable[raw[start]]&charAlnum == 0 {
			return "", syntaxErr("NSID", raw, "must start with alphanumeric")
		}
		if charTable[raw[i-1]]&charAlnum == 0 {
			return "", syntaxErr("NSID", raw, "must end with alphanumeric")
		}
		j := start + 1
		end := i - 1
		for ; j+4 <= end; j += 4 {
			if (charTable[raw[j]]&charTable[raw[j+1]]&charTable[raw[j+2]]&charTable[raw[j+3]])&charAlnumHyphen == 0 {
				return "", syntaxErr("NSID", raw, "invalid character")
			}
		}
		for ; j < end; j++ {
			if charTable[raw[j]]&charAlnumHyphen == 0 {
				return "", syntaxErr("NSID", raw, "invalid character")
			}
		}
		// First segment (TLD) must start with a letter.
		if segCount == 1 && charTable[raw[start]]&charAlpha == 0 {
			return "", syntaxErr("NSID", raw, "first segment must start with a letter")
		}
		lastDot = i
		start = i + 1
	}

	segCount++
	if segCount < 3 {
		return "", syntaxErr("NSID", raw, "must have at least 3 segments")
	}

	// Validate name segment (last): must start with letter, alphanumeric only.
	nameStart := lastDot + 1
	nameLen := n - nameStart
	if nameLen == 0 || nameLen > 63 {
		return "", syntaxErr("NSID", raw, "name segment must be 1-63 characters")
	}
	if charTable[raw[nameStart]]&charAlpha == 0 {
		return "", syntaxErr("NSID", raw, "name segment must start with a letter")
	}
	j := nameStart + 1
	for ; j+4 <= n; j += 4 {
		if (charTable[raw[j]]&charTable[raw[j+1]]&charTable[raw[j+2]]&charTable[raw[j+3]])&charAlnum == 0 {
			return "", syntaxErr("NSID", raw, "name segment must be alphanumeric only")
		}
	}
	for ; j < n; j++ {
		if charTable[raw[j]]&charAlnum == 0 {
			return "", syntaxErr("NSID", raw, "name segment must be alphanumeric only")
		}
	}

	return NSID(raw), nil
}

// Authority returns the reversed domain portion in normal DNS order, lowercased.
// For "com.example.fooBar" returns "example.com".
func (n NSID) Authority() string {
	s := string(n)
	if s == "" {
		return ""
	}
	lastDot := strings.LastIndexByte(s, '.')
	if lastDot < 0 {
		return ""
	}
	// Domain portion is everything before the last dot.
	domain := s[:lastDot]

	// Count dots to know how many segments.
	dotCount := strings.Count(domain, ".")
	if dotCount == 0 {
		// Single domain segment.
		return strings.ToLower(domain)
	}

	// Reverse segments using a builder.
	var b strings.Builder
	b.Grow(len(domain))
	// Walk backwards through segments.
	end := len(domain)
	for i := len(domain) - 1; i >= 0; i-- {
		if domain[i] == '.' {
			if b.Len() > 0 {
				b.WriteByte('.')
			}
			seg := domain[i+1 : end]
			for j := range len(seg) {
				c := seg[j]
				if c >= 'A' && c <= 'Z' {
					b.WriteByte(c + 32)
				} else {
					b.WriteByte(c)
				}
			}
			end = i
		}
	}
	// First segment (last in reversed order).
	if b.Len() > 0 {
		b.WriteByte('.')
	}
	seg := domain[:end]
	for j := range len(seg) {
		c := seg[j]
		if c >= 'A' && c <= 'Z' {
			b.WriteByte(c + 32)
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

// Name returns the final segment (the method/record name).
func (n NSID) Name() string {
	s := string(n)
	idx := strings.LastIndexByte(s, '.')
	if idx < 0 {
		return s
	}
	return s[idx+1:]
}

// Validate reports whether n satisfies the NSID syntax. Useful for
// values constructed by string casts (rather than [ParseNSID]) that
// need a post-hoc syntax check. Returns nil on success or a typed
// syntax error that names the offending input.
func (n NSID) Validate() error {
	_, err := ParseNSID(string(n))
	return err
}

// Normalize lowercases the domain segments but preserves the name segment's case.
func (n NSID) Normalize() NSID {
	s := string(n)
	idx := strings.LastIndexByte(s, '.')
	if idx < 0 {
		return n
	}
	return NSID(strings.ToLower(s[:idx]) + s[idx:])
}

func (n NSID) String() string {
	return string(n)
}

func (n NSID) MarshalText() ([]byte, error) {
	return []byte(n), nil
}

func (n *NSID) UnmarshalText(b []byte) error {
	parsed, err := ParseNSID(string(b))
	if err != nil {
		return err
	}
	*n = parsed
	return nil
}
