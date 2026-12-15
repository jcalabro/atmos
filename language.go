package atmos

// Language represents a well-formed BCP-47 language tag.
type Language string

// ParseLanguage validates raw as a well-formed BCP-47 language tag (RFC 5646 §2.1,
// matching the canonical @atproto/syntax reference grammar) and returns it as a
// Language.
func ParseLanguage(raw string) (Language, error) {
	n := len(raw)
	if n == 0 {
		return "", syntaxErr("Language", raw, "empty")
	}
	// Fast path for common 2- and 3-letter primary language subtags ("en", "ja", "eng").
	if n == 2 {
		if (charTable[raw[0]]&charTable[raw[1]])&charAlpha != 0 {
			return Language(raw), nil
		}
		return "", syntaxErr("Language", raw, "not a well-formed BCP-47 language tag")
	}
	if n == 3 {
		if (charTable[raw[0]]&charTable[raw[1]]&charTable[raw[2]])&charAlpha != 0 ||
			(raw[0] == 'x' && raw[1] == '-' && charTable[raw[2]]&charAlnum != 0) {
			return Language(raw), nil
		}
		return "", syntaxErr("Language", raw, "not a well-formed BCP-47 language tag")
	}
	if !isValidBCP47(raw) {
		return "", syntaxErr("Language", raw, "not a well-formed BCP-47 language tag")
	}
	return Language(raw), nil
}

// isValidBCP47 implements the exact RFC 5646 §2.1 grammar used by @atproto/syntax
// without regex NFA backtracking or heap allocations.
func isValidBCP47(s string) bool {
	// Closed set of grandfathered tags from RFC 5646 §2.1.
	switch s {
	case "en-GB-oed", "i-ami", "i-bnn", "i-default", "i-enochian", "i-hak",
		"i-klingon", "i-lux", "i-mingo", "i-navajo", "i-pwn", "i-tao",
		"i-tay", "i-tsu", "sgn-BE-FR", "sgn-BE-NL", "sgn-CH-DE",
		"art-lojban", "cel-gaulish", "no-bok", "no-nyn", "zh-guoyu",
		"zh-hakka", "zh-min", "zh-min-nan", "zh-xiang":
		return true
	}

	// Standalone privateUse: x(-[A-Za-z0-9]{1,8})+
	if len(s) >= 3 && s[0] == 'x' && s[1] == '-' {
		return validPrivateUseTail(s[2:])
	}

	// Read primary language subtag: [A-Za-z]{2,8}
	sub, pos, ok := nextBCP47Subtag(s, 0)
	if !ok || len(sub) < 2 || len(sub) > 8 || !allClass(sub, charAlpha) {
		return false
	}
	primaryLen := len(sub)
	if pos == len(s) {
		return true
	}

	sub, pos, ok = nextBCP47Subtag(s, pos)
	if !ok {
		return false
	}

	// Optional extlang: up to 3 [A-Za-z]{3} subtags (only when primary is 2 or 3 letters).
	if primaryLen <= 3 {
		for range 3 {
			if len(sub) == 3 && allClass(sub, charAlpha) {
				if pos == len(s) {
					return true
				}
				sub, pos, ok = nextBCP47Subtag(s, pos)
				if !ok {
					return false
				}
			} else {
				break
			}
		}
	}

	// Optional script: [A-Za-z]{4}
	if len(sub) == 4 && allClass(sub, charAlpha) {
		if pos == len(s) {
			return true
		}
		sub, pos, ok = nextBCP47Subtag(s, pos)
		if !ok {
			return false
		}
	}

	// Optional region: [A-Za-z]{2} | [0-9]{3}
	if (len(sub) == 2 && allClass(sub, charAlpha)) || (len(sub) == 3 && allClass(sub, charDigit)) {
		if pos == len(s) {
			return true
		}
		sub, pos, ok = nextBCP47Subtag(s, pos)
		if !ok {
			return false
		}
	}

	// Zero or more variants: [A-Za-z0-9]{5,8} | [0-9][A-Za-z0-9]{3}
	for (len(sub) >= 5 && len(sub) <= 8 && allClass(sub, charAlnum)) ||
		(len(sub) == 4 && charTable[sub[0]]&charDigit != 0 && allClass(sub[1:], charAlnum)) {
		if pos == len(s) {
			return true
		}
		sub, pos, ok = nextBCP47Subtag(s, pos)
		if !ok {
			return false
		}
	}

	// Zero or more extensions: [0-9A-WY-Za-wy-z](-[A-Za-z0-9]{2,8})+
	for len(sub) == 1 && charTable[sub[0]]&charAlnum != 0 && sub[0] != 'x' && sub[0] != 'X' {
		if pos == len(s) {
			return false // singleton must be followed by at least one 2..8 alnum subtag
		}
		extCount := 0
		for {
			sub, pos, ok = nextBCP47Subtag(s, pos)
			if !ok {
				return false
			}
			if len(sub) >= 2 && len(sub) <= 8 && allClass(sub, charAlnum) {
				extCount++
				if pos == len(s) {
					return true
				}
				continue
			}
			break
		}
		if extCount == 0 {
			return false
		}
	}

	// Optional privateUseA: x(-[A-Za-z0-9]{1,8})+
	if sub == "x" {
		if pos == len(s) {
			return false
		}
		return validPrivateUseTail(s[pos:])
	}

	return false
}

// nextBCP47Subtag extracts the subtag starting at pos (which points right after a '-'
// or at 0) and returns (subtag, nextPosAfterHyphenOrEnd, ok). Returns ok=false on
// empty subtags (including trailing '-').
func nextBCP47Subtag(s string, pos int) (string, int, bool) {
	if pos >= len(s) {
		return "", 0, false
	}
	i := pos
	for i < len(s) && s[i] != '-' {
		i++
	}
	if i == pos {
		return "", 0, false
	}
	if i == len(s) {
		return s[pos:i], i, true
	}
	// Trailing hyphen (i == len(s)-1) is invalid.
	if i+1 >= len(s) {
		return "", 0, false
	}
	return s[pos:i], i + 1, true
}

// validPrivateUseTail checks ([A-Za-z0-9]{1,8})(-[A-Za-z0-9]{1,8})* on tail.
func validPrivateUseTail(tail string) bool {
	pos := 0
	for {
		sub, nextPos, ok := nextBCP47Subtag(tail, pos)
		if !ok || len(sub) < 1 || len(sub) > 8 || !allClass(sub, charAlnum) {
			return false
		}
		if nextPos == len(tail) {
			return true
		}
		pos = nextPos
	}
}

func allClass(s string, mask uint16) bool {
	for i := range len(s) {
		if charTable[s[i]]&mask == 0 {
			return false
		}
	}
	return true
}

func (l Language) String() string {
	return string(l)
}

func (l Language) MarshalText() ([]byte, error) {
	return []byte(l), nil
}

func (l *Language) UnmarshalText(b []byte) error {
	parsed, err := ParseLanguage(string(b))
	if err != nil {
		return err
	}
	*l = parsed
	return nil
}
