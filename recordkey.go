package atmos

// RecordKey represents an AT Protocol record key.
type RecordKey string

// ParseRecordKey validates and returns a RecordKey.
func ParseRecordKey(raw string) (RecordKey, error) {
	n := len(raw)
	if n == 0 {
		return "", syntaxErr("RecordKey", raw, "empty")
	}
	if n > 512 {
		return "", syntaxErr("RecordKey", raw, "too long")
	}
	if raw == "." || raw == ".." {
		return "", syntaxErr("RecordKey", raw, "disallowed value")
	}
	i := 0
	for ; i+4 <= n; i += 4 {
		if (charTable[raw[i]]&charTable[raw[i+1]]&charTable[raw[i+2]]&charTable[raw[i+3]])&charRecordKey == 0 {
			return "", syntaxErr("RecordKey", raw, "invalid character")
		}
	}
	for ; i < n; i++ {
		if charTable[raw[i]]&charRecordKey == 0 {
			return "", syntaxErr("RecordKey", raw, "invalid character")
		}
	}
	return RecordKey(raw), nil
}

// Validate reports whether r satisfies the RecordKey syntax.
// Useful for values constructed by string casts (rather than
// [ParseRecordKey]) that need a post-hoc syntax check. Returns nil
// on success or a typed syntax error that names the offending
// input.
func (r RecordKey) Validate() error {
	_, err := ParseRecordKey(string(r))
	return err
}

func (r RecordKey) String() string {
	return string(r)
}

func (r RecordKey) MarshalText() ([]byte, error) {
	return []byte(r), nil
}

func (r *RecordKey) UnmarshalText(b []byte) error {
	parsed, err := ParseRecordKey(string(b))
	if err != nil {
		return err
	}
	*r = parsed
	return nil
}
