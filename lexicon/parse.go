package lexicon

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/jcalabro/atmos"
)

// ParseFile reads and parses a single lexicon JSON file.
func ParseFile(path string) (*Schema, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("lexicon: read %s: %w", path, err)
	}
	return Parse(data)
}

// Parse parses a lexicon JSON document.
func Parse(data []byte) (*Schema, error) {
	var s Schema
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, fmt.Errorf("lexicon: parse: %w", err)
	}
	if s.Lexicon != 1 {
		return nil, fmt.Errorf("lexicon: unsupported version %d", s.Lexicon)
	}
	if s.ID == "" {
		return nil, fmt.Errorf("lexicon: missing id")
	}
	if s.Defs == nil {
		return nil, fmt.Errorf("lexicon: %s: missing defs", s.ID)
	}
	if err := validateSchemaDefs(&s); err != nil {
		return nil, err
	}
	return &s, nil
}

func validateSchemaDefs(s *Schema) error {
	names := make([]string, 0, len(s.Defs))
	for name := range s.Defs {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, defName := range names {
		def := s.Defs[defName]
		if def == nil {
			continue
		}
		switch def.Type {
		case "space":
			if defName != "main" {
				return fmt.Errorf("lexicon: %s: space def must be named \"main\", got %q", s.ID, defName)
			}
			if err := validateSpaceDef(s.ID, def); err != nil {
				return err
			}
		case "permission-set":
			if defName != "main" {
				return fmt.Errorf("lexicon: %s: permission-set def must be named \"main\", got %q", s.ID, defName)
			}
			if err := validatePermissionSetDef(s.ID, def); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateSpaceKey(key string) error {
	switch key {
	case "any", "nsid", "tid":
		return nil
	default:
		if lit, ok := strings.CutPrefix(key, "literal:"); ok {
			if _, err := atmos.ParseRecordKey(lit); err != nil {
				return fmt.Errorf("invalid literal space key %q: %w", key, err)
			}
			return nil
		}
		return fmt.Errorf("invalid space key %q", key)
	}
}

func validateLangMap(m map[string]string) error {
	for lang := range m {
		if _, err := atmos.ParseLanguage(lang); err != nil {
			return fmt.Errorf("invalid language tag %q: %w", lang, err)
		}
	}
	return nil
}

func validateSpaceDef(id string, def *Def) error {
	if err := validateSpaceKey(def.Key); err != nil {
		return fmt.Errorf("lexicon: %s: %w", id, err)
	}
	if len(def.Title) > 64 {
		return fmt.Errorf("lexicon: %s: space title exceeds 64 bytes", id)
	}
	if err := validateLangMap(def.TitleLang); err != nil {
		return fmt.Errorf("lexicon: %s: title:lang: %w", id, err)
	}
	if def.Collections == nil {
		return fmt.Errorf("lexicon: %s: space def missing collections array", id)
	}
	for _, coll := range def.Collections {
		if coll == "*" {
			return fmt.Errorf("lexicon: %s: wildcard collection \"*\" is not allowed in space def", id)
		}
		if _, err := atmos.ParseNSID(coll); err != nil {
			return fmt.Errorf("lexicon: %s: invalid collection NSID %q: %w", id, coll, err)
		}
	}
	return nil
}

func validatePermissionSetDef(id string, def *Def) error {
	if _, err := atmos.ParseNSID(id); err != nil {
		return fmt.Errorf("lexicon: %s: invalid permission-set NSID: %w", id, err)
	}
	if err := validateLangMap(def.TitleLang); err != nil {
		return fmt.Errorf("lexicon: %s: title:lang: %w", id, err)
	}
	if err := validateLangMap(def.DetailLang); err != nil {
		return fmt.Errorf("lexicon: %s: detail:lang: %w", id, err)
	}
	if def.Permissions == nil {
		return fmt.Errorf("lexicon: %s: permission-set missing permissions array", id)
	}
	for i, perm := range def.Permissions {
		if perm.Type != "permission" {
			return fmt.Errorf("lexicon: %s: permissions[%d]: expected type \"permission\", got %q", id, i, perm.Type)
		}
		if perm.Resource == "" {
			return fmt.Errorf("lexicon: %s: permissions[%d]: missing resource", id, i)
		}
		if err := validatePermissionEntry(id, i, perm); err != nil {
			return err
		}
	}
	return nil
}

func validatePermissionEntry(lexNSID string, idx int, perm Permission) error {
	switch perm.Resource {
	case "space":
		rawType, ok := perm.Params["spaceType"].(string)
		if !ok || rawType == "" {
			return fmt.Errorf("lexicon: %s: permissions[%d]: space permission missing spaceType", lexNSID, idx)
		}
		if rawType == "*" {
			return fmt.Errorf("lexicon: %s: permissions[%d]: spaceType \"*\" is not allowed in permission-set", lexNSID, idx)
		}
		if _, err := atmos.ParseNSID(rawType); err != nil {
			return fmt.Errorf("lexicon: %s: permissions[%d]: invalid spaceType %q: %w", lexNSID, idx, rawType, err)
		}
		if !IsParentAuthorityOf(lexNSID, rawType) {
			return fmt.Errorf("lexicon: %s: permissions[%d]: spaceType %q is outside namespace authority of %q", lexNSID, idx, rawType, lexNSID)
		}
	case "repo":
		if err := validatePermissionNSIDParam(lexNSID, idx, perm.Params, "collection"); err != nil {
			return err
		}
	case "rpc":
		if err := validatePermissionNSIDParam(lexNSID, idx, perm.Params, "lxm"); err != nil {
			return err
		}
	case "blob", "account", "identity":
		// Allowed standard permission-set resources.
	}
	return nil
}

func validatePermissionNSIDParam(lexNSID string, idx int, params map[string]any, key string) error {
	val, exists := params[key]
	if !exists {
		return nil
	}
	var items []string
	switch v := val.(type) {
	case string:
		items = []string{v}
	case []any:
		items = make([]string, 0, len(v))
		for _, elem := range v {
			s, ok := elem.(string)
			if !ok {
				return fmt.Errorf("lexicon: %s: permissions[%d]: %s entries must be strings", lexNSID, idx, key)
			}
			items = append(items, s)
		}
	default:
		return fmt.Errorf("lexicon: %s: permissions[%d]: %s must be string or string array", lexNSID, idx, key)
	}
	for _, item := range items {
		if item == "*" {
			return fmt.Errorf("lexicon: %s: permissions[%d]: wildcard %q is not allowed for %s", lexNSID, idx, item, key)
		}
		if _, err := atmos.ParseNSID(item); err != nil {
			return fmt.Errorf("lexicon: %s: permissions[%d]: invalid %s NSID %q: %w", lexNSID, idx, key, item, err)
		}
		if !IsParentAuthorityOf(lexNSID, item) {
			return fmt.Errorf("lexicon: %s: permissions[%d]: %s %q is outside namespace authority of %q", lexNSID, idx, key, item, lexNSID)
		}
	}
	return nil
}

// IsParentAuthorityOf reports whether otherNSID is under the same authority
// group prefix as lexiconNSID (everything up to and including the last dot).
func IsParentAuthorityOf(lexiconNSID, otherNSID string) bool {
	if otherNSID == "*" {
		return false
	}
	dot := strings.LastIndexByte(lexiconNSID, '.')
	if dot < 0 {
		return false
	}
	if len(otherNSID) <= dot+1 {
		return false
	}
	return strings.HasPrefix(otherNSID, lexiconNSID[:dot+1])
}

// ParseDir recursively finds and parses all .json lexicon files under dir.
func ParseDir(dir string) ([]*Schema, error) {
	var schemas []*Schema
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".json") {
			return nil
		}
		s, err := ParseFile(path)
		if err != nil {
			return err
		}
		schemas = append(schemas, s)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return schemas, nil
}
