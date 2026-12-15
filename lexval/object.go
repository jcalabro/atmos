package lexval

import (
	"fmt"
	"slices"

	"github.com/jcalabro/atmos/lexicon"
)

func validateFieldObject(cat *lexicon.Catalog, nsid string, p path, f *lexicon.Field, val any, errs *[]*ValidationError) {
	m, ok := val.(map[string]any)
	if !ok {
		addErr(errs, p, fmt.Sprintf("expected object, got %T", val))
		return
	}
	validateObjectInner(cat, nsid, p, f.Properties, f.Required, f.Nullable, m, errs)
}

func validateObjectInner(cat *lexicon.Catalog, nsid string, p path, props map[string]*lexicon.Field, required, nullable []string, data map[string]any, errs *[]*ValidationError) {
	// Check required fields exist without allocating maps.
	for _, r := range required {
		v, exists := data[r]
		if !exists {
			addErr(errs, p.field(r), "required field missing")
			continue
		}
		if v == nil && !slices.Contains(nullable, r) {
			addErr(errs, p.field(r), "required field is null")
		}
	}

	// Validate each property that has a schema. Iterate whichever map is
	// smaller so sparse records on large schemas (e.g. FeedPost with 4 of 11
	// fields set) avoid probing absent optional properties.
	if len(data) <= len(props) {
		for name, v := range data {
			field, ok := props[name]
			if !ok {
				// Unknown keys: silently accepted (forward compatibility).
				continue
			}
			isNull := len(nullable) > 0 && slices.Contains(nullable, name)
			validateField(cat, nsid, p.field(name), field, v, isNull, errs)
		}
	} else {
		for name, field := range props {
			v, exists := data[name]
			if !exists {
				continue
			}
			isNull := len(nullable) > 0 && slices.Contains(nullable, name)
			validateField(cat, nsid, p.field(name), field, v, isNull, errs)
		}
	}
}
