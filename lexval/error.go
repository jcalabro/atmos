package lexval

import (
	"strconv"
	"strings"
)

// ValidationError is a single validation failure at a specific field path.
type ValidationError struct {
	Path    string // e.g. "embed.images[0].alt"
	Message string // e.g. "string exceeds maxLength 1000"
}

func (e *ValidationError) Error() string {
	return e.Path + ": " + e.Message
}

// multiError joins multiple validation errors.
type multiError []*ValidationError

func (m multiError) Error() string {
	var b strings.Builder
	for i, e := range m {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(e.Error())
	}
	return b.String()
}

// pathSeg represents one step in a validation path: either a named field
// (idx < 0) or an array element index (idx >= 0). Segments live in a
// stack-backed slice during traversal and are only formatted on error.
type pathSeg struct {
	name string
	idx  int
}

type path []pathSeg

func (p path) field(name string) path {
	return append(p, pathSeg{name: name, idx: -1})
}

func (p path) index(i int) path {
	return append(p, pathSeg{idx: i})
}

func (p *path) String() string {
	if p == nil || len(*p) == 0 {
		return ""
	}
	var b strings.Builder
	for i, seg := range *p {
		if seg.idx >= 0 {
			b.WriteByte('[')
			b.WriteString(strconv.Itoa(seg.idx))
			b.WriteByte(']')
		} else {
			if i > 0 {
				b.WriteByte('.')
			}
			b.WriteString(seg.name)
		}
	}
	return b.String()
}

func addErr(errs *[]*ValidationError, p path, msg string) {
	*errs = append(*errs, &ValidationError{Path: p.String(), Message: msg})
}
