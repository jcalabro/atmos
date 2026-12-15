package lexval

import (
	"encoding/binary"
	"fmt"
	"slices"
	"unsafe"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/lexicon"
	"github.com/rivo/uniseg"
)

// graphemeClusterCount returns the Unicode UAX #29 grapheme cluster count of s.
// For pure-ASCII strings (every byte < 0x80), UAX #29 rules GB3–GB5 and GB999
// collapse to: every ASCII byte is 1 grapheme cluster except "\r\n" pairs which
// form a single cluster (GB3: CR × LF). Scanning 8 bytes at a time via SWAR
// avoids uniseg state-machine overhead on the overwhelmingly common ASCII path.
func graphemeClusterCount(s string) int {
	n := len(s)
	if n == 0 {
		return 0
	}
	b := unsafe.Slice(unsafe.StringData(s), n)
	i := 0
	hasCR := false
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(b[i:])
		if w&0x8080808080808080 != 0 {
			return uniseg.GraphemeClusterCount(s)
		}
		// SWAR zero-byte check on (w ^ '\r') to detect any '\r' in 8 bytes.
		x := w ^ 0x0d0d0d0d0d0d0d0d
		if ((x - 0x0101010101010101) & ^x & 0x8080808080808080) != 0 {
			hasCR = true
		}
	}
	for ; i < n; i++ {
		if b[i] >= 0x80 {
			return uniseg.GraphemeClusterCount(s)
		}
		if b[i] == '\r' {
			hasCR = true
		}
	}
	if !hasCR {
		return n
	}
	crlf := 0
	for j := 0; j+1 < n; j++ {
		if b[j] == '\r' && b[j+1] == '\n' {
			crlf++
			j++
		}
	}
	return n - crlf
}

func validateString(p path, f *lexicon.Field, val any, errs *[]*ValidationError) {
	s, ok := val.(string)
	if !ok {
		addErr(errs, p, fmt.Sprintf("expected string, got %T", val))
		return
	}

	if f.Const != nil {
		if cs, ok := f.Const.(string); ok && s != cs {
			addErr(errs, p, fmt.Sprintf("expected const %q", cs))
		}
	}

	if len(f.Enum) > 0 {
		found := slices.Contains(f.Enum, s)
		if !found {
			addErr(errs, p, fmt.Sprintf("value %q not in enum", s))
		}
	}

	if f.MaxLength > 0 && len(s) > f.MaxLength {
		addErr(errs, p, fmt.Sprintf("string length %d exceeds maxLength %d", len(s), f.MaxLength))
	}

	if f.MinLength > 0 && len(s) < f.MinLength {
		addErr(errs, p, fmt.Sprintf("string length %d below minLength %d", len(s), f.MinLength))
	}

	if f.MaxGraphemes > 0 || f.MinGraphemes > 0 {
		gc := graphemeClusterCount(s)
		if f.MaxGraphemes > 0 && gc > f.MaxGraphemes {
			addErr(errs, p, fmt.Sprintf("grapheme count %d exceeds maxGraphemes %d", gc, f.MaxGraphemes))
		}
		if f.MinGraphemes > 0 && gc < f.MinGraphemes {
			addErr(errs, p, fmt.Sprintf("grapheme count %d below minGraphemes %d", gc, f.MinGraphemes))
		}
	}

	if f.Format != "" {
		validateStringFormat(p, f.Format, s, errs)
	}
}

func validateStringFormat(p path, format, s string, errs *[]*ValidationError) {
	var err error
	switch format {
	case "did":
		_, err = atmos.ParseDID(s)
	case "handle":
		_, err = atmos.ParseHandle(s)
	case "at-uri":
		_, err = atmos.ParseATURI(s)
	case "space-ref":
		_, err = atmos.ParseSpaceRef(s)
	case "at-identifier":
		_, err = atmos.ParseATIdentifier(s)
	case "nsid":
		_, err = atmos.ParseNSID(s)
	case "cid":
		_, err = cbor.ParseCIDString(s)
	case "datetime":
		// Use the lenient lexicon datetime check (matching the canonical TS
		// validator's isDatetimeStringLenient), NOT the strict ParseDatetime.
		// The strict parser rejects calendar rollovers (e.g. Feb 31) that a
		// TS-based PDS accepts and serves, so using it here would reject real
		// network records during validation.
		err = atmos.ValidateDatetimeLexicon(s)
	case "tid":
		_, err = atmos.ParseTID(s)
	case "record-key":
		_, err = atmos.ParseRecordKey(s)
	case "uri":
		_, err = atmos.ParseURI(s)
	case "language":
		_, err = atmos.ParseLanguage(s)
	default:
		// Unknown format: skip for forward compatibility.
		return
	}
	if err != nil {
		addErr(errs, p, fmt.Sprintf("invalid %s format: %v", format, err))
	}
}
