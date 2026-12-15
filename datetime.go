package atmos

import (
	"strings"
	"time"
)

// AtprotoDatetimeLayout is the preferred output format for AT Protocol datetimes:
// fixed millisecond precision matching JavaScript's Date.toISOString(). Fixed
// (rather than trailing-zero-trimmed) precision keeps serialized timestamps
// lexicographically sortable.
const AtprotoDatetimeLayout = "2006-01-02T15:04:05.000Z"

// Datetime represents an AT Protocol datetime (RFC 3339 subset).
type Datetime string

var daysPerMonth = [13]uint8{0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}

func isLeapYear(year int) bool {
	return year%4 == 0 && (year%100 != 0 || year%400 == 0)
}

func daysInMonth(year, month int) int {
	if month == 2 && isLeapYear(year) {
		return 29
	}
	return int(daysPerMonth[month])
}

// ParseDatetime validates and returns a Datetime (strict).
func ParseDatetime(raw string) (Datetime, error) {
	if err := validateDatetime(raw, false); err != nil {
		return "", err
	}
	return Datetime(raw), nil
}

// ParseDatetimeLenient tries strict parsing first, then attempts fixes for common issues.
func ParseDatetimeLenient(raw string) (Datetime, error) {
	if d, err := ParseDatetime(raw); err == nil {
		return d, nil
	}

	fixed := raw

	// Convert -00:00 to +00:00.
	if strings.HasSuffix(fixed, "-00:00") {
		fixed = fixed[:len(fixed)-6] + "+00:00"
	}

	// Convert -0000 or +0000 to +00:00.
	if strings.HasSuffix(fixed, "-0000") || strings.HasSuffix(fixed, "+0000") {
		fixed = fixed[:len(fixed)-5] + "+00:00"
	}

	// Append Z if no timezone detected.
	if !hasTimezone(fixed) {
		fixed += "Z"
	}

	return ParseDatetime(fixed)
}

// DatetimeNow returns the current time as a Datetime.
func DatetimeNow() Datetime {
	return Datetime(time.Now().UTC().Format(AtprotoDatetimeLayout))
}

// Time converts the Datetime to a time.Time.
func (d Datetime) Time() time.Time {
	t, _ := time.Parse(time.RFC3339Nano, string(d))
	return t
}

func (d Datetime) String() string {
	return string(d)
}

func (d Datetime) MarshalText() ([]byte, error) {
	return []byte(d), nil
}

func (d *Datetime) UnmarshalText(b []byte) error {
	parsed, err := ParseDatetime(string(b))
	if err != nil {
		return err
	}
	*d = parsed
	return nil
}

// ValidateDatetimeLexicon reports whether s is acceptable as a lexicon
// "datetime" format value, matching the canonical TS lexicon validator
// (isDatetimeStringLenient). It is intentionally more lenient than
// [ParseDatetime]: it accepts syntactically well-formed datetimes whose
// day-of-month would roll over (Feb 31, etc.), since the reference stack does.
// It still rejects "-00:00", over-length input, and (after parsing) datetimes
// whose UTC-normalized year falls outside 0000–9999.
func ValidateDatetimeLexicon(s string) error {
	return validateDatetime(s, true)
}

// validateDatetime validates RFC 3339 ATProto datetime syntax and semantics in a
// single zero-allocation pass without regexp or time.Parse.
func validateDatetime(raw string, lenient bool) error {
	n := len(raw)
	if n == 0 {
		return syntaxErr("Datetime", raw, "empty")
	}
	if n > 64 {
		return syntaxErr("Datetime", raw, "too long")
	}
	if n < 20 { // Minimum: "0000-01-01T00:00:00Z"
		return syntaxErr("Datetime", raw, "too short")
	}

	_ = raw[19]
	y0, y1, y2, y3 := raw[0]-'0', raw[1]-'0', raw[2]-'0', raw[3]-'0'
	if y0 > 9 || y1 > 9 || y2 > 9 || y3 > 9 {
		return syntaxErr("Datetime", raw, "invalid year")
	}
	if raw[4] != '-' {
		return syntaxErr("Datetime", raw, "expected '-' after year")
	}
	m0, m1 := raw[5]-'0', raw[6]-'0'
	if m0 > 9 || m1 > 9 {
		return syntaxErr("Datetime", raw, "invalid month")
	}
	if raw[7] != '-' {
		return syntaxErr("Datetime", raw, "expected '-' after month")
	}
	d0, d1 := raw[8]-'0', raw[9]-'0'
	if d0 > 9 || d1 > 9 {
		return syntaxErr("Datetime", raw, "invalid day")
	}
	if raw[10] != 'T' {
		return syntaxErr("Datetime", raw, "expected 'T' separator")
	}
	h0, h1 := raw[11]-'0', raw[12]-'0'
	if h0 > 9 || h1 > 9 {
		return syntaxErr("Datetime", raw, "invalid hour")
	}
	if raw[13] != ':' {
		return syntaxErr("Datetime", raw, "expected ':' after hour")
	}
	min0, min1 := raw[14]-'0', raw[15]-'0'
	if min0 > 9 || min1 > 9 {
		return syntaxErr("Datetime", raw, "invalid minute")
	}
	if raw[16] != ':' {
		return syntaxErr("Datetime", raw, "expected ':' after minute")
	}
	s0, s1 := raw[17]-'0', raw[18]-'0'
	if s0 > 9 || s1 > 9 {
		return syntaxErr("Datetime", raw, "invalid second")
	}

	year := int(y0)*1000 + int(y1)*100 + int(y2)*10 + int(y3)
	month := int(m0)*10 + int(m1)
	day := int(d0)*10 + int(d1)
	hour := int(h0)*10 + int(h1)
	minute := int(min0)*10 + int(min1)
	second := int(s0)*10 + int(s1)

	i := 19
	if raw[i] == '.' {
		i++
		fracStart := i
		for i < n && raw[i]-'0' <= 9 {
			i++
		}
		if i == fracStart {
			return syntaxErr("Datetime", raw, "invalid fractional seconds")
		}
	}

	if i >= n {
		return syntaxErr("Datetime", raw, "missing timezone")
	}

	tzOffsetMin := 0
	switch raw[i] {
	case 'Z':
		i++
	case '+', '-':
		sign := 1
		if raw[i] == '-' {
			if raw[i:] == "-00:00" {
				return syntaxErr("Datetime", raw, "-00:00 not allowed, use +00:00 or Z")
			}
			sign = -1
		}
		i++
		if i+5 > n {
			return syntaxErr("Datetime", raw, "incomplete timezone offset")
		}
		th0, th1 := raw[i]-'0', raw[i+1]-'0'
		if th0 > 9 || th1 > 9 {
			return syntaxErr("Datetime", raw, "invalid timezone hour")
		}
		offHour := int(th0)*10 + int(th1)
		if offHour > 23 {
			return syntaxErr("Datetime", raw, "timezone hour out of range")
		}
		if raw[i+2] != ':' {
			return syntaxErr("Datetime", raw, "expected ':' in timezone offset")
		}
		tm0, tm1 := raw[i+3]-'0', raw[i+4]-'0'
		if tm0 > 9 || tm1 > 9 {
			return syntaxErr("Datetime", raw, "invalid timezone minute")
		}
		offMin := int(tm0)*10 + int(tm1)
		if offMin > 59 {
			return syntaxErr("Datetime", raw, "timezone minute out of range")
		}
		tzOffsetMin = sign * (offHour*60 + offMin)
		i += 5
	default:
		return syntaxErr("Datetime", raw, "invalid timezone")
	}

	if i != n {
		return syntaxErr("Datetime", raw, "trailing characters")
	}

	if lenient {
		if month < 1 || month > 12 || day > 31 || hour > 23 || minute > 59 || second > 60 {
			return syntaxErr("Datetime", raw, "not a valid datetime format")
		}
		// Bound UTC-normalized year to 0000–9999 when calendar date is valid.
		if day >= 1 && day <= daysInMonth(year, month) && second <= 59 {
			utcMin := hour*60 + minute - tzOffsetMin
			if (year == 0 && month == 1 && day == 1 && utcMin < 0) ||
				(year == 9999 && month == 12 && day == 31 && utcMin >= 24*60) {
				return syntaxErr("Datetime", raw, "year out of range 0000–9999")
			}
		}
		return nil
	}

	// Strict semantic validation matching time.Parse(time.RFC3339Nano, raw).
	if month < 1 || month > 12 || hour > 23 || minute > 59 || second > 59 {
		return syntaxErr("Datetime", raw, "invalid datetime")
	}
	if day < 1 || day > daysInMonth(year, month) {
		return syntaxErr("Datetime", raw, "invalid datetime")
	}

	utcMin := hour*60 + minute - tzOffsetMin
	if year == 0 && month == 1 && day == 1 && utcMin < 0 {
		return syntaxErr("Datetime", raw, "date before year 0000")
	}
	if year == 9999 && month == 12 && day == 31 && utcMin >= 24*60 {
		return syntaxErr("Datetime", raw, "year after 9999")
	}

	return nil
}

func hasTimezone(s string) bool {
	if len(s) == 0 {
		return false
	}
	if s[len(s)-1] == 'Z' {
		return true
	}
	// Check for +hh:mm or -hh:mm at end.
	if len(s) >= 6 {
		c := s[len(s)-6]
		if c == '+' || c == '-' {
			return true
		}
	}
	return false
}
