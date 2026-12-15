package atmos

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

// referenceBCP47Regexp is the original @atproto/syntax regular expression,
// kept in tests as an oracle to verify ParseLanguage equivalence.
var referenceBCP47Regexp = regexp.MustCompile(`^((?P<grandfathered>(en-GB-oed|i-ami|i-bnn|i-default|i-enochian|i-hak|i-klingon|i-lux|i-mingo|i-navajo|i-pwn|i-tao|i-tay|i-tsu|sgn-BE-FR|sgn-BE-NL|sgn-CH-DE)|(art-lojban|cel-gaulish|no-bok|no-nyn|zh-guoyu|zh-hakka|zh-min|zh-min-nan|zh-xiang))|((?P<language>([A-Za-z]{2,3}(-(?P<extlang>[A-Za-z]{3}(-[A-Za-z]{3}){0,2}))?)|[A-Za-z]{4}|[A-Za-z]{5,8})(-(?P<script>[A-Za-z]{4}))?(-(?P<region>[A-Za-z]{2}|[0-9]{3}))?(-(?P<variant>[A-Za-z0-9]{5,8}|[0-9][A-Za-z0-9]{3}))*(-(?P<extension>[0-9A-WY-Za-wy-z](-[A-Za-z0-9]{2,8})+))*(-(?P<privateUseA>x(-[A-Za-z0-9]{1,8})+))?)|(?P<privateUseB>x(-[A-Za-z0-9]{1,8})+))$`)

func TestParseLanguage_Valid(t *testing.T) {
	t.Parallel()
	for _, v := range loadTestVectors(t, "language_syntax_valid.txt") {
		t.Run(v, func(t *testing.T) {
			t.Parallel()
			_, err := ParseLanguage(v)
			require.NoError(t, err)
		})
	}
}

func TestParseLanguage_Invalid(t *testing.T) {
	t.Parallel()
	for _, v := range loadTestVectors(t, "language_syntax_invalid.txt") {
		t.Run(v, func(t *testing.T) {
			t.Parallel()
			_, err := ParseLanguage(v)
			require.Error(t, err)
		})
	}
}

func TestParseLanguage_OracleEquivalence(t *testing.T) {
	t.Parallel()
	cases := []string{
		"", "e", "en", "eng", "abcd", "abcde", "abcdefgh", "abcdefghi",
		"en-US", "EN-us", "zh-Hans-CN", "zh-cmn-Hans-CN", "zh-a-b-c", "zh-a-b-c-d",
		"es-419", "sl-rozaj-biske-1994", "de-CH-1996", "sr-Latn-RS",
		"en-a-bbb-x-a-ccc", "en-0-abc-1-def", "en-a", "en-a-1", "en-a-12345678", "en-a-123456789",
		"x-whatever", "X-1-23456789", "X-1-2345678", "x-", "x", "-en", "en-", "en--US",
		"en-GB-oed", "EN-gb-OED", "en-GB-oed-x", "i-klingon", "I-KLINGON", "i-navajo", "i-bad",
		"sgn-BE-FR", "sgn-BE-NL", "sgn-CH-DE", "sgn-US-EN",
		"art-lojban", "cel-gaulish", "no-bok", "no-nyn", "zh-guoyu", "zh-hakka", "zh-min", "zh-min-nan", "zh-xiang",
		"zh-min-nan-x-priv", "zh-min-x", "en-ÜS", "en\x00",
	}
	cases = append(cases, loadTestVectors(t, "language_syntax_valid.txt")...)
	cases = append(cases, loadTestVectors(t, "language_syntax_invalid.txt")...)

	for _, tc := range cases {
		wantValid := referenceBCP47Regexp.MatchString(tc)
		got, err := ParseLanguage(tc)
		if wantValid {
			require.NoError(t, err, "expected valid for %q", tc)
			require.Equal(t, Language(tc), got)
		} else {
			require.Error(t, err, "expected invalid for %q", tc)
		}
	}
}

func FuzzParseLanguageOracle(f *testing.F) {
	for _, s := range []string{
		"", "en", "x-0", "en-US", "zh-cmn-Hans-CN", "sl-rozaj-1994",
		"en-a-bbb-x-priv", "x-private", "i-klingon", "zh-min-nan", "sgn-CH-DE",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		want := referenceBCP47Regexp.MatchString(s)
		_, err := ParseLanguage(s)
		require.Equal(t, want, err == nil, "mismatch on %q: err=%v", s, err)
	})
}

func TestLanguage_MarshalRoundTrip(t *testing.T) {
	t.Parallel()
	raw := "en-US"
	l, err := ParseLanguage(raw)
	require.NoError(t, err)
	b, err := l.MarshalText()
	require.NoError(t, err)
	require.Equal(t, raw, string(b))
	var l2 Language
	require.NoError(t, l2.UnmarshalText(b))
	require.Equal(t, l, l2)

	var bad Language
	require.Error(t, bad.UnmarshalText([]byte("")))
}
