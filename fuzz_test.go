package atmos

import "testing"

// FuzzParseDID tests that DID parsing never panics and round-trips.
func FuzzParseDID(f *testing.F) {
	f.Add("did:plc:abc123def456ghij")
	f.Add("did:web:example.com")
	f.Add("")
	f.Add("did:")
	f.Add("not-a-did")

	f.Fuzz(func(t *testing.T, s string) {
		d, err := ParseDID(s)
		if err != nil {
			return
		}
		if d.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", d.String(), s)
		}
	})
}

// FuzzParseHandle tests that handle parsing never panics and round-trips.
func FuzzParseHandle(f *testing.F) {
	f.Add("user.bsky.social")
	f.Add("example.com")
	f.Add("")
	f.Add(".")

	f.Fuzz(func(t *testing.T, s string) {
		h, err := ParseHandle(s)
		if err != nil {
			return
		}
		if h.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", h.String(), s)
		}
	})
}

// FuzzParseNSID tests that NSID parsing never panics and round-trips.
func FuzzParseNSID(f *testing.F) {
	f.Add("app.bsky.feed.post")
	f.Add("com.example.record")
	f.Add("")
	f.Add("a.b")

	f.Fuzz(func(t *testing.T, s string) {
		n, err := ParseNSID(s)
		if err != nil {
			return
		}
		if n.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", n.String(), s)
		}
	})
}

// FuzzParseATURI tests that AT-URI parsing never panics and round-trips.
func FuzzParseATURI(f *testing.F) {
	f.Add("at://did:plc:abc123/app.bsky.feed.post/tid")
	f.Add("at://user.bsky.social")
	f.Add("at:space/did:plc:asdf123/com.example.group/default")
	f.Add("at:space/did:plc:asdf123/com.example.group/default/did:plc:user1/com.atproto.feed.post/abc123")
	f.Add("")
	f.Add("at://")
	f.Add("at:space/")

	f.Fuzz(func(t *testing.T, s string) {
		a, err := ParseATURI(s)
		if err != nil {
			return
		}
		if a.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", a.String(), s)
		}
		norm := a.Normalize()
		if _, err := ParseATURI(string(norm)); err != nil {
			t.Fatalf("normalized ATURI %q invalid: %v", norm, err)
		}
		if norm.Normalize() != norm {
			t.Fatalf("Normalize not idempotent: %q vs %q", norm, norm.Normalize())
		}
		if a.IsSpaceRef() {
			if _, err := ParseSpaceRef(s); err != nil {
				t.Fatalf("IsSpaceRef true for %q but ParseSpaceRef failed: %v", s, err)
			}
		}
	})
}

// FuzzParseSpaceRef tests that SpaceRef parsing never panics and round-trips.
func FuzzParseSpaceRef(f *testing.F) {
	f.Add("at:space/did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.space.bookmarks/self")
	f.Add("at:space/did:web:group.example.com/org.example.forum/3l9k2abc4def5")
	f.Add("at:space/did:plc:asdf123/com.example.group/default/did:plc:user1/com.atproto.feed.post/abc123")
	f.Add("at://did:plc:abc123/app.bsky.feed.post/tid")
	f.Add("")

	f.Fuzz(func(t *testing.T, s string) {
		ref, err := ParseSpaceRef(s)
		if err != nil {
			return
		}
		if ref.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", ref.String(), s)
		}
		u, err := ParseATURI(s)
		if err != nil {
			t.Fatalf("valid SpaceRef %q rejected by ParseATURI: %v", s, err)
		}
		if !u.IsSpace() || !u.IsSpaceRef() {
			t.Fatalf("expected IsSpace && IsSpaceRef for %q", s)
		}
		gotRef, ok := u.SpaceRef()
		if !ok || gotRef != ref {
			t.Fatalf("ATURI.SpaceRef mismatch: %q != %q", gotRef, ref)
		}
		norm := ref.Normalize()
		if _, err := ParseSpaceRef(string(norm)); err != nil {
			t.Fatalf("normalized SpaceRef %q invalid: %v", norm, err)
		}
		if norm.Normalize() != norm {
			t.Fatalf("Normalize not idempotent: %q vs %q", norm, norm.Normalize())
		}
	})
}

// FuzzParseTID tests that TID parsing never panics and round-trips.
func FuzzParseTID(f *testing.F) {
	f.Add("3jqfcqzm3fo2j")
	f.Add("2222222222222")
	f.Add("")
	f.Add("zzzzzzzzzzzzz")

	f.Fuzz(func(t *testing.T, s string) {
		tid, err := ParseTID(s)
		if err != nil {
			return
		}
		if tid.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", tid.String(), s)
		}
	})
}

// FuzzParseRecordKey tests that record key parsing never panics.
func FuzzParseRecordKey(f *testing.F) {
	f.Add("3jqfcqzm3fo2j")
	f.Add("self")
	f.Add("")
	f.Add(".")
	f.Add("..")

	f.Fuzz(func(t *testing.T, s string) {
		rk, err := ParseRecordKey(s)
		if err != nil {
			return
		}
		if rk.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", rk.String(), s)
		}
	})
}

// FuzzParseDatetime tests that datetime parsing never panics and that
// successfully parsed values can be re-parsed from their String() output.
func FuzzParseDatetime(f *testing.F) {
	f.Add("2024-01-15T12:00:00Z")
	f.Add("2024-01-15T12:00:00.000Z")
	f.Add("2024-01-15T12:00:00+05:30")
	f.Add("")
	f.Add("not-a-date")

	f.Fuzz(func(t *testing.T, s string) {
		dt, err := ParseDatetime(s)
		if err != nil {
			return
		}
		// The String() output should itself be parseable.
		_, err = ParseDatetime(dt.String())
		if err != nil {
			t.Fatalf("round-trip parse failed: %v (original=%q, string=%q)", err, s, dt.String())
		}
	})
}

// FuzzParseLanguage tests that language tag parsing never panics and round-trips.
func FuzzParseLanguage(f *testing.F) {
	f.Add("en")
	f.Add("en-US")
	f.Add("zh-Hant-TW")
	f.Add("")

	f.Fuzz(func(t *testing.T, s string) {
		lang, err := ParseLanguage(s)
		if err != nil {
			return
		}
		if lang.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", lang.String(), s)
		}
	})
}

// FuzzParseURI tests that URI parsing never panics and round-trips.
func FuzzParseURI(f *testing.F) {
	f.Add("https://example.com")
	f.Add("http://example.com/path?query=1#fragment")
	f.Add("")
	f.Add(":")

	f.Fuzz(func(t *testing.T, s string) {
		u, err := ParseURI(s)
		if err != nil {
			return
		}
		if u.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", u.String(), s)
		}
	})
}

// FuzzParseATIdentifier tests that ATIdentifier parsing never panics, round-trips,
// and maintains DID/Handle type consistency.
func FuzzParseATIdentifier(f *testing.F) {
	f.Add("did:plc:abc123def456ghij")
	f.Add("did:web:example.com")
	f.Add("user.bsky.social")
	f.Add("example.com")
	f.Add("")
	f.Add("did:")

	f.Fuzz(func(t *testing.T, s string) {
		id, err := ParseATIdentifier(s)
		if err != nil {
			return
		}
		if id.String() != s {
			t.Fatalf("round-trip mismatch: %q vs %q", id.String(), s)
		}
		// Type consistency: exactly one of IsDID/IsHandle must be true.
		if id.IsDID() == id.IsHandle() {
			t.Fatalf("IsDID=%v IsHandle=%v for %q — expected exactly one", id.IsDID(), id.IsHandle(), s)
		}
	})
}

// FuzzParseRepoPath tests that repo path parsing never panics and round-trips.
func FuzzParseRepoPath(f *testing.F) {
	f.Add("app.bsky.feed.post/3jqfcqzm3fo2j")
	f.Add("com.example.record/self")
	f.Add("")
	f.Add("/")
	f.Add("a/b/c")
	f.Add("app.bsky.feed.post/")

	f.Fuzz(func(t *testing.T, s string) {
		nsid, rkey, err := ParseRepoPath(s)
		if err != nil {
			return
		}
		reconstructed := nsid.String() + "/" + rkey.String()
		if reconstructed != s {
			t.Fatalf("round-trip mismatch: %q vs %q", reconstructed, s)
		}
	})
}
