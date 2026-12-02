package atmos

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseSpaceRef_Valid(t *testing.T) {
	t.Parallel()
	valid := []string{
		"at:space/did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.space.bookmarks/self",
		"at:space/did:web:group.example.com/org.example.forum/3l9k2abc4def5",
		"at:space/did:plc:asdf123/com.example.group/default",
		"at:space/did:web:localhost%3A2583/com.example.space/my_key-1.2:3~",
		"at:space/did:plc:abc123/COM.Example.MySpace/self",
		"at:space/did:plc:abc123/com.example.group/" + strings.Repeat("a", 512),
	}
	for _, raw := range valid {
		t.Run(raw, func(t *testing.T) {
			t.Parallel()
			ref, err := ParseSpaceRef(raw)
			require.NoError(t, err)
			require.Equal(t, raw, ref.String())
			require.NoError(t, ref.Validate())
		})
	}
}

func TestParseSpaceRef_Invalid(t *testing.T) {
	t.Parallel()
	const validSpace = "at:space/did:plc:asdf123/com.example.group/default"
	invalid := []string{
		"",
		"at:space",
		"at:space/",
		"at:space/did:plc:asdf123",
		"at:space/did:plc:asdf123/com.example.group",
		"at:space/did:plc:asdf123/com.example.group/",
		"at:space/did:plc:asdf123/short/default",
		"at:space/user.bsky.social/com.example.group/default",
		"at:space//did:plc:asdf123/com.example.group/default",
		"at:space/did:plc:asdf123//default",
		"at:space/did:plc:asdf123/com.example.group/.",
		"at:space/did:plc:asdf123/com.example.group/..",
		"at:space/did:plc:asdf123/com.example.group/%%%",
		"at:space/did:plc:asdf123/com.example.group/" + strings.Repeat("a", 513),
		"ats://did:plc:asdf123/com.example.group/default",
		"at://did:plc:asdf123/com.example.group/default",
		"AT:space/did:plc:asdf123/com.example.group/default",
		" " + validSpace,
		validSpace + " ",
		validSpace + "/",
		validSpace + "?foo=bar",
		validSpace + "#/frag",
		validSpace + "#",
		validSpace + "/did:plc:user1",
		validSpace + "/did:plc:user1/com.atproto.feed.post/abc123",
		"at:space/did:plc:asdf123/com.example.group/" + strings.Repeat("a", 8192),
	}
	for _, raw := range invalid {
		name := raw
		if len(name) > 64 {
			name = name[:64] + "..."
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := ParseSpaceRef(raw)
			require.Error(t, err)
		})
	}
}

func TestSpaceRef_PartsAndNormalize(t *testing.T) {
	t.Parallel()
	ref, err := ParseSpaceRef("at:space/did:plc:asdf123/COM.Example.myGroup/3l9k2abc")
	require.NoError(t, err)
	require.Equal(t, DID("did:plc:asdf123"), ref.SpaceDID())
	require.Equal(t, NSID("COM.Example.myGroup"), ref.SpaceType())
	require.Equal(t, RecordKey("3l9k2abc"), ref.SpaceKey())
	require.Equal(t, SpaceRef("at:space/did:plc:asdf123/com.example.myGroup/3l9k2abc"), ref.Normalize())

	// Zero / invalid SpaceRef accessors return empty strings without panicking.
	var zero SpaceRef
	require.Equal(t, DID(""), zero.SpaceDID())
	require.Equal(t, NSID(""), zero.SpaceType())
	require.Equal(t, RecordKey(""), zero.SpaceKey())
	require.Equal(t, SpaceRef(""), zero.Normalize())
	require.Error(t, zero.Validate())
}

func TestNewSpaceRef_AndRecordURI(t *testing.T) {
	t.Parallel()
	ref, err := NewSpaceRef("did:plc:asdf123", "com.example.group", "default")
	require.NoError(t, err)
	require.Equal(t, SpaceRef("at:space/did:plc:asdf123/com.example.group/default"), ref)

	_, err = NewSpaceRef("user.bsky.social", "com.example.group", "default")
	require.Error(t, err)
	_, err = NewSpaceRef("did:plc:asdf123", "short", "default")
	require.Error(t, err)
	_, err = NewSpaceRef("did:plc:asdf123", "com.example.group", "..")
	require.Error(t, err)

	uri, err := ref.RecordURI("did:plc:user1", "com.atproto.feed.post", "abc123")
	require.NoError(t, err)
	require.Equal(t, ATURI("at:space/did:plc:asdf123/com.example.group/default/did:plc:user1/com.atproto.feed.post/abc123"), uri)

	_, err = ref.RecordURI("user.bsky.social", "com.atproto.feed.post", "abc123")
	require.Error(t, err)
	_, err = ref.RecordURI("did:plc:user1", "short", "abc123")
	require.Error(t, err)
	_, err = ref.RecordURI("did:plc:user1", "com.atproto.feed.post", "..")
	require.Error(t, err)
	_, err = SpaceRef("invalid").RecordURI("did:plc:user1", "com.atproto.feed.post", "abc123")
	require.Error(t, err)
}

func TestSpaceRef_MarshalRoundTrip(t *testing.T) {
	t.Parallel()
	raw := "at:space/did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.space.bookmarks/self"
	ref, err := ParseSpaceRef(raw)
	require.NoError(t, err)
	b, err := ref.MarshalText()
	require.NoError(t, err)
	require.Equal(t, raw, string(b))

	var ref2 SpaceRef
	require.NoError(t, ref2.UnmarshalText(b))
	require.Equal(t, ref, ref2)

	var bad SpaceRef
	require.Error(t, bad.UnmarshalText([]byte("at://did:plc:abc123")))
}

//nolint:paralleltest // AllocsPerRun cannot run under t.Parallel
func TestParseSpaceRef_ZeroAllocs(t *testing.T) {
	raw := "at:space/did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.space.bookmarks/self"
	allocs := testing.AllocsPerRun(100, func() {
		_, err := ParseSpaceRef(raw)
		if err != nil {
			t.Fatal(err)
		}
	})
	require.Zero(t, allocs)
}

func BenchmarkParseSpaceRef(b *testing.B) {
	raw := "at:space/did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.space.bookmarks/self"
	b.ReportAllocs()
	for b.Loop() {
		_, err := ParseSpaceRef(raw)
		if err != nil {
			b.Fatal(err)
		}
	}
}
