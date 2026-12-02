package atmos

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseATURI_Valid(t *testing.T) {
	t.Parallel()
	for _, v := range loadTestVectors(t, "aturi_syntax_valid.txt") {
		t.Run(v, func(t *testing.T) {
			_, err := ParseATURI(v)
			require.NoError(t, err)
		})
	}
}

func TestParseATURI_Invalid(t *testing.T) {
	t.Parallel()
	for _, v := range loadTestVectors(t, "aturi_syntax_invalid.txt") {
		t.Run(v, func(t *testing.T) {
			_, err := ParseATURI(v)
			require.Error(t, err)
		})
	}
}

func TestATURI_Parts(t *testing.T) {
	t.Parallel()
	a, err := ParseATURI("at://did:plc:abc123/app.bsky.feed.post/tid123")
	require.NoError(t, err)
	require.Equal(t, ATIdentifier("did:plc:abc123"), a.Authority())
	require.Equal(t, NSID("app.bsky.feed.post"), a.Collection())
	require.Equal(t, RecordKey("tid123"), a.RecordKey())
	require.Equal(t, "app.bsky.feed.post/tid123", a.Path())
}

func TestATURI_AuthorityOnly(t *testing.T) {
	t.Parallel()
	a, err := ParseATURI("at://did:plc:abc123")
	require.NoError(t, err)
	require.Equal(t, ATIdentifier("did:plc:abc123"), a.Authority())
	require.Equal(t, NSID(""), a.Collection())
	require.Equal(t, RecordKey(""), a.RecordKey())
}

func TestATURI_Normalize(t *testing.T) {
	t.Parallel()
	a, err := ParseATURI("at://Alice.Bsky.Social/COM.Example.fooBar/tid123")
	require.NoError(t, err)
	require.Equal(t, ATURI("at://alice.bsky.social/com.example.fooBar/tid123"), a.Normalize())
}

func TestATURI_MarshalRoundTrip(t *testing.T) {
	t.Parallel()
	raw := "at://did:plc:testuser1234567890abcde/app.bsky.feed.post/3jqfcqzm3fo2j"
	u, err := ParseATURI(raw)
	require.NoError(t, err)
	b, err := u.MarshalText()
	require.NoError(t, err)
	require.Equal(t, raw, string(b))
	var u2 ATURI
	require.NoError(t, u2.UnmarshalText(b))
	require.Equal(t, u, u2)

	var bad ATURI
	require.Error(t, bad.UnmarshalText([]byte("not-an-aturi")))
}

func TestParseATURI_SpaceValid(t *testing.T) {
	t.Parallel()
	const space = "at:space/did:plc:asdf123/com.example.group/default"
	const rec = space + "/did:plc:user1/com.atproto.feed.post/abc123"

	t.Run("space ref", func(t *testing.T) {
		t.Parallel()
		u, err := ParseATURI(space)
		require.NoError(t, err)
		require.True(t, u.IsSpace())
		require.True(t, u.IsSpaceRef())
		ref, ok := u.SpaceRef()
		require.True(t, ok)
		require.Equal(t, SpaceRef(space), ref)
		require.Equal(t, DID("did:plc:asdf123"), u.SpaceDID())
		require.Equal(t, NSID("com.example.group"), u.SpaceType())
		require.Equal(t, RecordKey("default"), u.SpaceKey())
		_, hasAuthor := u.AuthorDID()
		require.False(t, hasAuthor)
		require.Equal(t, ATIdentifier(""), u.Authority())
		require.Equal(t, "", u.Path())
		require.Equal(t, NSID(""), u.Collection())
		require.Equal(t, RecordKey(""), u.RecordKey())
	})

	t.Run("space record URI", func(t *testing.T) {
		t.Parallel()
		u, err := ParseATURI(rec)
		require.NoError(t, err)
		require.True(t, u.IsSpace())
		require.False(t, u.IsSpaceRef())
		ref, ok := u.SpaceRef()
		require.True(t, ok)
		require.Equal(t, SpaceRef(space), ref)
		require.Equal(t, DID("did:plc:asdf123"), u.SpaceDID())
		require.Equal(t, NSID("com.example.group"), u.SpaceType())
		require.Equal(t, RecordKey("default"), u.SpaceKey())
		author, hasAuthor := u.AuthorDID()
		require.True(t, hasAuthor)
		require.Equal(t, DID("did:plc:user1"), author)
		require.Equal(t, ATIdentifier(""), u.Authority())
		require.Equal(t, "", u.Path())
		require.Equal(t, NSID("com.atproto.feed.post"), u.Collection())
		require.Equal(t, RecordKey("abc123"), u.RecordKey())
	})

	t.Run("public URI space accessors", func(t *testing.T) {
		t.Parallel()
		u, err := ParseATURI("at://did:plc:asdf123/com.atproto.feed.post/abc123")
		require.NoError(t, err)
		require.False(t, u.IsSpace())
		require.False(t, u.IsSpaceRef())
		_, ok := u.SpaceRef()
		require.False(t, ok)
		require.Equal(t, DID(""), u.SpaceDID())
		require.Equal(t, NSID(""), u.SpaceType())
		require.Equal(t, RecordKey(""), u.SpaceKey())
		author, hasAuthor := u.AuthorDID()
		require.True(t, hasAuthor)
		require.Equal(t, DID("did:plc:asdf123"), author)

		uHandle, err := ParseATURI("at://alice.bsky.social/com.atproto.feed.post/abc123")
		require.NoError(t, err)
		_, hasAuthor = uHandle.AuthorDID()
		require.False(t, hasAuthor)
	})
}

func TestParseATURI_SpaceInvalid(t *testing.T) {
	t.Parallel()
	const space = "at:space/did:plc:asdf123/com.example.group/default"
	invalid := []string{
		"at:space",
		"at:space/",
		"at:space/did:plc:asdf123",
		"at:space/did:plc:asdf123/com.example.group",
		"at:space/did:plc:asdf123/short/default",
		"at:space/user.bsky.social/com.example.group/default",
		"at:space//did:plc:asdf123/com.example.group/default",
		space + "/",
		space + "/user.bsky.social/com.atproto.feed.post/abc123",
		space + "/did:plc:user1",
		space + "/did:plc:user1/com.atproto.feed.post",
		space + "/did:plc:user1/com.atproto.feed.post/",
		space + "/did:plc:user1/com.atproto.feed.post/abc123/",
		space + "/did:plc:user1/com.atproto.feed.post/abc123/extra",
		space + "/did:plc:user1/short/abc123",
		space + "/did:plc:user1/com.atproto.feed.post/%%%",
		space + "/did:plc:user1/com.atproto.feed.post/..",
		"at:space/did:plc:asdf123/com.example.group/..",
		space + "?foo=bar",
		space + "#",
		space + "#/frag",
		"at://did:plc:asdf123/space/com.example.group/default",
		"ats://did:plc:asdf123/com.example.group/default",
	}
	for _, raw := range invalid {
		t.Run(raw, func(t *testing.T) {
			t.Parallel()
			_, err := ParseATURI(raw)
			require.Error(t, err)
		})
	}
}

func TestATURI_SpaceNormalize(t *testing.T) {
	t.Parallel()
	uRef, err := ParseATURI("at:space/did:plc:asdf123/COM.Example.myGroup/default")
	require.NoError(t, err)
	require.Equal(t, ATURI("at:space/did:plc:asdf123/com.example.myGroup/default"), uRef.Normalize())

	uRec, err := ParseATURI("at:space/did:plc:asdf123/COM.Example.myGroup/default/did:plc:user1/COM.Atproto.Feed.postItem/abc123")
	require.NoError(t, err)
	require.Equal(t, ATURI("at:space/did:plc:asdf123/com.example.myGroup/default/did:plc:user1/com.atproto.feed.postItem/abc123"), uRec.Normalize())
}
