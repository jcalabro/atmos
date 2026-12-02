package lexval

import (
	"testing"

	"github.com/jcalabro/atmos/lexicon"
	"github.com/stretchr/testify/require"
)

func TestValidateString_SpaceRefAndSpaceATURI(t *testing.T) {
	t.Parallel()
	cat := lexicon.NewCatalog()

	spaceRefField := &lexicon.Field{Type: "string", Format: "space-ref"}
	atURIField := &lexicon.Field{Type: "string", Format: "at-uri"}

	const (
		validSpaceRef = "at:space/did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.space.bookmarks/self"
		validSpaceRec = validSpaceRef + "/did:plc:ewvi7nxzyoun6zhxrhs64oiz/org.example.post/3l9k2xyz98765"
		validPublic   = "at://did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.feed.post/3l9k2xyz98765"
	)

	require.NoError(t, ValidateValue(cat, "org.example.test", spaceRefField, validSpaceRef))
	require.Error(t, ValidateValue(cat, "org.example.test", spaceRefField, validSpaceRec))
	require.Error(t, ValidateValue(cat, "org.example.test", spaceRefField, validPublic))
	require.Error(t, ValidateValue(cat, "org.example.test", spaceRefField, "ats://did:plc:abc/org.example.s/self"))

	require.NoError(t, ValidateValue(cat, "org.example.test", atURIField, validSpaceRef))
	require.NoError(t, ValidateValue(cat, "org.example.test", atURIField, validSpaceRec))
	require.NoError(t, ValidateValue(cat, "org.example.test", atURIField, validPublic))
	require.Error(t, ValidateValue(cat, "org.example.test", atURIField, "at:space/did:plc:abc/org.example.s"))
}
