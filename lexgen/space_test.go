package lexgen

import (
	"encoding/json"
	"testing"

	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/lexicon"
	"github.com/stretchr/testify/require"
)

func TestGenerate_SpaceAndPermissionSetAndProcParams(t *testing.T) {
	t.Parallel()

	spaceSchema, err := lexicon.Parse([]byte(`{
		"lexicon": 1,
		"id": "org.example.forum",
		"defs": {
			"main": {
				"type": "space",
				"key": "tid",
				"collections": ["org.example.post", "com.atproto.label.record"]
			}
		}
	}`))
	require.NoError(t, err)

	permSchema, err := lexicon.Parse([]byte(`{
		"lexicon": 1,
		"id": "org.example.authForum",
		"defs": {
			"main": {
				"type": "permission-set",
				"permissions": [
					{"type": "permission", "resource": "space", "spaceType": "org.example.forum"}
				]
			}
		}
	}`))
	require.NoError(t, err)

	procWithParams, err := lexicon.Parse([]byte(`{
		"lexicon": 1,
		"id": "org.example.doThing",
		"defs": {
			"main": {
				"type": "procedure",
				"parameters": {
					"type": "params",
					"required": ["space"],
					"properties": {
						"space": {"type": "string", "format": "space-ref"}
					}
				},
				"input": {
					"encoding": "application/vnd.dasl.star"
				}
			}
		}
	}`))
	require.NoError(t, err)

	cat := lexicon.NewCatalog()
	require.NoError(t, cat.AddAll([]*lexicon.Schema{spaceSchema, permSchema, procWithParams}))
	require.NoError(t, cat.Resolve())

	cfg := &Config{
		Packages: []PackageConfig{
			{Prefix: "org.example", Package: "example", OutDir: "api/example", Import: "example.com/api/example"},
		},
	}
	files, err := Generate(cfg, cat)
	require.NoError(t, err)

	forumSrc := string(files["api/example/exampleforum.go"])
	require.Contains(t, forumSrc, `NSIDExampleForum = "org.example.forum"`)
	require.Contains(t, forumSrc, `func ExampleForum_Collections() []string`)
	require.Contains(t, forumSrc, `"com.atproto.label.record"`)

	permSrc := string(files["api/example/exampleauthforum.go"])
	require.Contains(t, permSrc, `NSIDExampleAuthForum = "org.example.authForum"`)

	procSrc := string(files["api/example/exampledothing.go"])
	require.Contains(t, procSrc, `params["space"] = space`)
	require.Contains(t, procSrc, `c.Do(ctx, "POST", "org.example.doThing", contentType, params, body, nil)`)
}

func TestGeneratedSpaceTypes_OptionalBytesAndEmptyPolicy(t *testing.T) {
	t.Parallel()

	// Optional "bytes" field (data) on SpaceListSpaces_SpaceView tolerates JSON null and omission.
	var view comatproto.SpaceListSpaces_SpaceView
	require.NoError(t, json.Unmarshal([]byte(`{"space":"at:space/did:plc:abc/org.example.s/self","data":null}`), &view))
	require.Nil(t, view.Data)

	// CBOR null on optional bytes field also succeeds.
	rawCBOR, err := cbor.Marshal(map[string]any{
		"space": "at:space/did:plc:abc/org.example.s/self",
		"data":  nil,
	})
	require.NoError(t, err)
	var viewCBOR comatproto.SpaceListSpaces_SpaceView
	require.NoError(t, viewCBOR.UnmarshalCBOR(rawCBOR))
	require.Nil(t, viewCBOR.Data)

	// Empty object schema (com.atproto.personalspace.policy) roundtrips in JSON & CBOR.
	var pol comatproto.PersonalspacePolicy
	b, err := json.Marshal(&pol)
	require.NoError(t, err)
	require.Equal(t, `{}`, string(b))
	require.NoError(t, json.Unmarshal(b, &pol))

	cb, err := pol.MarshalCBOR()
	require.NoError(t, err)
	require.NoError(t, pol.UnmarshalCBOR(cb))
}
