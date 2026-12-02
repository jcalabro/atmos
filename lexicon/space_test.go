package lexicon

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParse_SpaceDef(t *testing.T) {
	t.Parallel()

	t.Run("valid space def with external collections", func(t *testing.T) {
		t.Parallel()
		raw := `{
			"lexicon": 1,
			"id": "org.example.forum",
			"defs": {
				"main": {
					"type": "space",
					"key": "tid",
					"title": "Example Forum",
					"title:lang": {"ja": "フォーラム", "en-US": "Forum"},
					"collections": [
						"org.example.post",
						"org.example.reply",
						"com.atproto.label.record"
					]
				}
			}
		}`
		s, err := Parse([]byte(raw))
		require.NoError(t, err)
		main := s.Defs["main"]
		require.NotNil(t, main)
		require.Equal(t, "space", main.Type)
		require.Equal(t, "tid", main.Key)
		require.Equal(t, "Example Forum", main.Title)
		require.Equal(t, "フォーラム", main.TitleLang["ja"])
		require.Equal(t, []string{"org.example.post", "org.example.reply", "com.atproto.label.record"}, main.Collections)

		// Catalog.Resolve must not require external collections to be loaded.
		cat := NewCatalog()
		require.NoError(t, cat.Add(s))
		require.NoError(t, cat.Resolve())
	})

	t.Run("valid key forms and empty collections", func(t *testing.T) {
		t.Parallel()
		for _, key := range []string{"any", "nsid", "tid", "literal:self", "literal:default"} {
			raw := `{"lexicon":1,"id":"org.example.s","defs":{"main":{"type":"space","key":"` + key + `","collections":[]}}}`
			_, err := Parse([]byte(raw))
			require.NoError(t, err, "key=%s", key)
		}
	})

	t.Run("invalid space defs", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name string
			raw  string
		}{
			{
				"non-main space def",
				`{"lexicon":1,"id":"org.example.s","defs":{"other":{"type":"space","key":"tid","collections":[]}}}`,
			},
			{
				"wildcard collection",
				`{"lexicon":1,"id":"org.example.s","defs":{"main":{"type":"space","key":"tid","collections":["*"]}}}`,
			},
			{
				"invalid collection NSID",
				`{"lexicon":1,"id":"org.example.s","defs":{"main":{"type":"space","key":"tid","collections":["short"]}}}`,
			},
			{
				"missing collections",
				`{"lexicon":1,"id":"org.example.s","defs":{"main":{"type":"space","key":"tid"}}}`,
			},
			{
				"invalid key",
				`{"lexicon":1,"id":"org.example.s","defs":{"main":{"type":"space","key":"bogus","collections":[]}}}`,
			},
			{
				"invalid literal key",
				`{"lexicon":1,"id":"org.example.s","defs":{"main":{"type":"space","key":"literal:..","collections":[]}}}`,
			},
			{
				"title exceeds 64 bytes",
				`{"lexicon":1,"id":"org.example.s","defs":{"main":{"type":"space","key":"tid","title":"` + strings.Repeat("a", 65) + `","collections":[]}}}`,
			},
			{
				"invalid title:lang tag",
				`{"lexicon":1,"id":"org.example.s","defs":{"main":{"type":"space","key":"tid","title:lang":{"!!!":"x"},"collections":[]}}}`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, err := Parse([]byte(tc.raw))
				require.Error(t, err)
			})
		}
	})
}

func TestParse_PermissionSetDef(t *testing.T) {
	t.Parallel()

	t.Run("valid permission-set with space resource", func(t *testing.T) {
		t.Parallel()
		raw := `{
			"lexicon": 1,
			"id": "org.example.authForum",
			"defs": {
				"main": {
					"type": "permission-set",
					"title": "Forum Access",
					"detail": "Read and post in Example Forum spaces.",
					"permissions": [
						{
							"type": "permission",
							"resource": "space",
							"spaceType": "org.example.forum",
							"authority": "*",
							"skey": "*",
							"action": ["read", "create", "update", "delete"],
							"manage": ["create", "update"]
						},
						{
							"type": "permission",
							"resource": "space",
							"spaceType": "org.example.sub.forum"
						}
					]
				}
			}
		}`
		s, err := Parse([]byte(raw))
		require.NoError(t, err)
		main := s.Defs["main"]
		require.Equal(t, "permission-set", main.Type)
		require.Len(t, main.Permissions, 2)
		require.Equal(t, "space", main.Permissions[0].Resource)
		require.Equal(t, "org.example.forum", main.Permissions[0].Params["spaceType"])

		// JSON roundtrip of Permission preserves Params.
		b, err := json.Marshal(main.Permissions[0])
		require.NoError(t, err)
		var round Permission
		require.NoError(t, json.Unmarshal(b, &round))
		require.Equal(t, "permission", round.Type)
		require.Equal(t, "space", round.Resource)
		require.Equal(t, "org.example.forum", round.Params["spaceType"])
	})

	t.Run("invalid permission-set defs", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name string
			raw  string
		}{
			{
				"non-main permission-set",
				`{"lexicon":1,"id":"org.example.auth","defs":{"sub":{"type":"permission-set","permissions":[]}}}`,
			},
			{
				"missing permissions",
				`{"lexicon":1,"id":"org.example.auth","defs":{"main":{"type":"permission-set"}}}`,
			},
			{
				"spaceType wildcard",
				`{"lexicon":1,"id":"org.example.auth","defs":{"main":{"type":"permission-set","permissions":[{"type":"permission","resource":"space","spaceType":"*"}]}}}`,
			},
			{
				"spaceType outside parent authority",
				`{"lexicon":1,"id":"org.example.auth","defs":{"main":{"type":"permission-set","permissions":[{"type":"permission","resource":"space","spaceType":"com.other.forum"}]}}}`,
			},
			{
				"spaceType prefix collision without dot boundary",
				`{"lexicon":1,"id":"org.example.auth","defs":{"main":{"type":"permission-set","permissions":[{"type":"permission","resource":"space","spaceType":"org.example2.forum"}]}}}`,
			},
			{
				"repo collection outside parent authority",
				`{"lexicon":1,"id":"org.example.auth","defs":{"main":{"type":"permission-set","permissions":[{"type":"permission","resource":"repo","collection":["com.other.post"]}]}}}`,
			},
			{
				"rpc lxm wildcard",
				`{"lexicon":1,"id":"org.example.auth","defs":{"main":{"type":"permission-set","permissions":[{"type":"permission","resource":"rpc","lxm":["*"]}]}}}`,
			},
			{
				"wrong permission entry type",
				`{"lexicon":1,"id":"org.example.auth","defs":{"main":{"type":"permission-set","permissions":[{"type":"wrong","resource":"space","spaceType":"org.example.forum"}]}}}`,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, err := Parse([]byte(tc.raw))
				require.Error(t, err)
			})
		}
	})
}
