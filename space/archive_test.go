package space

import (
	"bytes"
	"testing"
	"testing/iotest"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/star"
	"github.com/stretchr/testify/require"
)

func TestRepoStar_RoundTripAndValidation(t *testing.T) {
	t.Parallel()

	const (
		aliceDID = atmos.DID("did:plc:alice1234567890abcdef")
		bobDID   = atmos.DID("did:plc:bob1234567890abcdefgh")
		spaceRef = atmos.SpaceRef("at:space/did:plc:alice1234567890abcdef/org.example.forum/default")
		rev      = atmos.TID("3l7k2xyz56742")
	)

	rec1CBOR, err := cbor.Marshal(map[string]any{"$type": "org.example.post", "text": "first"})
	require.NoError(t, err)
	rec2CBOR, err := cbor.Marshal(map[string]any{"$type": "org.example.reply", "text": "second"})
	require.NoError(t, err)

	t.Run("write and verify roundtrip including 1-byte chunked reader", func(t *testing.T) {
		t.Parallel()
		var buf bytes.Buffer
		// Pass intentionally unsorted records — WriteRepoStar must sort them.
		commit, err := WriteRepoStar(&buf, spaceRef, bobDID, rev, []RepoStarRecord{
			{Collection: "org.example.reply", RKey: "2", RawCBOR: rec2CBOR},
			{Collection: "org.example.post", RKey: "1", RawCBOR: rec1CBOR},
		})
		require.NoError(t, err)

		gotCommit, lt, recs, err := VerifyRepoStar(iotest.OneByteReader(bytes.NewReader(buf.Bytes())))
		require.NoError(t, err)
		require.Equal(t, commit, gotCommit)
		require.True(t, lt.Matches(commit))
		require.Len(t, recs, 2)
		require.Equal(t, atmos.NSID("org.example.post"), recs[0].Collection)
		require.Equal(t, atmos.NSID("org.example.reply"), recs[1].Collection)
	})

	t.Run("rejects unsorted keys, float values, and LtHash mismatch", func(t *testing.T) {
		t.Parallel()
		// Unsorted keys.
		meta, err := cbor.Marshal(map[string]any{
			"$type": RepoStarType, "ver": int64(1), "repo": string(bobDID),
			"space": string(spaceRef), "rev": string(rev), "data": EmptyRepoDigest[:],
		})
		require.NoError(t, err)

		var unsorted bytes.Buffer
		sw, err := star.NewWriter(&unsorted, meta)
		require.NoError(t, err)
		require.NoError(t, sw.WritePair([]byte("org.example.post/b"), rec1CBOR))
		require.NoError(t, sw.WritePair([]byte("org.example.post/a"), rec1CBOR))
		require.NoError(t, sw.Close())
		_, _, _, err = VerifyRepoStar(bytes.NewReader(unsorted.Bytes()))
		require.ErrorIs(t, err, ErrInvalidArchive)

		// Float value in record CBOR rejected.
		floatRec, err := cbor.Marshal(map[string]any{"x": 1.5})
		require.NoError(t, err)
		var withFloat bytes.Buffer
		sw2, err := star.NewWriter(&withFloat, meta)
		require.NoError(t, err)
		require.NoError(t, sw2.WritePair([]byte("org.example.post/a"), floatRec))
		require.NoError(t, sw2.Close())
		_, _, _, err = VerifyRepoStar(bytes.NewReader(withFloat.Bytes()))
		require.ErrorIs(t, err, ErrInvalidArchive)

		// Valid record but wrong meta.data digest -> ErrContentIntegrity.
		var badDigest bytes.Buffer
		sw3, err := star.NewWriter(&badDigest, meta)
		require.NoError(t, err)
		require.NoError(t, sw3.WritePair([]byte("org.example.post/a"), rec1CBOR))
		require.NoError(t, sw3.Close())
		_, _, _, err = VerifyRepoStar(bytes.NewReader(badDigest.Bytes()))
		require.ErrorIs(t, err, ErrContentIntegrity)
	})
}

func TestSpaceMetaStar_RoundTripAndSections(t *testing.T) {
	t.Parallel()

	const (
		aliceDID = atmos.DID("did:plc:alice1234567890abcdef")
		bobDID   = atmos.DID("did:plc:bob1234567890abcdefgh")
		spaceRef = atmos.SpaceRef("at:space/did:plc:alice1234567890abcdef/org.example.forum/default")
	)

	archive := &SpaceMetaArchive{
		Space: spaceRef,
		Policy: map[string]any{
			"$type":         "com.atproto.memberspace.policy",
			"publicRead":    false,
			"publishPolicy": true,
		},
		PolicyState: []PolicyStateEntry{
			{Key: "com.atproto.memberspace.member/did:web:localhost:2583", Value: map[string]any{"read": true, "write": true}},
			{Key: "com.atproto.memberspace.member/" + string(bobDID), Value: map[string]any{"read": true, "write": false}},
		},
		Writers: []SpaceMetaWriter{
			{DID: bobDID, RepoRev: "3l7k2xyz56742", Data: EmptyRepoDigest, SpaceRev: "3l7k2xyz56743"},
			{DID: aliceDID, RepoRev: "3l7k2xyz5674a", Data: EmptyRepoDigest, SpaceRev: "3l7k2xyz5674b"},
		},
	}

	var buf bytes.Buffer
	require.NoError(t, WriteSpaceMetaStar(&buf, archive))

	got, err := ReadSpaceMetaStar(iotest.OneByteReader(bytes.NewReader(buf.Bytes())))
	require.NoError(t, err)
	require.Equal(t, spaceRef, got.Space)
	require.Equal(t, "com.atproto.memberspace.policy", got.Policy["$type"])
	require.Len(t, got.PolicyState, 2)
	require.Len(t, got.Writers, 2)
	require.Equal(t, aliceDID, got.Writers[0].DID)
	require.Equal(t, bobDID, got.Writers[1].DID)

	// Missing policy entry rejected.
	metaBytes, err := cbor.Marshal(map[string]any{"$type": SpaceMetaStarType, "ver": int64(1), "space": string(spaceRef)})
	require.NoError(t, err)
	var noPol bytes.Buffer
	sw, err := star.NewWriter(&noPol, metaBytes)
	require.NoError(t, err)
	require.NoError(t, sw.Close())
	_, err = ReadSpaceMetaStar(bytes.NewReader(noPol.Bytes()))
	require.ErrorIs(t, err, ErrInvalidArchive)

	// Out-of-order sections (writer before policyState) rejected.
	polCBOR, _ := cbor.Marshal(map[string]any{"$type": "com.atproto.personalspace.policy"})
	wrCBOR, _ := cbor.Marshal(map[string]any{"repoRev": "3l7k2xyz56742", "data": EmptyRepoDigest[:], "spaceRev": "3l7k2xyz56743"})
	var badOrder bytes.Buffer
	sw2, err := star.NewWriter(&badOrder, metaBytes)
	require.NoError(t, err)
	require.NoError(t, sw2.WritePair([]byte("policy"), polCBOR))
	require.NoError(t, sw2.WritePair([]byte("writer/"+string(bobDID)), wrCBOR))
	require.NoError(t, sw2.WritePair([]byte("com.atproto.memberspace.member/"+string(bobDID)), polCBOR))
	require.NoError(t, sw2.Close())
	_, err = ReadSpaceMetaStar(bytes.NewReader(badOrder.Bytes()))
	require.ErrorIs(t, err, ErrInvalidArchive)
}

func TestDIDRecordKeyRoundTrip(t *testing.T) {
	t.Parallel()
	cases := []struct {
		did  atmos.DID
		rkey atmos.RecordKey
	}{
		{"did:plc:alice1234567890abcdef", "did:plc:alice1234567890abcdef"},
		{"did:web:example.com", "did:web:example.com"},
		{"did:web:localhost%3A2583", "did:web:localhost:2583"},
	}
	for _, tc := range cases {
		rk, err := DIDToRecordKey(tc.did)
		require.NoError(t, err)
		require.Equal(t, tc.rkey, rk)
		back, err := RecordKeyToDID(rk)
		require.NoError(t, err)
		require.Equal(t, tc.did, back)
	}
}

func FuzzRepoStarVerify(f *testing.F) {
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _, _, _ = VerifyRepoStar(bytes.NewReader(data))
	})
}

func FuzzSpaceMetaStar(f *testing.F) {
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = ReadSpaceMetaStar(bytes.NewReader(data))
	})
}
