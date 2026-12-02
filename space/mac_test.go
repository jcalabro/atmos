package space

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	"github.com/stretchr/testify/require"
)

func TestMAC_CommitAndRecord(t *testing.T) {
	t.Parallel()

	authorKEM, err := crypto.GenerateP256()
	require.NoError(t, err)
	authorKEMPub, ok := authorKEM.PublicKey().(*crypto.P256PublicKey)
	require.True(t, ok)

	const (
		aliceDID = atmos.DID("did:plc:alice1234567890abcdef")
		bobDID   = atmos.DID("did:plc:bob1234567890abcdefgh")
		spaceRef = atmos.SpaceRef("at:space/did:plc:alice1234567890abcdef/org.example.forum/default")
		rev      = atmos.TID("3l7k2xyz56742")
	)

	t.Run("commit MAC end-to-end with non-canonical ;sf whitespace", func(t *testing.T) {
		t.Parallel()
		keyShare, senderSecret, err := EncapsulateMACKey(authorKEMPub)
		require.NoError(t, err)

		acceptHdr, err := FormatMACRequest(CommitMACProfile, keyShare)
		require.NoError(t, err)

		reqHdrs := make(http.Header)
		reqHdrs.Set(HeaderAcceptSignature, acceptHdr)
		parsedReq, err := ParseMACRequest(reqHdrs, CommitMACProfile)
		require.NoError(t, err)
		require.NotNil(t, parsedReq)
		require.Equal(t, keyShare, parsedReq.KeyShareDIDKey)

		recipSecret, err := DecapsulateMACKey(authorKEM, parsedReq.KeyShareDIDKey)
		require.NoError(t, err)
		require.Equal(t, senderSecret, recipSecret)

		commit := Commit{
			Ver:   CommitVersion,
			Repo:  bobDID,
			Space: spaceRef,
			Rev:   rev,
			Data:  EmptyRepoDigest,
		}
		respHdrs := make(http.Header)
		require.NoError(t, SignCommitMAC(respHdrs, commit, parsedReq, recipSecret))
		require.Equal(t, HeaderAcceptSignature, respHdrs.Get("Vary"))
		require.Contains(t, respHdrs.Get("Access-Control-Expose-Headers"), HeaderSpaceCommit)

		// Verify normally.
		require.NoError(t, VerifyCommitMAC(respHdrs, commit, keyShare, senderSecret))
		gotCommit, err := VerifyCommitHeaderMAC(respHdrs, spaceRef, bobDID, keyShare, senderSecret)
		require.NoError(t, err)
		require.Equal(t, commit, gotCommit)

		// Non-canonical whitespace in Atproto-Space-Commit must STILL verify because of ;sf.
		nonCanon := strings.ReplaceAll(respHdrs.Get(HeaderSpaceCommit), ", ", ",   ")
		respHdrs.Set(HeaderSpaceCommit, "  "+nonCanon+"  ")
		require.NoError(t, VerifyCommitMAC(respHdrs, commit, keyShare, senderSecret))

		// Swapped repo must fail integrity check.
		_, err = VerifyCommitHeaderMAC(respHdrs, spaceRef, aliceDID, keyShare, senderSecret)
		require.ErrorIs(t, err, ErrContentIntegrity)
	})

	t.Run("record MAC verifies body canonical CBOR CID", func(t *testing.T) {
		t.Parallel()
		keyShare, senderSecret, err := EncapsulateMACKey(authorKEMPub)
		require.NoError(t, err)
		acceptHdr, err := FormatMACRequest(RecordMACProfile, keyShare)
		require.NoError(t, err)

		reqHdrs := make(http.Header)
		reqHdrs.Set(HeaderAcceptSignature, acceptHdr)
		parsedReq, err := ParseMACRequest(reqHdrs, RecordMACProfile)
		require.NoError(t, err)
		recipSecret, err := DecapsulateMACKey(authorKEM, parsedReq.KeyShareDIDKey)
		require.NoError(t, err)

		recURI, err := spaceRef.RecordURI(bobDID, "org.example.post", "3l9k2xyz98765")
		require.NoError(t, err)
		recCBOR, err := cbor.Marshal(map[string]any{"$type": "org.example.post", "text": "hello"})
		require.NoError(t, err)
		recCID := cbor.ComputeCID(cbor.CodecDagCBOR, recCBOR)

		respHdrs := make(http.Header)
		require.NoError(t, SignRecordMAC(respHdrs, recURI, recCID, parsedReq, recipSecret))
		require.NoError(t, VerifyRecordMAC(respHdrs, recURI, recCID, recCBOR, keyShare, senderSecret))

		// Tampered body with valid MAC on original CID MUST fail ErrContentIntegrity!
		tamperedCBOR, err := cbor.Marshal(map[string]any{"$type": "org.example.post", "text": "tampered"})
		require.NoError(t, err)
		err = VerifyRecordMAC(respHdrs, recURI, recCID, tamperedCBOR, keyShare, senderSecret)
		require.ErrorIs(t, err, ErrContentIntegrity)
	})

	t.Run("ParseMACRequest rejects unsupported params and wrong alg", func(t *testing.T) {
		t.Parallel()
		keyShare, _, err := EncapsulateMACKey(authorKEMPub)
		require.NoError(t, err)

		// Absent header returns (nil, nil).
		got, err := ParseMACRequest(make(http.Header), CommitMACProfile)
		require.NoError(t, err)
		require.Nil(t, got)

		// Optional alg="hmac-sha256" is allowed.
		hOK := make(http.Header)
		hOK.Set(HeaderAcceptSignature, `custom=("atproto-space-commit";sf);keyid="`+keyShare+`";tag="atproto-space-commit";alg="hmac-sha256"`)
		got, err = ParseMACRequest(hOK, CommitMACProfile)
		require.NoError(t, err)
		require.Equal(t, "custom", got.Label)

		// Reject created / nonce / wrong alg.
		badHeaders := []string{
			`mac=("atproto-space-commit";sf);keyid="` + keyShare + `";tag="atproto-space-commit";created=1700000000`,
			`mac=("atproto-space-commit";sf);keyid="` + keyShare + `";tag="atproto-space-commit";nonce="abc"`,
			`mac=("atproto-space-commit";sf);keyid="` + keyShare + `";tag="atproto-space-commit";alg="ecdsa-p256-sha256"`,
			`mac=("atproto-space-commit");keyid="` + keyShare + `";tag="atproto-space-commit"`,
		}
		for _, hdr := range badHeaders {
			h := make(http.Header)
			h.Set(HeaderAcceptSignature, hdr)
			_, err := ParseMACRequest(h, CommitMACProfile)
			require.ErrorIs(t, err, ErrInvalidSpaceMAC, "hdr=%s", hdr)
		}
	})
}
