package space

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"net/http"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
)

const (
	// HeaderAcceptSignature is the RFC 9421 Accept-Signature request header.
	HeaderAcceptSignature = "Accept-Signature"
	// HeaderSpaceCommit is the RFC 9651 dictionary header carrying authenticated commit metadata.
	HeaderSpaceCommit = "Atproto-Space-Commit"
	// HeaderSpaceRecord is the RFC 9651 dictionary header carrying authenticated record metadata.
	HeaderSpaceRecord = "Atproto-Space-Record"

	// CommitMACProfile is the RFC 9421 tag for commit response MACs.
	CommitMACProfile = "atproto-space-commit"
	// RecordMACProfile is the RFC 9421 tag for record response MACs.
	RecordMACProfile = "atproto-space-record"

	macAlg   = "hmac-sha256"
	macLabel = "mac"
)

// MACRequest holds a parsed Accept-Signature request from a syncer or reader.
type MACRequest struct {
	Label           string
	KeyShareDIDKey  string
	SignatureParams string
}

func macCoveredComponents(profile string) ([]sfItem, string, error) {
	switch profile {
	case CommitMACProfile:
		return []sfItem{{
			val:    sfBareItem{kind: sfString, str: "atproto-space-commit"},
			params: []sfParam{{key: "sf", val: sfBareItem{kind: sfBoolean, boolv: true}}},
		}}, HeaderSpaceCommit, nil
	case RecordMACProfile:
		return []sfItem{{
			val:    sfBareItem{kind: sfString, str: "atproto-space-record"},
			params: []sfParam{{key: "sf", val: sfBareItem{kind: sfBoolean, boolv: true}}},
		}}, HeaderSpaceRecord, nil
	default:
		return nil, "", fmt.Errorf("%w: unknown MAC profile %q", ErrInvalidSpaceMAC, profile)
	}
}

// FormatMACRequest builds an Accept-Signature header requesting a deniable
// HMAC-SHA256 response MAC for profile using the ephemeral P-256 keyShareDIDKey.
func FormatMACRequest(profile, keyShareDIDKey string) (string, error) {
	components, _, err := macCoveredComponents(profile)
	if err != nil {
		return "", err
	}
	if _, err := atmos.ParseDID(keyShareDIDKey); err != nil {
		return "", fmt.Errorf("%w: invalid keyShare DID: %w", ErrInvalidSpaceMAC, err)
	}
	params := serializeSFInnerList(sfInnerList{
		items: components,
		params: []sfParam{
			{key: "keyid", val: sfBareItem{kind: sfString, str: keyShareDIDKey}},
			{key: "tag", val: sfBareItem{kind: sfString, str: profile}},
		},
	})
	return macLabel + "=" + params, nil
}

// ParseMACRequest inspects Accept-Signature for a unique member tagged with
// profile. Returns (nil, nil) if the header is absent or contains no entry for
// profile. Rejects unsupported parameters (such as created or nonce).
func ParseMACRequest(headers http.Header, profile string) (*MACRequest, error) {
	vals := headers.Values(HeaderAcceptSignature)
	if len(vals) == 0 {
		return nil, nil
	}
	if len(vals) > 1 {
		return nil, fmt.Errorf("%w: multi-valued Accept-Signature header", ErrInvalidSpaceMAC)
	}
	components, _, err := macCoveredComponents(profile)
	if err != nil {
		return nil, err
	}
	dict, err := parseSFDictionary(vals[0])
	if err != nil {
		return nil, fmt.Errorf("%w: malformed Accept-Signature: %w", ErrInvalidSpaceMAC, err)
	}

	var matched []sfMember
	for _, m := range dict {
		if !m.isList {
			continue
		}
		if tag, ok := getParam(m.innerList.params, "tag"); ok && tag.kind == sfString && tag.str == profile {
			matched = append(matched, m)
		}
	}
	if len(matched) == 0 {
		return nil, nil
	}
	if len(matched) > 1 {
		return nil, fmt.Errorf("%w: multiple MAC requests with tag %q", ErrInvalidSpaceMAC, profile)
	}

	label := matched[0].key
	il := matched[0].innerList

	gotComponents := serializeSFInnerList(sfInnerList{items: il.items})
	wantComponents := serializeSFInnerList(sfInnerList{items: components})
	if gotComponents != wantComponents {
		return nil, fmt.Errorf("%w: MAC must cover %s, got %s", ErrInvalidSpaceMAC, wantComponents, gotComponents)
	}

	var keyShare string
	for _, p := range il.params {
		switch p.key {
		case "tag":
			// already matched
		case "alg":
			if p.val.kind != sfString || p.val.str != macAlg {
				return nil, fmt.Errorf("%w: MAC alg must be %q", ErrInvalidSpaceMAC, macAlg)
			}
		case "keyid":
			if p.val.kind != sfString {
				return nil, fmt.Errorf("%w: keyid must be a string", ErrInvalidSpaceMAC)
			}
			keyShare = p.val.str
		default:
			return nil, fmt.Errorf("%w: unsupported MAC parameter %q", ErrInvalidSpaceMAC, p.key)
		}
	}
	if _, err := atmos.ParseDID(keyShare); err != nil {
		return nil, fmt.Errorf("%w: missing or malformed keyid: %w", ErrInvalidSpaceMAC, err)
	}

	return &MACRequest{
		Label:           label,
		KeyShareDIDKey:  keyShare,
		SignatureParams: serializeSFInnerList(il),
	}, nil
}

// SignCommitMAC populates Atproto-Space-Commit, Signature-Input, Signature,
// Vary, and Access-Control-Expose-Headers on dst using the shared MAC secret.
func SignCommitMAC(dst http.Header, commit Commit, req *MACRequest, sharedSecret [32]byte) error {
	if req == nil {
		return fmt.Errorf("%w: nil MACRequest", ErrInvalidSpaceMAC)
	}
	covered := serializeSFDict(sfDict{
		{key: "ver", item: sfItem{val: sfBareItem{kind: sfInteger, i64: commit.Ver}}},
		{key: "repo", item: sfItem{val: sfBareItem{kind: sfString, str: string(commit.Repo)}}},
		{key: "space", item: sfItem{val: sfBareItem{kind: sfString, str: string(commit.Space)}}},
		{key: "rev", item: sfItem{val: sfBareItem{kind: sfString, str: string(commit.Rev)}}},
		{key: "data", item: sfItem{val: sfBareItem{kind: sfByteSeq, bytes: commit.Data[:]}}},
	})
	return writeMACHeaders(dst, CommitMACProfile, covered, req, sharedSecret)
}

// SignRecordMAC populates Atproto-Space-Record, Signature-Input, Signature,
// Vary, and Access-Control-Expose-Headers on dst using the shared MAC secret.
func SignRecordMAC(dst http.Header, uri atmos.ATURI, cid cbor.CID, req *MACRequest, sharedSecret [32]byte) error {
	if req == nil {
		return fmt.Errorf("%w: nil MACRequest", ErrInvalidSpaceMAC)
	}
	covered := serializeSFDict(sfDict{
		{key: "uri", item: sfItem{val: sfBareItem{kind: sfString, str: string(uri)}}},
		{key: "cid", item: sfItem{val: sfBareItem{kind: sfString, str: cid.String()}}},
	})
	return writeMACHeaders(dst, RecordMACProfile, covered, req, sharedSecret)
}

func writeMACHeaders(dst http.Header, profile, covered string, req *MACRequest, sharedSecret [32]byte) error {
	components, headerName, err := macCoveredComponents(profile)
	if err != nil {
		return err
	}
	base := buildSignatureBase(components, []string{covered}, req.SignatureParams)
	mac := computeHMACSHA256(sharedSecret[:], base)

	dst.Set(headerName, covered)
	dst.Set(HeaderSignatureInput, req.Label+"="+req.SignatureParams)
	dst.Set(HeaderSignature, req.Label+"="+serializeSFItem(sfItem{val: sfBareItem{kind: sfByteSeq, bytes: mac}}))
	dst.Add("Vary", HeaderAcceptSignature)
	dst.Add("Access-Control-Expose-Headers", headerName+", "+HeaderSignatureInput+", "+HeaderSignature)
	return nil
}

// VerifyCommitMAC verifies the response HMAC-SHA256 over Atproto-Space-Commit
// (canonically re-serialized per ;sf) and validates that its fields match the
// requested space, repo, and expected commit.
func VerifyCommitMAC(headers http.Header, commit Commit, keyShareDIDKey string, sharedSecret [32]byte) error {
	fields, err := verifyResponseMAC(headers, CommitMACProfile, keyShareDIDKey, sharedSecret)
	if err != nil {
		return err
	}
	ver, okVer := dictInt(fields, "ver")
	repo, okRepo := dictString(fields, "repo")
	sp, okSpace := dictString(fields, "space")
	rev, okRev := dictString(fields, "rev")
	data, okData := dictBytes(fields, "data")
	if !okVer || !okRepo || !okSpace || !okRev || !okData || len(data) != 32 {
		return fmt.Errorf("%w: malformed Atproto-Space-Commit fields", ErrInvalidSpaceMAC)
	}
	var gotData [32]byte
	copy(gotData[:], data)
	if ver != commit.Ver || repo != string(commit.Repo) || sp != string(commit.Space) || rev != string(commit.Rev) || gotData != commit.Data {
		return fmt.Errorf("%w: Atproto-Space-Commit does not match commit", ErrContentIntegrity)
	}
	return nil
}

// VerifyCommitHeaderMAC verifies the response HMAC-SHA256 over
// Atproto-Space-Commit and returns the authenticated Commit after checking it
// matches expectedSpace and expectedRepo.
func VerifyCommitHeaderMAC(headers http.Header, expectedSpace atmos.SpaceRef, expectedRepo atmos.DID, keyShareDIDKey string, sharedSecret [32]byte) (Commit, error) {
	fields, err := verifyResponseMAC(headers, CommitMACProfile, keyShareDIDKey, sharedSecret)
	if err != nil {
		return Commit{}, err
	}
	ver, okVer := dictInt(fields, "ver")
	repoStr, okRepo := dictString(fields, "repo")
	spaceStr, okSpace := dictString(fields, "space")
	revStr, okRev := dictString(fields, "rev")
	data, okData := dictBytes(fields, "data")
	if !okVer || !okRepo || !okSpace || !okRev || !okData || len(data) != 32 {
		return Commit{}, fmt.Errorf("%w: malformed Atproto-Space-Commit fields", ErrInvalidSpaceMAC)
	}
	rev, err := atmos.ParseTID(revStr)
	if err != nil {
		return Commit{}, fmt.Errorf("%w: invalid commit rev: %w", ErrInvalidSpaceMAC, err)
	}
	var digest [32]byte
	copy(digest[:], data)
	commit := Commit{
		Ver:   ver,
		Repo:  atmos.DID(repoStr),
		Space: atmos.SpaceRef(spaceStr),
		Rev:   rev,
		Data:  digest,
	}
	if err := ValidateCommitTarget(commit, expectedSpace, expectedRepo); err != nil {
		return Commit{}, err
	}
	return commit, nil
}

// VerifyRecordMAC verifies the response HMAC-SHA256 over Atproto-Space-Record
// and checks that its uri and cid match expectedURI and expectedCID.
// When canonicalCBOR is non-nil, it also validates ATProto record CBOR encoding
// and asserts ComputeCID(CodecDagCBOR, canonicalCBOR) == expectedCID.
func VerifyRecordMAC(headers http.Header, expectedURI atmos.ATURI, expectedCID cbor.CID, canonicalCBOR []byte, keyShareDIDKey string, sharedSecret [32]byte) error {
	if expectedCID.Codec() != cbor.CodecDagCBOR {
		return fmt.Errorf("%w: record CID must use dag-cbor codec", ErrContentIntegrity)
	}
	fields, err := verifyResponseMAC(headers, RecordMACProfile, keyShareDIDKey, sharedSecret)
	if err != nil {
		return err
	}
	uri, okURI := dictString(fields, "uri")
	cidStr, okCID := dictString(fields, "cid")
	if !okURI || !okCID {
		return fmt.Errorf("%w: malformed Atproto-Space-Record fields", ErrInvalidSpaceMAC)
	}
	if uri != string(expectedURI) || cidStr != expectedCID.String() {
		return fmt.Errorf("%w: Atproto-Space-Record does not match uri/cid", ErrContentIntegrity)
	}
	if canonicalCBOR != nil {
		if err := cbor.ValidateATProtoRecord(canonicalCBOR); err != nil {
			return fmt.Errorf("%w: invalid record CBOR: %w", ErrContentIntegrity, err)
		}
		computed := cbor.ComputeCID(cbor.CodecDagCBOR, canonicalCBOR)
		if !computed.Equal(expectedCID) {
			return fmt.Errorf("%w: record body CID %s does not match authenticated CID %s", ErrContentIntegrity, computed, expectedCID)
		}
	}
	return nil
}

func verifyResponseMAC(headers http.Header, profile, keyShareDIDKey string, sharedSecret [32]byte) (sfDict, error) {
	components, headerName, err := macCoveredComponents(profile)
	if err != nil {
		return nil, err
	}
	sigParams, sigBytes, err := findTaggedSignature(headers, sigRequirements{
		tag:        profile,
		components: components,
		alg:        macAlg,
		keyID:      keyShareDIDKey,
	}, ErrInvalidSpaceMAC)
	if err != nil {
		return nil, err
	}

	coveredVal, err := singleHeaderValue(headers, headerName)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSpaceMAC, err)
	}
	fields, err := parseSFDictionary(coveredVal)
	if err != nil {
		return nil, fmt.Errorf("%w: malformed %s header: %w", ErrInvalidSpaceMAC, headerName, err)
	}
	// RFC 9421 §2.1: ;sf covers the canonically re-serialized structured field.
	canonicalHeader := serializeSFDict(fields)
	base := buildSignatureBase(components, []string{canonicalHeader}, sigParams)
	expectedMAC := computeHMACSHA256(sharedSecret[:], base)
	if !hmac.Equal(expectedMAC, sigBytes) {
		return nil, fmt.Errorf("%w: HMAC mismatch", ErrInvalidSpaceMAC)
	}
	return fields, nil
}

func computeHMACSHA256(key, msg []byte) []byte {
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(msg)
	return mac.Sum(nil)
}

func dictString(d sfDict, key string) (string, bool) {
	m, ok := d.get(key)
	if !ok || m.isList || m.item.val.kind != sfString {
		return "", false
	}
	return m.item.val.str, true
}

func dictInt(d sfDict, key string) (int64, bool) {
	m, ok := d.get(key)
	if !ok || m.isList || m.item.val.kind != sfInteger {
		return 0, false
	}
	return m.item.val.i64, true
}

func dictBytes(d sfDict, key string) ([]byte, bool) {
	m, ok := d.get(key)
	if !ok || m.isList || m.item.val.kind != sfByteSeq {
		return nil, false
	}
	return m.item.val.bytes, true
}
