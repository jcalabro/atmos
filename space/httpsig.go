package space

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/crypto"
)

const (
	// HeaderSpaceAudience is the RFC 9421 covered audience header for space credential PoP.
	HeaderSpaceAudience = "Atproto-Space-Audience"
	// HeaderSignatureInput is the RFC 9421 Signature-Input header.
	HeaderSignatureInput = "Signature-Input"
	// HeaderSignature is the RFC 9421 Signature header.
	HeaderSignature = "Signature"

	// CredentialAuthScheme is the Authorization header scheme prefix for space credentials.
	CredentialAuthScheme = "Atproto-Space-Credential"

	credentialSigLabel = "sig"
	credentialSigAlg   = "ecdsa-p256-sha256"
	credentialSigTag   = "atproto-space-credential"
)

var credentialCoveredComponents = []sfItem{
	{val: sfBareItem{kind: sfString, str: "authorization"}},
	{val: sfBareItem{kind: sfString, str: "atproto-space-audience"}},
}

// CredentialRequestHeaders holds the HTTP headers required to present a Space
// Credential with RFC 9421 proof-of-possession to a specific audience DID.
type CredentialRequestHeaders struct {
	Authorization  string
	SpaceAudience  string
	SignatureInput string
	Signature      string
}

// Apply sets all four credential proof-of-possession headers on h.
func (c CredentialRequestHeaders) Apply(h http.Header) {
	h.Set("Authorization", c.Authorization)
	h.Set(HeaderSpaceAudience, c.SpaceAudience)
	h.Set(HeaderSignatureInput, c.SignatureInput)
	h.Set(HeaderSignature, c.Signature)
}

// SignCredentialRequest signs an HTTP request carrying credentialJWT for
// audience using the credential-bound P-256 private key.
// Because no timestamp or nonce is covered, the returned headers can be cached
// per audience DID for the lifetime of the credential.
func SignCredentialRequest(credentialJWT string, audience atmos.DID, key *crypto.P256PrivateKey) (CredentialRequestHeaders, error) {
	if credentialJWT == "" {
		return CredentialRequestHeaders{}, fmt.Errorf("%w: empty credential JWT", ErrInvalidSignature)
	}
	if _, err := atmos.ParseDID(string(audience)); err != nil {
		return CredentialRequestHeaders{}, fmt.Errorf("%w: invalid audience DID: %w", ErrInvalidSignature, err)
	}
	if key == nil {
		return CredentialRequestHeaders{}, fmt.Errorf("%w: nil P-256 key", ErrInvalidSignature)
	}

	authHeader := CredentialAuthScheme + " " + credentialJWT
	sigParams := serializeSFInnerList(sfInnerList{
		items: credentialCoveredComponents,
		params: []sfParam{
			{key: "tag", val: sfBareItem{kind: sfString, str: credentialSigTag}},
		},
	})
	base := buildSignatureBase(credentialCoveredComponents, []string{authHeader, string(audience)}, sigParams)
	sig, err := key.HashAndSign(base)
	if err != nil {
		return CredentialRequestHeaders{}, fmt.Errorf("%w: %w", ErrInvalidSignature, err)
	}

	return CredentialRequestHeaders{
		Authorization:  authHeader,
		SpaceAudience:  string(audience),
		SignatureInput: credentialSigLabel + "=" + sigParams,
		Signature:      credentialSigLabel + "=" + serializeSFItem(sfItem{val: sfBareItem{kind: sfByteSeq, bytes: sig}}),
	}, nil
}

// VerifyCredentialRequest verifies the RFC 9421 proof-of-possession signature
// on headers against expectedAudience and the P-256 did:key from cnf.kid.
// Accepts both low-S and high-S P-256 ECDSA signatures for WebCrypto interop.
func VerifyCredentialRequest(headers http.Header, expectedAudience atmos.DID, cnfKeyID string) error {
	authVal, err := singleHeaderValue(headers, "Authorization")
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSignature, err)
	}
	if _, ok := cutCredentialScheme(authVal); !ok {
		return fmt.Errorf("%w: authorization header must use %s scheme", ErrInvalidSignature, CredentialAuthScheme)
	}
	audVal, err := singleHeaderValue(headers, HeaderSpaceAudience)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSignature, err)
	}
	if strings.TrimSpace(audVal) != string(expectedAudience) {
		return fmt.Errorf("%w: audience %q does not match expected %q", ErrInvalidSignature, audVal, expectedAudience)
	}

	sigParams, sigBytes, err := findTaggedSignature(headers, sigRequirements{
		tag:        credentialSigTag,
		components: credentialCoveredComponents,
		alg:        credentialSigAlg,
		keyID:      cnfKeyID,
	}, ErrInvalidSignature)
	if err != nil {
		return err
	}

	pub, err := crypto.ParseP256DIDKey(cnfKeyID)
	if err != nil {
		return fmt.Errorf("%w: cnf.kid must be a P-256 did:key: %w", ErrInvalidSignature, err)
	}
	if len(sigBytes) != 64 {
		return fmt.Errorf("%w: expected 64-byte raw signature, got %d", ErrInvalidSignature, len(sigBytes))
	}

	base := buildSignatureBase(credentialCoveredComponents, []string{authVal, audVal}, sigParams)
	if err := pub.HashAndVerifyLenient(base, sigBytes); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSignature, err)
	}
	return nil
}

type sigRequirements struct {
	tag        string
	components []sfItem
	alg        string
	keyID      string
}

// cutCredentialScheme returns the credential JWT from an Authorization
// value using the space credential scheme. Authentication schemes are
// case-insensitive (RFC 9110 §11.1), and one or more spaces separate the
// scheme from its token.
func cutCredentialScheme(auth string) (string, bool) {
	scheme, rest, ok := strings.Cut(auth, " ")
	if !ok || !strings.EqualFold(scheme, CredentialAuthScheme) {
		return "", false
	}
	rest = strings.TrimLeft(rest, " ")
	if rest == "" {
		return "", false
	}
	return rest, true
}

// dictHeaderValue returns the value of a Dictionary Structured Field. A
// field may be split across several field lines, which are combined with
// ", " before parsing (RFC 9651 §4.2, RFC 9110 §5.3); empty lines are
// ignored. It is an error if no non-empty line is present.
func dictHeaderValue(h http.Header, name string) (string, error) {
	v, ok := joinedHeaderLines(h, name)
	if !ok {
		return "", fmt.Errorf("missing %q header", name)
	}
	return v, nil
}

// joinedHeaderLines joins the non-empty field lines of name with ", ".
// ok is false when the header is absent or every line is empty.
func joinedHeaderLines(h http.Header, name string) (string, bool) {
	var lines []string
	for _, v := range h.Values(name) {
		if v = strings.TrimSpace(v); v != "" {
			lines = append(lines, v)
		}
	}
	return strings.Join(lines, ", "), len(lines) > 0
}

// singleHeaderValue returns a header that must appear exactly once, for
// fields that cannot be combined across lines (Authorization, a bare DID).
func singleHeaderValue(h http.Header, name string) (string, error) {
	vals := h.Values(name)
	if len(vals) != 1 || vals[0] == "" {
		return "", fmt.Errorf("missing or multi-valued %q header", name)
	}
	return vals[0], nil
}

func findTaggedSignature(headers http.Header, req sigRequirements, sentinel error) (string, []byte, error) {
	inputVal, err := dictHeaderValue(headers, HeaderSignatureInput)
	if err != nil {
		return "", nil, fmt.Errorf("%w: %w", sentinel, err)
	}
	sigVal, err := dictHeaderValue(headers, HeaderSignature)
	if err != nil {
		return "", nil, fmt.Errorf("%w: %w", sentinel, err)
	}

	inputs, err := parseSFDictionary(inputVal)
	if err != nil {
		return "", nil, fmt.Errorf("%w: malformed Signature-Input: %w", sentinel, err)
	}
	sigs, err := parseSFDictionary(sigVal)
	if err != nil {
		return "", nil, fmt.Errorf("%w: malformed Signature: %w", sentinel, err)
	}

	var matched []sfMember
	for _, m := range inputs {
		if !m.isList {
			continue
		}
		if tag, ok := getParam(m.innerList.params, "tag"); ok && tag.kind == sfString && tag.str == req.tag {
			matched = append(matched, m)
		}
	}
	if len(matched) == 0 {
		return "", nil, fmt.Errorf("%w: missing signature with tag %q", sentinel, req.tag)
	}
	if len(matched) > 1 {
		return "", nil, fmt.Errorf("%w: multiple signatures with tag %q", sentinel, req.tag)
	}

	label := matched[0].key
	il := matched[0].innerList

	gotComponents := serializeSFInnerList(sfInnerList{items: il.items})
	wantComponents := serializeSFInnerList(sfInnerList{items: req.components})
	if gotComponents != wantComponents {
		return "", nil, fmt.Errorf("%w: signature must cover %s, got %s", sentinel, wantComponents, gotComponents)
	}
	if alg, ok := getParam(il.params, "alg"); ok {
		if alg.kind != sfString || alg.str != req.alg {
			return "", nil, fmt.Errorf("%w: signature alg must be %q", sentinel, req.alg)
		}
	}
	if keyID, ok := getParam(il.params, "keyid"); ok {
		if keyID.kind != sfString || keyID.str != req.keyID {
			return "", nil, fmt.Errorf("%w: signature keyid mismatch", sentinel)
		}
	}

	sigMember, ok := sigs.get(label)
	if !ok || sigMember.isList || sigMember.item.val.kind != sfByteSeq || len(sigMember.item.params) != 0 {
		return "", nil, fmt.Errorf("%w: missing or malformed signature bytes for label %q", sentinel, label)
	}

	return serializeSFInnerList(il), sigMember.item.val.bytes, nil
}

func buildSignatureBase(components []sfItem, values []string, sigParams string) []byte {
	var b strings.Builder
	for i, c := range components {
		b.WriteString(serializeSFItem(c))
		b.WriteString(": ")
		b.WriteString(strings.TrimSpace(values[i]))
		b.WriteByte('\n')
	}
	b.WriteString(`"@signature-params": `)
	b.WriteString(sigParams)
	return []byte(b.String())
}
