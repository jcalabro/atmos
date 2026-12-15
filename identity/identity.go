// Package identity provides ATProto identity resolution — resolving DIDs to
// DID documents and handles to DIDs with bi-directional verification.
package identity

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/crypto"
)

var (
	// ErrDIDNotFound indicates the DID document could not be found.
	ErrDIDNotFound = errors.New("identity: DID not found")
	// ErrHandleNotFound indicates no DID was found for the handle.
	ErrHandleNotFound = errors.New("identity: handle not found")
	// ErrUnsupportedDIDMethod indicates the DID method is not did:plc or did:web.
	ErrUnsupportedDIDMethod = errors.New("identity: unsupported DID method")
	// ErrKEMKeyNotFound indicates the DID document has no #atproto_kem entry.
	ErrKEMKeyNotFound = errors.New("identity: KEM key not found")
	// ErrInvalidKEMKey indicates the #atproto_kem key is malformed or not P-256.
	ErrInvalidKEMKey = errors.New("identity: invalid KEM key")
)

// Identity is the resolved, verified identity of an ATProto account.
type Identity struct {
	DID      atmos.DID
	Handle   atmos.Handle
	Keys     map[string]Key
	Services map[string]ServiceEndpoint
}

// Key is a verification key extracted from a DID document.
type Key struct {
	Type      string
	Multibase string
}

// ServiceEndpoint is a service extracted from a DID document.
type ServiceEndpoint struct {
	Type string
	URL  string
}

// PDSEndpoint returns the PDS URL for this identity, or empty string if not present.
func (id *Identity) PDSEndpoint() string {
	url, _ := id.ServiceEndpoint("atproto_pds")
	return url
}

// ServiceEndpoint returns the raw service URL for the given fragment (e.g.
// "atproto_pds" or "#atproto_pds") and whether a non-empty endpoint exists.
// Callers must validate the scheme and apply SSRF protections before connecting.
func (id *Identity) ServiceEndpoint(fragment string) (string, bool) {
	fragment = strings.TrimPrefix(fragment, "#")
	if fragment == "" {
		return "", false
	}
	s, ok := id.Services[fragment]
	if !ok || s.URL == "" {
		return "", false
	}
	return s.URL, true
}

type parsedKeyEntry struct {
	keyType   string
	multibase string
	pub       crypto.PublicKey
}

// parsedKeyCache is a bounded, lock-free direct-mapped memoization table for
// immutable (Key.Type, Key.Multibase) -> crypto.PublicKey parses. Both
// *crypto.P256PublicKey and *crypto.K256PublicKey are immutable values, and a
// multibase key string maps deterministically to a single public key forever.
var parsedKeyCache [1024]atomic.Pointer[parsedKeyEntry]

func parseCachedVerificationKey(k Key) (crypto.PublicKey, error) {
	// FNV-1a 64-bit hash over k.Multibase.
	h := uint64(14695981039346656037)
	for i := range len(k.Multibase) {
		h ^= uint64(k.Multibase[i])
		h *= 1099511628211
	}
	slot := &parsedKeyCache[h&uint64(len(parsedKeyCache)-1)]
	if entry := slot.Load(); entry != nil && entry.multibase == k.Multibase && entry.keyType == k.Type {
		return entry.pub, nil
	}

	var (
		pub crypto.PublicKey
		err error
	)
	if k.Type == "EcdsaSecp256r1VerificationKey2019" {
		pub, err = crypto.ParseLegacyP256Multibase(k.Multibase)
	} else {
		pub, err = crypto.ParsePublicMultibase(k.Multibase)
	}
	if err != nil {
		return nil, err
	}
	slot.Store(&parsedKeyEntry{
		keyType:   k.Type,
		multibase: k.Multibase,
		pub:       pub,
	})
	return pub, nil
}

// KEMKey parses and returns the P-256 #atproto_kem public key for this identity.
// Supports both Multikey and legacy EcdsaSecp256r1VerificationKey2019 entries.
func (id *Identity) KEMKey() (*crypto.P256PublicKey, error) {
	k, ok := id.Keys["atproto_kem"]
	if !ok || k.Multibase == "" {
		return nil, ErrKEMKeyNotFound
	}
	switch k.Type {
	case "EcdsaSecp256r1VerificationKey2019", "", "Multikey":
		pub, err := parseCachedVerificationKey(k)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidKEMKey, err)
		}
		p256, ok := pub.(*crypto.P256PublicKey)
		if !ok {
			return nil, fmt.Errorf("%w: #atproto_kem must be P-256", ErrInvalidKEMKey)
		}
		return p256, nil
	default:
		return nil, fmt.Errorf("%w: unsupported key type %q", ErrInvalidKEMKey, k.Type)
	}
}

// PublicKey parses and returns the atproto signing key for this identity.
func (id *Identity) PublicKey() (crypto.PublicKey, error) {
	k, ok := id.Keys["atproto"]
	if !ok {
		return nil, errors.New("identity: no key for fragment atproto")
	}
	return parseCachedVerificationKey(k)
}

// PublicKeyForFragment parses and returns the verification key identified by the
// given bare fragment (e.g. "atproto" or "atproto_labeler"). A leading '#' is
// tolerated. An empty fragment defaults to the atproto signing key. This
// supports service-auth issuers of the form did:plc:xxx#atproto_labeler.
func (id *Identity) PublicKeyForFragment(fragment string) (crypto.PublicKey, error) {
	fragment = strings.TrimPrefix(fragment, "#")
	if fragment == "" {
		fragment = "atproto"
	}
	k, ok := id.Keys[fragment]
	if !ok {
		return nil, errors.New("identity: no key for fragment " + fragment)
	}
	return parseCachedVerificationKey(k)
}

// DIDDocument is the raw JSON structure from a PLC directory or did:web resolution.
type DIDDocument struct {
	ID                 string               `json:"id"`
	AlsoKnownAs        []string             `json:"alsoKnownAs"`
	VerificationMethod []VerificationMethod `json:"verificationMethod"`
	Service            []Service            `json:"service"`
}

// VerificationMethod is a key entry in a DID document.
type VerificationMethod struct {
	ID                 string `json:"id"`
	Type               string `json:"type"`
	Controller         string `json:"controller"`
	PublicKeyMultibase string `json:"publicKeyMultibase"`
}

// Service is a service entry in a DID document.
type Service struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	// ServiceEndpoint is the endpoint URL. Per the DID-core spec (and the TS
	// reference), serviceEndpoint may be either a string or an object; the
	// object form is captured as "" here rather than failing the document parse.
	ServiceEndpoint string `json:"-"`
}

// UnmarshalJSON tolerates serviceEndpoint being either a JSON string (the
// atproto form) or an object/array. A non-string endpoint yields an empty
// ServiceEndpoint instead of failing the whole DID document parse, matching the
// DID-core union type z.union([z.string(), z.record(z.unknown())]).
func (s *Service) UnmarshalJSON(data []byte) error {
	var raw struct {
		ID              string          `json:"id"`
		Type            string          `json:"type"`
		ServiceEndpoint json.RawMessage `json:"serviceEndpoint"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	s.ID = raw.ID
	s.Type = raw.Type
	// Only interpret a JSON-string endpoint as a URL; ignore the object form.
	var url string
	if json.Unmarshal(raw.ServiceEndpoint, &url) == nil {
		s.ServiceEndpoint = url
	}
	return nil
}

// ParseDIDDocument parses a DID document from JSON bytes.
func ParseDIDDocument(data []byte) (*DIDDocument, error) {
	var doc DIDDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	return &doc, nil
}

// IdentityFromDocument extracts an Identity from a parsed DID document.
func IdentityFromDocument(doc *DIDDocument) (*Identity, error) {
	did, err := atmos.ParseDID(doc.ID)
	if err != nil {
		return nil, err
	}

	id := &Identity{
		DID:      did,
		Handle:   atmos.HandleInvalid,
		Keys:     make(map[string]Key, len(doc.VerificationMethod)),
		Services: make(map[string]ServiceEndpoint, len(doc.Service)),
	}

	// Extract handle from alsoKnownAs.
	for _, aka := range doc.AlsoKnownAs {
		if strings.HasPrefix(aka, "at://") {
			raw := aka[len("at://"):]
			h, err := atmos.ParseHandle(raw)
			if err == nil {
				id.Handle = h.Normalize()
				break
			}
		}
	}

	// Extract keys, keeping the first valid entry per fragment and verifying
	// that the method ID and controller belong to this document.
	for _, vm := range doc.VerificationMethod {
		if vm.Controller != "" && vm.Controller != doc.ID {
			continue
		}
		fragment := fragmentForDocID(vm.ID, doc.ID)
		if fragment == "" {
			continue
		}
		if _, exists := id.Keys[fragment]; exists {
			continue
		}
		id.Keys[fragment] = Key{
			Type:      vm.Type,
			Multibase: vm.PublicKeyMultibase,
		}
	}

	// Extract services, keeping the first valid entry per fragment.
	for _, svc := range doc.Service {
		fragment := fragmentForDocID(svc.ID, doc.ID)
		if fragment == "" {
			continue
		}
		if _, exists := id.Services[fragment]; exists {
			continue
		}
		id.Services[fragment] = ServiceEndpoint{
			Type: svc.Type,
			URL:  svc.ServiceEndpoint,
		}
	}

	return id, nil
}

// fragmentForDocID extracts the fragment from an ID belonging to docID:
// either "#frag" or docID + "#frag". Foreign DID prefixes return "".
func fragmentForDocID(id, docID string) string {
	if strings.HasPrefix(id, "#") {
		if len(id) == 1 {
			return ""
		}
		return id[1:]
	}
	if strings.HasPrefix(id, docID) && len(id) > len(docID)+1 && id[len(docID)] == '#' {
		return id[len(docID)+1:]
	}
	return ""
}
