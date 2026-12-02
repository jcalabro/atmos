package crypto

import (
	"errors"
	"fmt"
	"strings"
)

// ParsePublicDIDKey parses a did:key string and returns the public key.
func ParsePublicDIDKey(s string) (PublicKey, error) {
	if !strings.HasPrefix(s, "did:key:") {
		return nil, errors.New("crypto: not a did:key string")
	}
	return ParsePublicMultibase(s[8:])
}

// ParseP256DIDKey parses a did:key string and ensures it is a P-256 public key.
func ParseP256DIDKey(didKey string) (*P256PublicKey, error) {
	pub, err := ParsePublicDIDKey(didKey)
	if err != nil {
		return nil, err
	}
	p256, ok := pub.(*P256PublicKey)
	if !ok {
		return nil, errors.New("crypto: expected P-256 did:key")
	}
	return p256, nil
}

// ParseLegacyP256Multibase parses a z-prefixed base58btc multibase string from
// an EcdsaSecp256r1VerificationKey2019 DID verification method, accepting bare
// SEC1 P-256 bytes (33-byte compressed or 65-byte uncompressed) as well as
// multicodec-prefixed P-256 bytes (35 bytes).
func ParseLegacyP256Multibase(s string) (*P256PublicKey, error) {
	raw, err := decodeMultibaseRaw(s)
	if err != nil {
		return nil, err
	}
	switch len(raw) {
	case 33:
		return ParsePublicBytesP256(raw)
	case 35:
		if matchPrefix(raw[:2], multicodecP256Pub) {
			return ParsePublicBytesP256(raw[2:])
		}
		return nil, fmt.Errorf("crypto: unknown multicodec prefix [0x%02x, 0x%02x]", raw[0], raw[1])
	case 65:
		return ParsePublicUncompressedP256(raw)
	default:
		return nil, fmt.Errorf("crypto: invalid legacy P-256 key length %d", len(raw))
	}
}

// ParsePublicMultibase parses a z-prefixed base58btc multicodec public key.
func ParsePublicMultibase(s string) (PublicKey, error) {
	prefix, keyBytes, err := decodeMultibase(s)
	if err != nil {
		return nil, err
	}

	if matchPrefix(prefix, multicodecP256Pub) {
		return ParsePublicBytesP256(keyBytes)
	}
	if matchPrefix(prefix, multicodecK256Pub) {
		return ParsePublicBytesK256(keyBytes)
	}

	return nil, fmt.Errorf("crypto: unknown multicodec prefix [0x%02x, 0x%02x]", prefix[0], prefix[1])
}
