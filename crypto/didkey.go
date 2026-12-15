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
	if !strings.HasPrefix(didKey, "did:key:") {
		return nil, errors.New("crypto: not a did:key string")
	}
	var buf [104]byte
	raw, err := decodeMultibaseInto(&buf, didKey[8:])
	if err != nil {
		return nil, err
	}
	if len(raw) < 2 {
		return nil, errors.New("crypto: multibase data too short for multicodec prefix")
	}
	if !matchPrefix(raw[:2], multicodecP256Pub) {
		if matchPrefix(raw[:2], multicodecK256Pub) {
			return nil, errors.New("crypto: expected P-256 did:key")
		}
		return nil, fmt.Errorf("crypto: unknown multicodec prefix [0x%02x, 0x%02x]", raw[0], raw[1])
	}
	return ParsePublicBytesP256(raw[2:])
}

// DecompressP256DIDKey parses a P-256 did:key string and decompresses its
// 33-byte SEC1 payload directly into a 65-byte uncompressed SEC1 point
// (0x04 || X || Y) with zero heap allocations.
func DecompressP256DIDKey(didKey string) ([65]byte, error) {
	var out [65]byte
	if !strings.HasPrefix(didKey, "did:key:") {
		return out, errors.New("crypto: not a did:key string")
	}
	var buf [104]byte
	raw, err := decodeMultibaseInto(&buf, didKey[8:])
	if err != nil {
		return out, err
	}
	if len(raw) < 2 {
		return out, errors.New("crypto: multibase data too short for multicodec prefix")
	}
	if !matchPrefix(raw[:2], multicodecP256Pub) {
		return out, errors.New("crypto: expected P-256 did:key")
	}
	if len(raw[2:]) != 33 {
		return out, errors.New("crypto: P-256 compressed public key must be 33 bytes")
	}
	if !decompressP256(&out, raw[2:]) {
		return out, errors.New("crypto: invalid P-256 compressed public key")
	}
	return out, nil
}

// ParseLegacyP256Multibase parses a z-prefixed base58btc multibase string from
// an EcdsaSecp256r1VerificationKey2019 DID verification method, accepting bare
// SEC1 P-256 bytes (33-byte compressed or 65-byte uncompressed) as well as
// multicodec-prefixed P-256 bytes (35 bytes).
func ParseLegacyP256Multibase(s string) (*P256PublicKey, error) {
	var buf [104]byte
	raw, err := decodeMultibaseInto(&buf, s)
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
	var buf [104]byte
	raw, err := decodeMultibaseInto(&buf, s)
	if err != nil {
		return nil, err
	}
	if len(raw) < 2 {
		return nil, errors.New("crypto: multibase data too short for multicodec prefix")
	}
	prefix := raw[:2]
	keyBytes := raw[2:]

	if matchPrefix(prefix, multicodecP256Pub) {
		return ParsePublicBytesP256(keyBytes)
	}
	if matchPrefix(prefix, multicodecK256Pub) {
		return ParsePublicBytesK256(keyBytes)
	}

	return nil, fmt.Errorf("crypto: unknown multicodec prefix [0x%02x, 0x%02x]", prefix[0], prefix[1])
}
