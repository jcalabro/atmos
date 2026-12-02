package oauth

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"

	"github.com/jcalabro/atmos/crypto"
)

// ECPublicJWK is the JSON Web Key representation of a P-256 public key,
// used in DPoP proof JWT headers and confidential-client JWKS documents.
type ECPublicJWK struct {
	KTY string `json:"kty"`
	CRV string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
	// KeyID identifies the key used for confidential-client assertions.
	KeyID string `json:"kid,omitempty"`
}

// PublicJWK returns the JWK representation of a P-256 public key.
func PublicJWK(pub *crypto.P256PublicKey) ECPublicJWK {
	uncompressed := pub.UncompressedBytes() // 0x04 || X(32) || Y(32)
	return ECPublicJWK{
		KTY: "EC",
		CRV: "P-256",
		X:   base64.RawURLEncoding.EncodeToString(uncompressed[1:33]),
		Y:   base64.RawURLEncoding.EncodeToString(uncompressed[33:65]),
	}
}

func validateClientPublicJWK(key ECPublicJWK) error {
	if key.KeyID == "" {
		return fmt.Errorf("oauth: public JWK in jwks requires kid")
	}
	if key.KTY != "EC" || key.CRV != "P-256" {
		return fmt.Errorf("oauth: public JWK in jwks must be an EC P-256 key")
	}
	x, err := base64.RawURLEncoding.DecodeString(key.X)
	if err != nil || len(x) != 32 {
		return fmt.Errorf("oauth: public JWK in jwks has invalid x coordinate")
	}
	y, err := base64.RawURLEncoding.DecodeString(key.Y)
	if err != nil || len(y) != 32 {
		return fmt.Errorf("oauth: public JWK in jwks has invalid y coordinate")
	}
	compressed := make([]byte, 33)
	compressed[0] = 2 + (y[31] & 1)
	copy(compressed[1:], x)
	pub, err := crypto.ParsePublicBytesP256(compressed)
	if err != nil || !bytes.Equal(pub.UncompressedBytes()[33:65], y) {
		return fmt.Errorf("oauth: public JWK in jwks is not a P-256 point")
	}
	return nil
}

// JWKS is a JSON Web Key Set document used by confidential OAuth clients.
type JWKS struct {
	Keys []ECPublicJWK `json:"keys"`
}

// ParseJWKS parses a JSON Web Key Set document.
func ParseJWKS(data []byte) (*JWKS, error) {
	var set JWKS
	if err := json.Unmarshal(data, &set); err != nil {
		return nil, fmt.Errorf("oauth: parse jwks: %w", err)
	}
	return &set, nil
}

// ParsePublicJWK converts an EC public JWK (P-256 or secp256k1) into a crypto.PublicKey.
func ParsePublicJWK(key ECPublicJWK) (crypto.PublicKey, error) {
	if key.KTY != "EC" {
		return nil, fmt.Errorf("oauth: unsupported JWK kty %q", key.KTY)
	}
	x, err := base64.RawURLEncoding.DecodeString(key.X)
	if err != nil || len(x) != 32 {
		return nil, fmt.Errorf("oauth: invalid JWK x coordinate")
	}
	y, err := base64.RawURLEncoding.DecodeString(key.Y)
	if err != nil || len(y) != 32 {
		return nil, fmt.Errorf("oauth: invalid JWK y coordinate")
	}
	switch key.CRV {
	case "P-256":
		uncompressed := make([]byte, 65)
		uncompressed[0] = 0x04
		copy(uncompressed[1:33], x)
		copy(uncompressed[33:65], y)
		return crypto.ParsePublicUncompressedP256(uncompressed)
	case "secp256k1":
		if !isOnSecp256k1(x, y) {
			return nil, fmt.Errorf("oauth: JWK point is not on secp256k1")
		}
		compressed := make([]byte, 33)
		compressed[0] = 2 + (y[31] & 1)
		copy(compressed[1:], x)
		return crypto.ParsePublicBytesK256(compressed)
	default:
		return nil, fmt.Errorf("oauth: unsupported JWK crv %q", key.CRV)
	}
}

var secp256k1P, _ = new(big.Int).SetString("FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEFFFFFC2F", 16)

func isOnSecp256k1(xBytes, yBytes []byte) bool {
	x := new(big.Int).SetBytes(xBytes)
	y := new(big.Int).SetBytes(yBytes)
	if x.Cmp(secp256k1P) >= 0 || y.Cmp(secp256k1P) >= 0 {
		return false
	}
	lhs := new(big.Int).Mul(y, y)
	lhs.Mod(lhs, secp256k1P)
	rhs := new(big.Int).Mul(x, x)
	rhs.Mul(rhs, x)
	rhs.Add(rhs, big.NewInt(7))
	rhs.Mod(rhs, secp256k1P)
	return lhs.Cmp(rhs) == 0
}

// SelectKeys returns all valid EC public keys matching kid (or all valid keys
// when kid is empty).
func (j *JWKS) SelectKeys(kid string) []crypto.PublicKey {
	if j == nil {
		return nil
	}
	var out []crypto.PublicKey
	for _, k := range j.Keys {
		if kid != "" && k.KeyID != kid {
			continue
		}
		if pub, err := ParsePublicJWK(k); err == nil {
			out = append(out, pub)
		}
	}
	return out
}
