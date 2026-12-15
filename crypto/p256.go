package crypto

import (
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hpke"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"math/big"
	"sync/atomic"
)

var (
	p256Curve     = elliptic.P256()
	p256Order     = p256Curve.Params().N //nolint:staticcheck
	p256HalfOrder = new(big.Int).Rsh(p256Order, 1)
)

type hpkePrivHolder struct {
	key hpke.PrivateKey
}

type hpkePubHolder struct {
	key hpke.PublicKey
}

// P256PrivateKey is a P-256 private key.
type P256PrivateKey struct {
	key     *ecdsa.PrivateKey
	ecdhKey atomic.Pointer[ecdh.PrivateKey]
	hpkeKey atomic.Pointer[hpkePrivHolder]
}

// String redacts the secret scalar so a private key is never accidentally
// logged via %v / %s.
func (k *P256PrivateKey) String() string { return "P256PrivateKey(REDACTED)" }

// GoString redacts the secret scalar for the %#v verb.
func (k *P256PrivateKey) GoString() string { return "P256PrivateKey(REDACTED)" }

// GenerateP256 creates a new random P-256 key pair.
func GenerateP256() (*P256PrivateKey, error) {
	key, err := ecdsa.GenerateKey(p256Curve, rand.Reader)
	if err != nil {
		return nil, err
	}
	return &P256PrivateKey{key: key}, nil
}

// ParsePrivateP256 parses a P-256 private key from a raw 32-byte scalar.
func ParsePrivateP256(raw []byte) (*P256PrivateKey, error) {
	key, err := ecdsa.ParseRawPrivateKey(p256Curve, raw)
	if err != nil {
		return nil, err
	}
	return &P256PrivateKey{key: key}, nil
}

// Bytes returns the raw 32-byte private key scalar.
func (k *P256PrivateKey) Bytes() []byte {
	b, err := k.key.Bytes()
	if err != nil {
		panic("crypto: failed to encode P-256 private key: " + err.Error())
	}
	return b
}

// PublicKey returns the corresponding P-256 public key.
func (k *P256PrivateKey) PublicKey() PublicKey {
	uncompressed, err := k.key.PublicKey.Bytes()
	if err != nil {
		panic("crypto: failed to encode P-256 public key: " + err.Error())
	}
	pk := &P256PublicKey{key: &k.key.PublicKey}
	compressP256Into(&pk.compressed, uncompressed)
	return pk
}

// ECDH returns the stdlib crypto/ecdh P-256 private key for key agreement and HPKE.
func (k *P256PrivateKey) ECDH() (*ecdh.PrivateKey, error) {
	if cached := k.ecdhKey.Load(); cached != nil {
		return cached, nil
	}
	priv, err := k.key.ECDH()
	if err != nil {
		return nil, err
	}
	k.ecdhKey.Store(priv)
	return priv, nil
}

// HPKEPrivateKey returns a cached stdlib crypto/hpke DHKEM P-256 private key.
func (k *P256PrivateKey) HPKEPrivateKey() (hpke.PrivateKey, error) {
	if cached := k.hpkeKey.Load(); cached != nil {
		return cached.key, nil
	}
	ecdhPriv, err := k.ECDH()
	if err != nil {
		return nil, err
	}
	sk, err := hpke.NewDHKEMPrivateKey(ecdhPriv)
	if err != nil {
		return nil, err
	}
	k.hpkeKey.Store(&hpkePrivHolder{key: sk})
	return sk, nil
}

// HashAndSign computes SHA-256 of content and signs with low-S normalization.
func (k *P256PrivateKey) HashAndSign(content []byte) ([]byte, error) {
	hash := sha256.Sum256(content)
	der, err := ecdsa.SignASN1(rand.Reader, k.key, hash[:])
	if err != nil {
		return nil, err
	}
	return p256DERToCompact(der)
}

// P256PublicKey is a P-256 public key.
type P256PublicKey struct {
	key        *ecdsa.PublicKey
	compressed [33]byte
	ecdhKey    atomic.Pointer[ecdh.PublicKey]
	hpkeKey    atomic.Pointer[hpkePubHolder]
}

// ParsePublicBytesP256 parses a compressed SEC1 P-256 public key (33 bytes).
func ParsePublicBytesP256(compressed []byte) (*P256PublicKey, error) {
	if len(compressed) != 33 {
		return nil, errors.New("crypto: P-256 compressed public key must be 33 bytes")
	}
	var uncompressed [65]byte
	if !decompressP256(&uncompressed, compressed) {
		return nil, errors.New("crypto: invalid P-256 compressed public key")
	}
	key, err := ecdsa.ParseUncompressedPublicKey(p256Curve, uncompressed[:])
	if err != nil {
		return nil, err
	}
	pk := &P256PublicKey{key: key}
	copy(pk.compressed[:], compressed)
	return pk, nil
}

// ParsePublicUncompressedP256 parses an uncompressed SEC1 P-256 public key
// (65 bytes: 0x04 || X || Y).
func ParsePublicUncompressedP256(uncompressed []byte) (*P256PublicKey, error) {
	if len(uncompressed) != 65 || uncompressed[0] != 0x04 {
		return nil, errors.New("crypto: P-256 uncompressed public key must be 65 bytes starting with 0x04")
	}
	key, err := ecdsa.ParseUncompressedPublicKey(p256Curve, uncompressed)
	if err != nil {
		return nil, err
	}
	pk := &P256PublicKey{key: key}
	compressP256Into(&pk.compressed, uncompressed)
	return pk, nil
}

// FormatP256DIDKeyUncompressed formats a validated 65-byte uncompressed SEC1
// P-256 point (0x04 || X || Y) directly as a did:key string without allocating
// intermediate public key wrappers.
func FormatP256DIDKeyUncompressed(uncompressed []byte) (string, error) {
	if len(uncompressed) != 65 || uncompressed[0] != 0x04 {
		return "", errors.New("crypto: P-256 uncompressed public key must be 65 bytes starting with 0x04")
	}
	var comp [33]byte
	compressP256Into(&comp, uncompressed)
	return encodeDIDKey33(multicodecP256PubArr, &comp), nil
}

// ECDH returns the stdlib crypto/ecdh P-256 public key for key agreement and HPKE.
func (k *P256PublicKey) ECDH() (*ecdh.PublicKey, error) {
	if cached := k.ecdhKey.Load(); cached != nil {
		return cached, nil
	}
	pub, err := k.key.ECDH()
	if err != nil {
		return nil, err
	}
	k.ecdhKey.Store(pub)
	return pub, nil
}

// HPKEPublicKey returns a cached stdlib crypto/hpke DHKEM P-256 public key.
func (k *P256PublicKey) HPKEPublicKey() (hpke.PublicKey, error) {
	if cached := k.hpkeKey.Load(); cached != nil {
		return cached.key, nil
	}
	ecdhPub, err := k.ECDH()
	if err != nil {
		return nil, err
	}
	pk, err := hpke.NewDHKEMPublicKey(ecdhPub)
	if err != nil {
		return nil, err
	}
	k.hpkeKey.Store(&hpkePubHolder{key: pk})
	return pk, nil
}

// Bytes returns the compressed SEC1 public key (33 bytes).
func (k *P256PublicKey) Bytes() []byte {
	out := make([]byte, 33)
	copy(out, k.compressed[:])
	return out
}

// UncompressedBytes returns the uncompressed SEC1 encoding of the public key:
// 0x04 || X (32 bytes) || Y (32 bytes) = 65 bytes total.
// This is useful for extracting the X and Y coordinates for JWK serialization.
func (k *P256PublicKey) UncompressedBytes() []byte {
	b, err := k.key.Bytes()
	if err != nil {
		panic("crypto: failed to encode P-256 public key: " + err.Error())
	}
	return b
}

// HashAndVerify computes SHA-256 and verifies the signature, rejecting high-S.
func (k *P256PublicKey) HashAndVerify(content, sig []byte) error {
	return k.verify(content, sig, true)
}

// HashAndVerifyLenient is like [P256PublicKey.HashAndVerify] but accepts high-S signatures.
func (k *P256PublicKey) HashAndVerifyLenient(content, sig []byte) error {
	return k.verify(content, sig, false)
}

func (k *P256PublicKey) verify(content, sig []byte, strictLowS bool) error {
	var derBuf [72]byte
	der, err := p256CompactToDER(&derBuf, sig, strictLowS)
	if err != nil {
		return err
	}
	hash := sha256.Sum256(content)
	if !ecdsa.VerifyASN1(k.key, hash[:], der) {
		return errP256Verify
	}
	return nil
}

// DIDKey returns the did:key string for this P-256 public key.
func (k *P256PublicKey) DIDKey() string {
	return encodeDIDKey33(multicodecP256PubArr, &k.compressed)
}

// Multibase returns the z-prefixed base58btc multicodec encoding.
func (k *P256PublicKey) Multibase() string {
	return encodeMultibase33(multicodecP256PubArr, &k.compressed)
}

// Equal reports whether two P-256 public keys are identical.
func (k *P256PublicKey) Equal(other PublicKey) bool {
	o, ok := other.(*P256PublicKey)
	if !ok {
		return false
	}
	return k.compressed == o.compressed
}

func compressP256Into(dst *[33]byte, uncompressed []byte) {
	if len(uncompressed) != 65 || uncompressed[0] != 0x04 {
		panic("crypto: invalid uncompressed P-256 point")
	}
	dst[0] = 0x02 | (uncompressed[64] & 1)
	copy(dst[1:], uncompressed[1:33])
}
