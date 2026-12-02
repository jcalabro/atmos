package space

import (
	"crypto/hpke"
	"fmt"

	"github.com/jcalabro/atmos/crypto"
)

var hpkeInfo = []byte("atproto-mac")

// EncapsulateMACKey performs ephemeral HPKE Base (RFC 9180 §6.2) export-only
// key agreement against recipientPub (#atproto_kem P-256), returning the
// ephemeral P-256 did:key share and the 32-byte shared MAC secret.
func EncapsulateMACKey(recipientPub *crypto.P256PublicKey) (keyShareDIDKey string, secret [32]byte, err error) {
	if recipientPub == nil {
		return "", secret, fmt.Errorf("%w: nil recipient key", ErrInvalidKEMKey)
	}
	ecdhPub, err := recipientPub.ECDH()
	if err != nil {
		return "", secret, fmt.Errorf("%w: %w", ErrInvalidKEMKey, err)
	}
	pkR, err := hpke.NewDHKEMPublicKey(ecdhPub)
	if err != nil {
		return "", secret, fmt.Errorf("%w: %w", ErrInvalidKEMKey, err)
	}
	enc, sender, err := hpke.NewSender(pkR, hpke.HKDFSHA256(), hpke.ExportOnly(), hpkeInfo)
	if err != nil {
		return "", secret, fmt.Errorf("%w: %w", ErrInvalidKEMKey, err)
	}
	ephPub, err := crypto.ParsePublicUncompressedP256(enc)
	if err != nil {
		return "", secret, fmt.Errorf("%w: %w", ErrInvalidKEMKey, err)
	}
	raw, err := sender.Export("", 32)
	if err != nil {
		return "", secret, err
	}
	copy(secret[:], raw)
	return ephPub.DIDKey(), secret, nil
}

// DecapsulateMACKey derives the 32-byte shared MAC secret from the recipient's
// #atproto_kem private key and the sender's ephemeral P-256 did:key share.
func DecapsulateMACKey(recipientPriv *crypto.P256PrivateKey, keyShareDIDKey string) (secret [32]byte, err error) {
	if recipientPriv == nil {
		return secret, fmt.Errorf("%w: nil recipient private key", ErrInvalidKEMKey)
	}
	ephPub, err := crypto.ParseP256DIDKey(keyShareDIDKey)
	if err != nil {
		return secret, fmt.Errorf("%w: %w", ErrInvalidSpaceMAC, err)
	}
	ecdhPriv, err := recipientPriv.ECDH()
	if err != nil {
		return secret, fmt.Errorf("%w: %w", ErrInvalidKEMKey, err)
	}
	skR, err := hpke.NewDHKEMPrivateKey(ecdhPriv)
	if err != nil {
		return secret, fmt.Errorf("%w: %w", ErrInvalidKEMKey, err)
	}
	recip, err := hpke.NewRecipient(ephPub.UncompressedBytes(), skR, hpke.HKDFSHA256(), hpke.ExportOnly(), hpkeInfo)
	if err != nil {
		return secret, fmt.Errorf("%w: %w", ErrInvalidSpaceMAC, err)
	}
	raw, err := recip.Export("", 32)
	if err != nil {
		return secret, err
	}
	copy(secret[:], raw)
	return secret, nil
}
