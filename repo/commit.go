package repo

import (
	"errors"
	"fmt"

	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
)

// Commit is a signed ATProto repository commit.
type Commit struct {
	DID     string    // "did"
	Version int64     // "version"
	Prev    *cbor.CID // "prev" — always serialized, even as null
	Data    cbor.CID  // "data" — MST root CID
	Rev     string    // "rev" — TID revision
	Sig     []byte    // "sig" — signature bytes
}

// Precomputed CBOR key bytes for commit fields.
// DAG-CBOR key order (shorter first, then lex): did(3), rev(3), sig(3), data(4), prev(4), version(7).
var (
	commitKeyDID     = cbor.AppendTextKey(nil, "did")
	commitKeyRev     = cbor.AppendTextKey(nil, "rev")
	commitKeySig     = cbor.AppendTextKey(nil, "sig")
	commitKeyData    = cbor.AppendTextKey(nil, "data")
	commitKeyPrev    = cbor.AppendTextKey(nil, "prev")
	commitKeyVersion = cbor.AppendTextKey(nil, "version")
)

// EncodeCBOR returns the DAG-CBOR encoding of the full signed commit.
// The CID of the returned bytes is the commit CID.
func (c *Commit) EncodeCBOR() ([]byte, error) {
	return encodeCommit(c)
}

// DecodeCommitCBOR decodes a commit block from its raw DAG-CBOR bytes.
// The commit's Data field is the MST root CID; its Sig is the
// signature to be verified against the controller's signing key.
func DecodeCommitCBOR(data []byte) (*Commit, error) {
	return decodeCommit(data)
}

// validCommitVersion reports whether v is an encodable commit version. The
// decoder only accepts 2 or 3, so encoding anything else (in particular a
// negative value, which would be cast to a huge uint64) would produce a commit
// that cannot round-trip and whose CID is meaningless.
func validCommitVersion(v int64) bool { return v == 2 || v == 3 }

// encodeCommit encodes a commit to DAG-CBOR bytes.
func encodeCommit(c *Commit) ([]byte, error) {
	if !validCommitVersion(c.Version) {
		return nil, fmt.Errorf("repo: unsupported commit version %d, expected 2 or 3", c.Version)
	}

	// Pre-size: map(6) header + 6 keys + values ≈ 256 bytes typical
	buf := make([]byte, 0, 256+len(c.DID)+len(c.Rev)+len(c.Sig))

	buf = cbor.AppendMapHeader(buf, 6)

	// "did"
	buf = append(buf, commitKeyDID...)
	buf = cbor.AppendText(buf, c.DID)

	// "rev"
	buf = append(buf, commitKeyRev...)
	buf = cbor.AppendText(buf, c.Rev)

	// "sig"
	buf = append(buf, commitKeySig...)
	buf = cbor.AppendBytes(buf, c.Sig)

	// "data"
	buf = append(buf, commitKeyData...)
	buf = cbor.AppendCIDLink(buf, &c.Data)

	// "prev"
	buf = append(buf, commitKeyPrev...)
	if c.Prev != nil {
		buf = cbor.AppendCIDLink(buf, c.Prev)
	} else {
		buf = cbor.AppendNull(buf)
	}

	// "version"
	buf = append(buf, commitKeyVersion...)
	buf = cbor.AppendUint(buf, uint64(c.Version))

	return buf, nil
}

// UnsignedBytes returns the DAG-CBOR encoding of the commit without the sig field.
func (c *Commit) UnsignedBytes() ([]byte, error) {
	if !validCommitVersion(c.Version) {
		return nil, fmt.Errorf("repo: unsupported commit version %d, expected 2 or 3", c.Version)
	}
	buf := make([]byte, 0, 128+len(c.DID)+len(c.Rev))
	return c.appendUnsignedBytes(buf), nil
}

func (c *Commit) appendUnsignedBytes(buf []byte) []byte {
	buf = cbor.AppendMapHeader(buf, 5)

	// "did"
	buf = append(buf, commitKeyDID...)
	buf = cbor.AppendText(buf, c.DID)

	// "rev"
	buf = append(buf, commitKeyRev...)
	buf = cbor.AppendText(buf, c.Rev)

	// "data"
	buf = append(buf, commitKeyData...)
	buf = cbor.AppendCIDLink(buf, &c.Data)

	// "prev"
	buf = append(buf, commitKeyPrev...)
	if c.Prev != nil {
		buf = cbor.AppendCIDLink(buf, c.Prev)
	} else {
		buf = cbor.AppendNull(buf)
	}

	// "version"
	buf = append(buf, commitKeyVersion...)
	return cbor.AppendUint(buf, uint64(c.Version))
}

// Sign signs the commit with the given private key.
func (c *Commit) Sign(key crypto.PrivateKey) error {
	if !validCommitVersion(c.Version) {
		return fmt.Errorf("repo: encoding unsigned commit: repo: unsupported commit version %d, expected 2 or 3", c.Version)
	}
	var scratch [256]byte
	unsigned := c.appendUnsignedBytes(scratch[:0])
	var (
		sig []byte
		err error
	)
	switch k := key.(type) {
	case *crypto.P256PrivateKey:
		sig, err = k.HashAndSign(unsigned)
	case *crypto.K256PrivateKey:
		sig, err = k.HashAndSign(unsigned)
	default:
		sig, err = key.HashAndSign(append([]byte(nil), unsigned...))
	}
	if err != nil {
		return fmt.Errorf("repo: signing commit: %w", err)
	}
	c.Sig = sig
	return nil
}

// VerifySignature verifies the commit signature against the given public key.
func (c *Commit) VerifySignature(key crypto.PublicKey) error {
	if len(c.Sig) == 0 {
		return errors.New("repo: commit has no signature")
	}
	if !validCommitVersion(c.Version) {
		return fmt.Errorf("repo: encoding unsigned commit: repo: unsupported commit version %d, expected 2 or 3", c.Version)
	}
	var scratch [256]byte
	unsigned := c.appendUnsignedBytes(scratch[:0])
	switch k := key.(type) {
	case *crypto.P256PublicKey:
		return k.HashAndVerify(unsigned, c.Sig)
	case *crypto.K256PublicKey:
		return k.HashAndVerify(unsigned, c.Sig)
	default:
		return key.HashAndVerify(append([]byte(nil), unsigned...), c.Sig)
	}
}

type commitWithPrev struct {
	c    Commit
	prev cbor.CID
}

// decodeCommit decodes a commit directly from canonical DAG-CBOR bytes without
// allocating an intermediate map[string]any.
func decodeCommit(data []byte) (*Commit, error) {
	if len(data) == 0 {
		return nil, errors.New("repo: decoding commit: cbor: empty input")
	}
	if data[0]>>5 != 5 {
		// Validate that the non-map CBOR item itself is well-formed before reporting type error.
		end, err := cbor.SkipValue(data, 0)
		if err != nil {
			return nil, fmt.Errorf("repo: decoding commit: %w", err)
		}
		if err := cbor.CheckTrailingData(end, len(data)); err != nil {
			return nil, fmt.Errorf("repo: decoding commit: %w", err)
		}
		return nil, errors.New("repo: commit is not a CBOR map")
	}

	count, pos, err := cbor.ReadMapHeader(data, 0)
	if err != nil {
		return nil, fmt.Errorf("repo: decoding commit: %w", err)
	}

	var (
		prevKeyStart, prevKeyEnd int
		didRaw, revRaw           string
		sigBytes                 []byte
		dataCID, prevCID         cbor.CID
		ver                      int64
		hasDID, hasRev, hasSig   bool
		hasData, hasPrev, hasVer bool
		typeErr                  error
	)

	recordTypeErr := func(msg string) error {
		if typeErr == nil {
			typeErr = errors.New(msg)
		}
		var skipErr error
		pos, skipErr = cbor.SkipValue(data, pos)
		return skipErr
	}

	for i := range count {
		keyStart, keyEnd, newPos, err := cbor.ReadTextKey(data, pos)
		if err != nil {
			return nil, fmt.Errorf("repo: decoding commit: %w", err)
		}
		if i > 0 {
			if err := cbor.CheckMapKeyOrder(data, prevKeyStart, prevKeyEnd, keyStart, keyEnd); err != nil {
				return nil, fmt.Errorf("repo: decoding commit: %w", err)
			}
		}
		prevKeyStart, prevKeyEnd = keyStart, keyEnd
		pos = newPos

		if pos >= len(data) {
			return nil, errors.New("repo: decoding commit: cbor: unexpected end of data")
		}

		switch string(data[keyStart:keyEnd]) {
		case "did":
			hasDID = true
			if data[pos]>>5 != 3 {
				if err := recordTypeErr("repo: commit 'did' is not a string"); err != nil {
					return nil, fmt.Errorf("repo: decoding commit: %w", err)
				}
				continue
			}
			didRaw, pos, err = cbor.ReadText(data, pos)
		case "rev":
			hasRev = true
			if data[pos]>>5 != 3 {
				if err := recordTypeErr("repo: commit 'rev' is not a string"); err != nil {
					return nil, fmt.Errorf("repo: decoding commit: %w", err)
				}
				continue
			}
			revRaw, pos, err = cbor.ReadText(data, pos)
		case "sig":
			hasSig = true
			if data[pos]>>5 != 2 {
				if err := recordTypeErr("repo: commit 'sig' is not bytes"); err != nil {
					return nil, fmt.Errorf("repo: decoding commit: %w", err)
				}
				continue
			}
			sigBytes, pos, err = cbor.ReadBytes(data, pos)
		case "data":
			hasData = true
			if data[pos]>>5 != 6 {
				if err := recordTypeErr("repo: commit 'data' is not a CID"); err != nil {
					return nil, fmt.Errorf("repo: decoding commit: %w", err)
				}
				continue
			}
			dataCID, pos, err = cbor.ReadCIDLink(data, pos)
		case "prev":
			if cbor.IsNull(data, pos) {
				pos++
				continue
			}
			if data[pos]>>5 != 6 {
				if err := recordTypeErr("repo: commit 'prev' is not a CID"); err != nil {
					return nil, fmt.Errorf("repo: decoding commit: %w", err)
				}
				continue
			}
			hasPrev = true
			prevCID, pos, err = cbor.ReadCIDLink(data, pos)
		case "version":
			hasVer = true
			if m := data[pos] >> 5; m != 0 && m != 1 {
				if err := recordTypeErr("repo: commit 'version' is not an integer"); err != nil {
					return nil, fmt.Errorf("repo: decoding commit: %w", err)
				}
				continue
			}
			ver, pos, err = cbor.ReadInt(data, pos)
		default:
			pos, err = cbor.SkipValue(data, pos)
		}
		if err != nil {
			return nil, fmt.Errorf("repo: decoding commit: %w", err)
		}
	}

	if err := cbor.CheckTrailingData(pos, len(data)); err != nil {
		return nil, fmt.Errorf("repo: decoding commit: %w", err)
	}
	if typeErr != nil {
		return nil, typeErr
	}

	if !hasVer {
		return nil, errors.New("repo: commit missing 'version'")
	}
	if ver != 2 && ver != 3 {
		return nil, fmt.Errorf("repo: unsupported commit version %d, expected 2 or 3", ver)
	}
	if !hasDID {
		return nil, errors.New("repo: commit missing 'did'")
	}
	if !hasData {
		return nil, errors.New("repo: commit missing 'data'")
	}
	if !hasRev && ver == 3 {
		return nil, errors.New("repo: v3 commit missing required 'rev'")
	}
	if !hasSig && ver == 3 {
		return nil, errors.New("repo: v3 commit missing required 'sig'")
	}

	var strScratch [128]byte
	sb := append(strScratch[:0], didRaw...)
	sb = append(sb, revRaw...)
	ownedStr := string(sb)

	w := &commitWithPrev{}
	w.c.Version = ver
	w.c.DID = ownedStr[:len(didRaw)]
	w.c.Rev = ownedStr[len(didRaw):]
	w.c.Data = dataCID
	w.c.Sig = sigBytes
	if hasPrev {
		w.prev = prevCID
		w.c.Prev = &w.prev
	}
	return &w.c, nil
}
