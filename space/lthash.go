package space

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/jcalabro/atmos"
	"lukechampine.com/blake3"
)

type blake3Scratch struct {
	hsh    *blake3.Hasher
	buf    [LtHashStateSize]byte
	keyBuf [1024]byte
}

var blake3Pool = sync.Pool{
	New: func() any {
		return &blake3Scratch{
			hsh: blake3.New(LtHashStateSize, nil),
		}
	},
}

// LtHashStateSize is the fixed byte length of an LtHash state (1024 little-endian uint16 lanes).
const LtHashStateSize = 2048

// EmptyRepoDigest is SHA-256 of the all-zero 2048-byte LtHash state.
var EmptyRepoDigest = [32]byte{
	0xe5, 0xa0, 0x0a, 0xa9, 0x99, 0x1a, 0xc8, 0xa5, 0xee, 0x31, 0x09, 0x84, 0x4d, 0x84, 0xa5, 0x55,
	0x83, 0xbd, 0x20, 0x57, 0x2a, 0xd3, 0xff, 0xcd, 0x42, 0x79, 0x2f, 0x3c, 0x36, 0xb1, 0x83, 0xad,
}

// LtHash is a homomorphic set hash over Z_65536^1024 using BLAKE3 XOF.
// Always pass *LtHash by pointer to avoid copying the 2 KiB state.
type LtHash struct {
	state [LtHashStateSize]byte
}

// NewLtHash returns an empty (all-zero) LtHash.
func NewLtHash() *LtHash {
	return &LtHash{}
}

// LtHashFromState constructs an LtHash from an existing 2048-byte state.
// Passing nil or an empty slice yields an empty LtHash.
func LtHashFromState(state []byte) (*LtHash, error) {
	if len(state) == 0 {
		return &LtHash{}, nil
	}
	if len(state) != LtHashStateSize {
		return nil, fmt.Errorf("space: LtHash state must be %d bytes, got %d", LtHashStateSize, len(state))
	}
	h := &LtHash{}
	copy(h.state[:], state)
	return h, nil
}

// Add inserts a record element "{collection}/{rkey}/{cid}" into the set hash.
func (h *LtHash) Add(collection atmos.NSID, rkey atmos.RecordKey, cidStr string) {
	h.mixRecord(collection, rkey, cidStr, true)
}

// Remove deletes a record element "{collection}/{rkey}/{cid}" from the set hash.
func (h *LtHash) Remove(collection atmos.NSID, rkey atmos.RecordKey, cidStr string) {
	h.mixRecord(collection, rkey, cidStr, false)
}

// AddBytes inserts a raw byte element into the set hash.
func (h *LtHash) AddBytes(input []byte) {
	h.mixBytes(input, true)
}

// RemoveBytes removes a raw byte element from the set hash.
func (h *LtHash) RemoveBytes(input []byte) {
	h.mixBytes(input, false)
}

// ApplyOp applies a single create, update, or delete operation to the set hash.
func (h *LtHash) ApplyOp(op RepoOp) {
	if op.Prev != "" {
		h.Remove(op.Collection, op.RKey, op.Prev)
	}
	if op.CID != "" {
		h.Add(op.Collection, op.RKey, op.CID)
	}
}

// Digest returns SHA-256 of the 2048-byte state, used as commit.data.
func (h *LtHash) Digest() [32]byte {
	return sha256.Sum256(h.state[:])
}

// Matches reports whether the set hash digest equals commit.Data.
func (h *LtHash) Matches(commit Commit) bool {
	return h.Digest() == commit.Data
}

// State returns a copy of the raw 2048-byte LtHash state.
func (h *LtHash) State() [LtHashStateSize]byte {
	return h.state
}

// Clone returns an independent copy of h.
func (h *LtHash) Clone() *LtHash {
	c := *h
	return &c
}

func (h *LtHash) mixRecord(collection atmos.NSID, rkey atmos.RecordKey, cidStr string, add bool) {
	sc, _ := blake3Pool.Get().(*blake3Scratch)
	defer blake3Pool.Put(sc)

	need := len(collection) + 1 + len(rkey) + 1 + len(cidStr)
	var key []byte
	if need <= len(sc.keyBuf) {
		key = sc.keyBuf[:0]
	} else {
		key = make([]byte, 0, need)
	}
	key = append(key, collection...)
	key = append(key, '/')
	key = append(key, rkey...)
	key = append(key, '/')
	key = append(key, cidStr...)
	h.mixWithScratch(sc, key, add)
}

func (h *LtHash) mixBytes(input []byte, add bool) {
	sc, _ := blake3Pool.Get().(*blake3Scratch)
	defer blake3Pool.Put(sc)
	h.mixWithScratch(sc, input, add)
}

func (h *LtHash) mixWithScratch(sc *blake3Scratch, input []byte, add bool) {
	sc.hsh.Reset()
	_, _ = sc.hsh.Write(input)
	xof := sc.hsh.XOF()
	// Two 1024-byte reads avoid blake3's >1024B internal goroutine fan-out.
	_, _ = xof.Read(sc.buf[:1024])
	_, _ = xof.Read(sc.buf[1024:2048])

	const msbMask = uint64(0x8000800080008000)
	const loMask = ^msbMask
	for i := 0; i < LtHashStateSize; i += 8 {
		a := binary.LittleEndian.Uint64(h.state[i : i+8])
		b := binary.LittleEndian.Uint64(sc.buf[i : i+8])
		var res uint64
		if add {
			lo := (a & loMask) + (b & loMask)
			res = lo ^ ((a ^ b) & msbMask)
		} else {
			diff := (a | msbMask) - (b & loMask)
			res = diff ^ ((a ^ ^b) & msbMask)
		}
		binary.LittleEndian.PutUint64(h.state[i:i+8], res)
	}
}

// ValidateCommitTarget checks that commit has version 1 and belongs to the
// requested space and repository DID.
func ValidateCommitTarget(commit Commit, space atmos.SpaceRef, repo atmos.DID) error {
	if commit.Ver != CommitVersion {
		return fmt.Errorf("%w: unsupported commit version %d", ErrContentIntegrity, commit.Ver)
	}
	if commit.Repo != repo {
		return fmt.Errorf("%w: commit repo %q does not match requested %q", ErrContentIntegrity, commit.Repo, repo)
	}
	if commit.Space != space {
		return fmt.Errorf("%w: commit space %q does not match requested %q", ErrContentIntegrity, commit.Space, space)
	}
	if commit.Rev == "" {
		return errors.New("space: commit missing rev")
	}
	return nil
}
