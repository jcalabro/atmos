package space

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"

	"github.com/jcalabro/atmos"
	"lukechampine.com/blake3"
	"lukechampine.com/blake3/guts"
)

type blake3Scratch struct {
	hsh *blake3.Hasher
	buf [LtHashStateSize]byte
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
	need := len(collection) + 1 + len(rkey) + 1 + len(cidStr)
	if need <= 512 {
		var keyBuf [512]byte
		pos := copy(keyBuf[:], collection)
		keyBuf[pos] = '/'
		pos++
		pos += copy(keyBuf[pos:], rkey)
		keyBuf[pos] = '/'
		pos++
		pos += copy(keyBuf[pos:], cidStr)
		h.mixSmall(keyBuf[:pos], add)
		return
	}
	key := make([]byte, 0, need)
	key = append(key, collection...)
	key = append(key, '/')
	key = append(key, rkey...)
	key = append(key, '/')
	key = append(key, cidStr...)
	h.mixBytes(key, add)
}

func (h *LtHash) mixBytes(input []byte, add bool) {
	// Fast stack-only path for single-chunk inputs (<= 1024 bytes): zero
	// sync.Pool lock/unlock and zero Hasher/OutputReader wrapper overhead.
	if len(input) <= guts.ChunkSize {
		h.mixSmall(input, add)
		return
	}
	sc, _ := blake3Pool.Get().(*blake3Scratch)
	defer blake3Pool.Put(sc)
	sc.hsh.Reset()
	_, _ = sc.hsh.Write(input)
	xof := sc.hsh.XOF()
	_, _ = xof.Read(sc.buf[:1024])
	_, _ = xof.Read(sc.buf[1024:2048])
	if add {
		ltHashAdd2048(&h.state, &sc.buf)
	} else {
		ltHashSub2048(&h.state, &sc.buf)
	}
}

func (h *LtHash) mixSmall(input []byte, add bool) {
	var n guts.Node
	if len(input) <= guts.BlockSize {
		n = guts.Node{
			CV:       guts.IV,
			Block:    guts.PadBlock(input),
			BlockLen: uint32(len(input)),
			Flags:    guts.FlagChunkStart | guts.FlagChunkEnd | guts.FlagRoot,
		}
	} else {
		n = guts.CompressSlice(input, &guts.IV, 0, 0)
		n.Flags |= guts.FlagRoot
	}

	var xof [LtHashStateSize]byte
	n.Counter = 0
	guts.CompressBlocks((*[1024]byte)(xof[:1024]), n)
	n.Counter = 16
	guts.CompressBlocks((*[1024]byte)(xof[1024:2048]), n)

	if add {
		ltHashAdd2048(&h.state, &xof)
	} else {
		ltHashSub2048(&h.state, &xof)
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
