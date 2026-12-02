// Package space implements ATProto Spaces (Proposal 0016): LtHash set-hash
// digests, ephemeral HPKE key agreement, Space Credentials and delegation JWTs,
// RFC 9651/9421 proof-of-possession and deniable response MACs, STAR archive
// profiles, and high-level client, sync, and server helpers.
package space

import (
	"errors"

	"github.com/jcalabro/atmos"
)

const (
	// CommitVersion is the current space repository commit version.
	CommitVersion = 1
	// SpaceMetaVersion is the current atproto-space-meta archive version.
	SpaceMetaVersion = 1

	// RepoStarType is the STAR metadata $type for space repository snapshots.
	RepoStarType = "atproto-space-repo"
	// SpaceMetaStarType is the STAR metadata $type for space metadata exports.
	SpaceMetaStarType = "atproto-space-meta"

	// MaxStarMetaLength is the 64 KiB STAR metadata cap for Space profiles.
	MaxStarMetaLength = 64 << 10
	// MaxStarKeyLength is the 4 KiB STAR key cap for Space profiles.
	MaxStarKeyLength = 4 << 10
	// MaxStarValueLength is the 1 MiB STAR value cap for Space profiles.
	MaxStarValueLength = 1 << 20
)

var (
	// ErrInvalidKEMKey indicates a missing, malformed, or non-P-256 KEM key.
	ErrInvalidKEMKey = errors.New("space: invalid KEM key")
	// ErrInvalidSpaceMAC indicates a malformed Accept-Signature header or invalid response MAC.
	ErrInvalidSpaceMAC = errors.New("space: invalid MAC")
	// ErrInvalidSignature indicates an invalid RFC 9421 credential proof-of-possession signature.
	ErrInvalidSignature = errors.New("space: invalid HTTP signature")
	// ErrInvalidToken indicates a malformed or cryptographically invalid Space JWT.
	ErrInvalidToken = errors.New("space: invalid token")
	// ErrTokenExpired indicates a Space JWT has passed its exp claim.
	ErrTokenExpired = errors.New("space: token expired")
	// ErrTokenReplay indicates a single-use Space JWT jti was already consumed.
	ErrTokenReplay = errors.New("space: token replay detected")
	// ErrContentIntegrity indicates a body, record, blob, or LtHash does not match its authenticated digest or CID.
	ErrContentIntegrity = errors.New("space: content integrity mismatch")
	// ErrInvalidArchive indicates a malformed atproto-space-repo or atproto-space-meta STAR archive.
	ErrInvalidArchive = errors.New("space: invalid archive")
)

// Commit describes the authenticated state of a single writer's space repository.
type Commit struct {
	Ver   int64          `json:"ver"`
	Repo  atmos.DID      `json:"repo"`
	Space atmos.SpaceRef `json:"space"`
	Rev   atmos.TID      `json:"rev"`
	Data  [32]byte       `json:"data"`
}

// RepoOp describes a single record mutation in a space repository oplog.
type RepoOp struct {
	Collection atmos.NSID
	RKey       atmos.RecordKey
	Prev       string // previous record CID, empty for creates
	CID        string // new record CID, empty for deletes
}
