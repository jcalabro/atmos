package space

import (
	"context"
	"io"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/star"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
)

// MemberSpaceOptions configures a com.atproto.memberspace.policy space.
type MemberSpaceOptions struct {
	PublicRead     bool
	PublicWrite    bool
	AllowedApps    []string
	PublishPolicy  bool
	PublishMembers bool
}

// MemberAccess specifies read/write permissions for one member DID.
type MemberAccess struct {
	DID   atmos.DID
	Read  bool
	Write bool
}

// Manager provides typed control-plane operations for creating, updating,
// managing members, and migrating ATProto Spaces on the user's PDS.
type Manager struct {
	client  *xrpc.Client
	userDID atmos.DID
}

// NewManager creates a Manager backed by an authenticated user XRPC client.
func NewManager(client *xrpc.Client, userDID atmos.DID) *Manager {
	return &Manager{client: client, userDID: userDID}
}

// CreatePersonalSpace creates a space with com.atproto.personalspace.policy.
func (m *Manager) CreatePersonalSpace(ctx context.Context, spaceType atmos.NSID, skey atmos.RecordKey) (atmos.SpaceRef, error) {
	in := &comatproto.SpaceCreateSpace_Input{
		SpaceType: string(spaceType),
		Policy: comatproto.SpaceCreateSpace_Input_Policy{
			PersonalspacePolicy: gt.SomeRef(comatproto.PersonalspacePolicy{
				LexiconTypeID: "com.atproto.personalspace.policy",
			}),
		},
	}
	if skey != "" {
		in.Skey = gt.Some(string(skey))
	}
	out, err := comatproto.SpaceCreateSpace(ctx, m.client, in)
	if err != nil {
		return "", err
	}
	return atmos.ParseSpaceRef(out.Space)
}

// CreateMemberSpace creates a space with com.atproto.memberspace.policy.
func (m *Manager) CreateMemberSpace(ctx context.Context, spaceType atmos.NSID, skey atmos.RecordKey, opts MemberSpaceOptions) (atmos.SpaceRef, error) {
	pol := comatproto.MemberspacePolicy{
		LexiconTypeID:  "com.atproto.memberspace.policy",
		PublicRead:     gt.Some(opts.PublicRead),
		PublicWrite:    gt.Some(opts.PublicWrite),
		AllowedApps:    opts.AllowedApps,
		PublishPolicy:  gt.Some(opts.PublishPolicy),
		PublishMembers: gt.Some(opts.PublishMembers),
	}
	in := &comatproto.SpaceCreateSpace_Input{
		SpaceType: string(spaceType),
		Policy: comatproto.SpaceCreateSpace_Input_Policy{
			MemberspacePolicy: gt.SomeRef(pol),
		},
	}
	if skey != "" {
		in.Skey = gt.Some(string(skey))
	}
	out, err := comatproto.SpaceCreateSpace(ctx, m.client, in)
	if err != nil {
		return "", err
	}
	return atmos.ParseSpaceRef(out.Space)
}

// CreateManagedSpace creates a space with com.atproto.managedspace.policy.
func (m *Manager) CreateManagedSpace(ctx context.Context, spaceType atmos.NSID, skey atmos.RecordKey, managingApp string, publishPolicy bool) (atmos.SpaceRef, error) {
	pol := comatproto.ManagedspacePolicy{
		LexiconTypeID: "com.atproto.managedspace.policy",
		ManagingApp:   managingApp,
		PublishPolicy: gt.Some(publishPolicy),
	}
	in := &comatproto.SpaceCreateSpace_Input{
		SpaceType: string(spaceType),
		Policy: comatproto.SpaceCreateSpace_Input_Policy{
			ManagedspacePolicy: gt.SomeRef(pol),
		},
	}
	if skey != "" {
		in.Skey = gt.Some(string(skey))
	}
	out, err := comatproto.SpaceCreateSpace(ctx, m.client, in)
	if err != nil {
		return "", err
	}
	return atmos.ParseSpaceRef(out.Space)
}

// GetSpace returns the policy configuration of a space owned by the user.
func (m *Manager) GetSpace(ctx context.Context, space atmos.SpaceRef) (*comatproto.SpaceGetSpace_Output, error) {
	return comatproto.SpaceGetSpace(ctx, m.client, string(space))
}

// UpdateSpace replaces the policy configuration of a space owned by the user.
func (m *Manager) UpdateSpace(ctx context.Context, space atmos.SpaceRef, policy comatproto.SpaceUpdateSpace_Input_Policy) error {
	return comatproto.SpaceUpdateSpace(ctx, m.client, &comatproto.SpaceUpdateSpace_Input{
		Space:  string(space),
		Policy: policy,
	})
}

// DeleteSpace permanently deletes and tombstones a space owned by the user.
func (m *Manager) DeleteSpace(ctx context.Context, space atmos.SpaceRef) error {
	return comatproto.SpaceDeleteSpace(ctx, m.client, &comatproto.SpaceDeleteSpace_Input{
		Space: string(space),
	})
}

// ListSpaces lists spaces the authenticated user owns or has written to.
func (m *Manager) ListSpaces(ctx context.Context, spaceDID atmos.DID, spaceType atmos.NSID, limit int64, cursor string) (*comatproto.SpaceListSpaces_Output, error) {
	return comatproto.SpaceListSpaces(ctx, m.client, cursor, limit, string(spaceDID), string(spaceType))
}

// PutMembers adds or updates members in a memberspace.
func (m *Manager) PutMembers(ctx context.Context, space atmos.SpaceRef, members []MemberAccess) error {
	entries := make([]comatproto.MemberspaceDefs_Member, len(members))
	for i, mb := range members {
		entries[i] = comatproto.MemberspaceDefs_Member{
			DID:   string(mb.DID),
			Read:  mb.Read,
			Write: mb.Write,
		}
	}
	return comatproto.MemberspacePutMembers(ctx, m.client, &comatproto.MemberspacePutMembers_Input{
		Space:   string(space),
		Members: entries,
	})
}

// RemoveMembers removes member DIDs from a memberspace.
func (m *Manager) RemoveMembers(ctx context.Context, space atmos.SpaceRef, dids []atmos.DID) error {
	raw := make([]string, len(dids))
	for i, d := range dids {
		raw[i] = string(d)
	}
	return comatproto.MemberspaceRemoveMembers(ctx, m.client, &comatproto.MemberspaceRemoveMembers_Input{
		Space: string(space),
		Dids:  raw,
	})
}

// ListMembers lists members of a memberspace.
func (m *Manager) ListMembers(ctx context.Context, space atmos.SpaceRef, limit int64, cursor string) (*comatproto.MemberspaceListMembers_Output, error) {
	return comatproto.MemberspaceListMembers(ctx, m.client, cursor, limit, string(space))
}

// RemoveWriter removes a writer DID from the space's writer set.
func (m *Manager) RemoveWriter(ctx context.Context, space atmos.SpaceRef, repo atmos.DID) error {
	return comatproto.SpaceRemoveWriter(ctx, m.client, &comatproto.SpaceRemoveWriter_Input{
		Space: string(space),
		Repo:  string(repo),
	})
}

// ExportSpaceMeta downloads an atproto-space-meta STAR archive for space.
func (m *Manager) ExportSpaceMeta(ctx context.Context, space atmos.SpaceRef) ([]byte, error) {
	return comatproto.SpaceExportSpaceMeta(ctx, m.client, string(space))
}

// ImportSpaceMeta uploads an atproto-space-meta STAR archive to the user's PDS.
func (m *Manager) ImportSpaceMeta(ctx context.Context, starReader io.Reader) error {
	return comatproto.SpaceImportSpaceMeta(ctx, m.client, star.MediaType, starReader)
}

// ImportRepo uploads an atproto-space-repo STAR archive to the user's PDS.
func (m *Manager) ImportRepo(ctx context.Context, starReader io.Reader) error {
	return comatproto.SpaceImportRepo(ctx, m.client, star.MediaType, starReader)
}

// ReserveKEMKey calls unauthenticated com.atproto.server.reserveKemKey on a
// target PDS to reserve a P-256 #atproto_kem key prior to account creation/migration.
func ReserveKEMKey(ctx context.Context, pdsClient *xrpc.Client, did atmos.DID) (string, error) {
	in := &comatproto.ServerReserveKemKey_Input{}
	if did != "" {
		in.DID = gt.Some(string(did))
	}
	out, err := comatproto.ServerReserveKemKey(ctx, pdsClient, in)
	if err != nil {
		return "", err
	}
	return out.KemKey, nil
}
