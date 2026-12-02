package space

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/identity"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
)

// Client is a high-level ATProto Spaces client for an authenticated user.
// Own-repo reads and all writes go directly to the user's PDS over their
// authenticated XRPC client; remote member reads automatically exchange a
// delegation token for a Space Credential and verify response MACs via Reader.
type Client struct {
	userClient *xrpc.Client
	userDID    atmos.DID
	reader     *Reader
}

// NewClient creates a high-level Space Client for userDID backed by userClient
// (for own-repo reads/writes and getDelegationToken) and dir (for remote PDSes).
func NewClient(userClient *xrpc.Client, userDID atmos.DID, dir *identity.Directory, opts ...ReaderOption) (*Client, error) {
	if userClient == nil {
		return nil, errors.New("space: user XRPC client is required")
	}
	if _, err := atmos.ParseDID(string(userDID)); err != nil {
		return nil, fmt.Errorf("space: invalid user DID: %w", err)
	}

	delegation := func(ctx context.Context, space atmos.SpaceRef) (string, error) {
		out, err := comatproto.SpaceGetDelegationToken(ctx, userClient, string(space))
		if err != nil {
			return "", err
		}
		return out.Token, nil
	}
	allOpts := append([]ReaderOption{WithDelegationSource(delegation)}, opts...)
	reader, err := NewReader(dir, allOpts...)
	if err != nil {
		return nil, err
	}
	return &Client{
		userClient: userClient,
		userDID:    userDID,
		reader:     reader,
	}, nil
}

// Reader returns the underlying Space Reader used for cross-member reads.
func (c *Client) Reader() *Reader {
	return c.reader
}

// CreateRecord creates a new record in the authenticated user's space repo.
func (c *Client) CreateRecord(ctx context.Context, space atmos.SpaceRef, collection atmos.NSID, rkey atmos.RecordKey, record any) (*comatproto.SpaceCreateRecord_Output, error) {
	raw, err := json.Marshal(record)
	if err != nil {
		return nil, fmt.Errorf("space: marshal record: %w", err)
	}
	in := &comatproto.SpaceCreateRecord_Input{
		Space:      string(space),
		Repo:       string(c.userDID),
		Collection: string(collection),
		Record:     raw,
	}
	if rkey != "" {
		in.Rkey = gt.Some(string(rkey))
	}
	return comatproto.SpaceCreateRecord(ctx, c.userClient, in)
}

// PutRecord creates or replaces a record at rkey in the authenticated user's space repo.
func (c *Client) PutRecord(ctx context.Context, space atmos.SpaceRef, collection atmos.NSID, rkey atmos.RecordKey, record any) (*comatproto.SpacePutRecord_Output, error) {
	raw, err := json.Marshal(record)
	if err != nil {
		return nil, fmt.Errorf("space: marshal record: %w", err)
	}
	return comatproto.SpacePutRecord(ctx, c.userClient, &comatproto.SpacePutRecord_Input{
		Space:      string(space),
		Repo:       string(c.userDID),
		Collection: string(collection),
		Rkey:       string(rkey),
		Record:     raw,
	})
}

// DeleteRecord deletes a record from the authenticated user's space repo.
func (c *Client) DeleteRecord(ctx context.Context, space atmos.SpaceRef, collection atmos.NSID, rkey atmos.RecordKey) error {
	_, err := comatproto.SpaceDeleteRecord(ctx, c.userClient, &comatproto.SpaceDeleteRecord_Input{
		Space:      string(space),
		Repo:       string(c.userDID),
		Collection: string(collection),
		Rkey:       string(rkey),
	})
	return err
}

// ApplyWrites applies a batch of writes to the authenticated user's space repo.
func (c *Client) ApplyWrites(ctx context.Context, space atmos.SpaceRef, writes []comatproto.SpaceApplyWrites_Input_Writes) (*comatproto.SpaceApplyWrites_Output, error) {
	return comatproto.SpaceApplyWrites(ctx, c.userClient, &comatproto.SpaceApplyWrites_Input{
		Space:  string(space),
		Repo:   string(c.userDID),
		Writes: writes,
	})
}

// ClearRecords deletes all non-protected records from the authenticated user's space repo.
func (c *Client) ClearRecords(ctx context.Context, space atmos.SpaceRef) error {
	_, err := comatproto.SpaceClearRecords(ctx, c.userClient, &comatproto.SpaceClearRecords_Input{
		Space: string(space),
		Repo:  string(c.userDID),
	})
	return err
}

// GetRecord reads a record from repo in space. Own-repo reads go directly to
// the user's PDS; remote member reads go through Reader with Space Credentials
// and deniable MAC verification.
func (c *Client) GetRecord(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, collection atmos.NSID, rkey atmos.RecordKey) (*VerifiedRecord, error) {
	if repo == c.userDID {
		expectedURI, err := space.RecordURI(repo, collection, rkey)
		if err != nil {
			return nil, err
		}
		out, err := comatproto.SpaceGetRecord(ctx, c.userClient, string(collection), string(repo), string(rkey), string(space))
		if err != nil {
			return nil, err
		}
		if out.URI != string(expectedURI) {
			return nil, fmt.Errorf("%w: response URI %q does not match requested %q", ErrContentIntegrity, out.URI, expectedURI)
		}
		cid, err := cbor.ParseCIDString(out.CID)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid CID %q: %w", ErrContentIntegrity, out.CID, err)
		}
		rawCBOR, err := jsonToCanonicalCBOR(out.Value)
		if err != nil {
			return nil, fmt.Errorf("%w: convert record JSON to CBOR: %w", ErrContentIntegrity, err)
		}
		if err := cbor.ValidateATProtoRecord(rawCBOR); err != nil {
			return nil, fmt.Errorf("%w: invalid record CBOR: %w", ErrContentIntegrity, err)
		}
		computed := cbor.ComputeCID(cbor.CodecDagCBOR, rawCBOR)
		if !computed.Equal(cid) {
			return nil, fmt.Errorf("%w: record CID %s does not match response CID %s", ErrContentIntegrity, computed, cid)
		}
		return &VerifiedRecord{
			URI:     expectedURI,
			CID:     cid,
			RawJSON: out.Value,
			RawCBOR: rawCBOR,
		}, nil
	}
	return c.reader.GetRecord(ctx, space, repo, collection, rkey)
}

// GetRecordInto calls GetRecord and JSON-unmarshals the record into dst.
func (c *Client) GetRecordInto(ctx context.Context, space atmos.SpaceRef, repo atmos.DID, collection atmos.NSID, rkey atmos.RecordKey, dst any) (*VerifiedRecord, error) {
	rec, err := c.GetRecord(ctx, space, repo, collection, rkey)
	if err != nil {
		return nil, err
	}
	if dst != nil {
		if err := json.Unmarshal(rec.RawJSON, dst); err != nil {
			return nil, fmt.Errorf("space: decode record into %T: %w", dst, err)
		}
	}
	return rec, nil
}
