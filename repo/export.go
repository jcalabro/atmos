package repo

import (
	"fmt"
	"io"

	"github.com/jcalabro/atmos/car"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/crypto"
	"github.com/jcalabro/atmos/mst"
)

// ExportCAR exports the repository as a CAR v1 file.
// Creates a new signed commit using the given private key.
func (r *Repo) ExportCAR(w io.Writer, key crypto.PrivateKey) error {
	commit, commitCID, commitData, err := r.commitAndEncode(key)
	if err != nil {
		return err
	}

	// Collect all blocks: commit + MST nodes + record data.
	blocks := make([]car.Block, 0, 64)
	blocks = append(blocks, car.Block{CID: commitCID, Data: commitData})

	// Walk the MST and collect all blocks using value-type CID map keys (zero key allocs).
	seen := make(map[cbor.CID]struct{}, 64)
	if err := collectBlocks(r.Store, commit.Data, &blocks, seen, 0); err != nil {
		return fmt.Errorf("repo: collecting MST blocks: %w", err)
	}

	var roots [1]cbor.CID
	roots[0] = commitCID
	return car.WriteAll(w, roots[:], blocks)
}

// collectBlocks recursively collects MST node blocks and their referenced record blocks.
// Uses seen to deduplicate blocks. depth bounds recursion against a pathological tree.
func collectBlocks(store mst.BlockStore, cid cbor.CID, blocks *[]car.Block, seen map[cbor.CID]struct{}, depth int) error {
	if depth > mst.MaxDepth {
		return mst.ErrMaxDepthExceeded
	}
	if _, ok := seen[cid]; ok {
		return nil
	}
	seen[cid] = struct{}{}

	data, err := store.GetBlock(cid)
	if err != nil {
		return err
	}
	*blocks = append(*blocks, car.Block{CID: cid, Data: data})

	// Try to decode as MST node to find child CIDs using a stack EntryData buffer.
	// Decode failure means this is not an MST node (e.g. a record block); skip children.
	var stackEntries [24]mst.EntryData
	nd, err := mst.DecodeNodeDataInto(data, stackEntries[:0])
	if err != nil {
		return nil //nolint:nilerr // expected: non-MST blocks fail to decode
	}

	// Collect left child.
	if nd.Left.HasVal() {
		if err := collectBlocks(store, nd.Left.Val(), blocks, seen, depth+1); err != nil {
			return err
		}
	}

	// Collect entries.
	for i := range nd.Entries {
		valCID := nd.Entries[i].Value
		if _, ok := seen[valCID]; !ok {
			seen[valCID] = struct{}{}
			valData, err := store.GetBlock(valCID)
			if err != nil {
				return fmt.Errorf("repo: record block %s referenced by MST is missing: %w", valCID.String(), err)
			}
			*blocks = append(*blocks, car.Block{CID: valCID, Data: valData})
		}
		if nd.Entries[i].Right.HasVal() {
			if err := collectBlocks(store, nd.Entries[i].Right.Val(), blocks, seen, depth+1); err != nil {
				return err
			}
		}
	}

	return nil
}
