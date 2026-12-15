// Package mst implements the Merkle Search Tree used by AT Protocol repositories.
package mst

import (
	"encoding/binary"
	"errors"
	"fmt"
	"iter"
	"math/bits"
	"unsafe"

	"github.com/jcalabro/atmos/cbor"
)

// ErrBlockNotFound is returned (wrapped) by a BlockStore.GetBlock when the
// requested CID is absent. MemBlockStore wraps it; other BlockStore
// implementations should do the same so callers can classify a missing block
// with errors.Is rather than string-matching. A missing block reached while
// walking an MST loaded from a downloaded CAR almost always means the CAR was
// truncated on a block boundary (a complete-looking but partial stream), which
// callers treat as a transient download corruption.
var ErrBlockNotFound = errors.New("block not found")

// ErrInvalidTree is returned (wrapped) when blocks loaded from a store do
// not form a valid MST: a malformed node, keys out of order or at the wrong
// height, or a node the canonical tree shape does not allow. Blocks usually
// come from an untrusted CAR or sync peer, so loading checks all of these
// rather than trusting the structure it is handed.
var ErrInvalidTree = errors.New("mst: invalid tree")

// ErrInvalidKey is returned (wrapped) by Insert for a key that is not a
// valid MST key (see IsValidMstKey).
var ErrInvalidKey = errors.New("mst: invalid key")

// BlockStore is a content-addressed block storage interface.
type BlockStore interface {
	// GetBlock retrieves a block by its CID. Returns an error wrapping
	// ErrBlockNotFound if the CID is absent.
	GetBlock(cid cbor.CID) ([]byte, error)
	// PutBlock stores a block at the given CID.
	PutBlock(cid cbor.CID, data []byte) error
}

// MemBlockStore is a simple in-memory BlockStore implementation.
// Uses CID structs directly as map keys (comparable value type) to avoid
// allocating byte slices for key encoding.
//
// MemBlockStore is NOT internally safe for concurrent use. Callers must provide
// their own synchronization if the store will be accessed from multiple goroutines.
type MemBlockStore struct {
	blocks map[cbor.CID][]byte
}

// NewMemBlockStore creates a new empty MemBlockStore.
func NewMemBlockStore() *MemBlockStore {
	return &MemBlockStore{blocks: make(map[cbor.CID][]byte)}
}

// NewMemBlockStoreWithCap creates a new empty MemBlockStore pre-sized for
// expectedBlocks entries to avoid map rehashing during bulk CAR loads.
func NewMemBlockStoreWithCap(expectedBlocks int) *MemBlockStore {
	if expectedBlocks <= 0 {
		return NewMemBlockStore()
	}
	return &MemBlockStore{blocks: make(map[cbor.CID][]byte, expectedBlocks)}
}

// GetBlock retrieves a block by its CID.
func (s *MemBlockStore) GetBlock(cid cbor.CID) ([]byte, error) {
	data, ok := s.blocks[cid]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrBlockNotFound, cid.String())
	}
	return data, nil
}

// PutBlock stores a block at the given CID.
func (s *MemBlockStore) PutBlock(cid cbor.CID, data []byte) error {
	s.blocks[cid] = data
	return nil
}

// All returns an iterator over every (cid, data) pair currently in
// the store. Order is unspecified.
//
// Like all MemBlockStore methods, not safe for concurrent use;
// concurrent mutation during iteration will panic per Go's map-
// iteration semantics.
func (s *MemBlockStore) All() iter.Seq2[cbor.CID, []byte] {
	return func(yield func(cbor.CID, []byte) bool) {
		for cid, data := range s.blocks {
			if !yield(cid, data) {
				return
			}
		}
	}
}

// entry is an in-memory MST entry: a key/value pair with optional right subtree.
//
// Field order places the hot traversal fields (key, right) in the first 24
// bytes so they share a cache line regardless of slice alignment. The cold
// val (only read on an exact key match) trails behind.
type entry struct {
	key   string   // 16B — hot: comparison in every scan iteration
	right *node    // 8B  — hot: subtree descent
	val   cbor.CID // 33B — cold: only on match
}

// node is an in-memory MST node.
//
// Field order is chosen for cache-line locality: the hot traversal fields
// (left, entries, height, dirty, cidFresh, loaded) sit in the first 37 bytes
// so that ensureLoaded's guard check and getNode's descent stay within a
// single 64-byte cache line. The cold CID (only touched during serialization
// / loading) trails at the end and spills to a second line.
//
// A clean node (!dirty) is stored as-is under cid. A dirty node has changed
// since it was loaded or last written, so WriteBlocks must write it; its cid
// describes its contents only while cidFresh is set, which RootCID does
// without writing anything.
type node struct {
	left     *node    // 8B  — hot: every traversal
	entries  []entry  // 24B — hot: every traversal
	height   uint8    // 1B  — hot: insert level checks
	dirty    bool     // 1B  — hot: ensureLoaded guard
	cidFresh bool     // 1B  — cold: cid is current for a dirty node
	loaded   bool     // 1B  — hot: ensureLoaded guard; an empty node looks like a stub without it
	isRoot   bool     // 1B  — cold: loaded as a stored tree's root, so its keys set its height
	cid      cbor.CID // 33B — cold: serialization / loading only
}

// leafNodeAlloc fuses a newly inserted leaf node and its initial 4-entry
// backing array into a single heap allocation instead of two.
type leafNodeAlloc struct {
	n       node
	entries [4]entry
}

func newLeafNode(key string, val cbor.CID, height uint8) *node {
	la := &leafNodeAlloc{}
	la.entries[0] = entry{key: key, val: val}
	la.n.entries = la.entries[:1]
	la.n.height = height
	la.n.dirty = true
	return &la.n
}

// markDirty records that n changed: it must be written, and its cached CID
// no longer describes it.
func (n *node) markDirty() {
	n.dirty = true
	n.cidFresh = false
}

// Tree is an in-memory Merkle Search Tree.
//
// Tree is NOT internally safe for concurrent use. All operations (including reads like
// Get and Walk) may mutate internal state via lazy loading.
type Tree struct {
	root         *node
	store        BlockStore
	nodeSlab     []node
	entrySlab    []entry
	keySlab      []byte
	nextNodeCap  int
	nextEntryCap int
	nextKeyCap   int
}

func (t *Tree) allocNodes(n int) []node {
	if n > 64 {
		return make([]node, n)
	}
	if len(t.nodeSlab) < n {
		c := t.nextNodeCap
		if c < 8 {
			c = 8
		}
		if c < n {
			c = n
		}
		t.nodeSlab = make([]node, c)
		t.nextNodeCap = min(c*2, 256)
	}
	out := t.nodeSlab[:n:n]
	t.nodeSlab = t.nodeSlab[n:]
	return out
}

func (t *Tree) allocEntries(n int) []entry {
	if n > 64 {
		return make([]entry, n)
	}
	if len(t.entrySlab) < n {
		c := t.nextEntryCap
		if c < 16 {
			c = 16
		}
		if c < n {
			c = n
		}
		t.entrySlab = make([]entry, c)
		t.nextEntryCap = min(c*2, 512)
	}
	out := t.entrySlab[:n:n]
	t.entrySlab = t.entrySlab[n:]
	return out
}

func (t *Tree) allocKeyBytes(n int) []byte {
	if n > 4096 {
		return make([]byte, n)
	}
	if len(t.keySlab) < n {
		c := t.nextKeyCap
		if c < 512 {
			c = 512
		}
		if c < n {
			c = n
		}
		t.keySlab = make([]byte, c)
		t.nextKeyCap = min(c*2, 32768)
	}
	out := t.keySlab[:n:n]
	t.keySlab = t.keySlab[n:]
	return out
}

// NewTree creates a new empty MST backed by the given store.
func NewTree(store BlockStore) *Tree {
	return &Tree{store: store}
}

// LoadTree loads an MST from a root CID using the given store.
func LoadTree(store BlockStore, root cbor.CID) *Tree {
	return &Tree{
		store: store,
		root:  &node{cid: root, isRoot: true},
	}
}

// LoadAll eagerly loads every node in the tree from the block store,
// decoding all CBOR upfront. After LoadAll, operations like Walk and
// Get become pure in-memory pointer traversals with no further I/O
// or decoding. Like Walk, it checks key order across the whole tree.
func (t *Tree) LoadAll() error {
	return t.Walk(nil)
}

// Get looks up a key and returns its value CID, or nil if not found.
func (t *Tree) Get(key string) (*cbor.CID, error) {
	if t.root == nil {
		return nil, nil
	}
	return t.getNode(t.root, key)
}

func (t *Tree) getNode(n *node, key string) (*cbor.CID, error) {
	if err := t.ensureLoaded(n); err != nil {
		return nil, err
	}

	for i := range n.entries {
		if key < n.entries[i].key {
			// Check left subtree (or right subtree of previous entry).
			child := n.left
			if i > 0 {
				child = n.entries[i-1].right
			}
			if child != nil {
				return t.getNode(child, key)
			}
			return nil, nil
		}
		if key == n.entries[i].key {
			return &n.entries[i].val, nil
		}
	}

	// Check rightmost subtree.
	if len(n.entries) > 0 {
		child := n.entries[len(n.entries)-1].right
		if child != nil {
			return t.getNode(child, key)
		}
	} else if n.left != nil {
		return t.getNode(n.left, key)
	}
	return nil, nil
}

// Insert inserts or updates a key/value pair. It returns an error wrapping
// ErrInvalidKey if key is not a valid MST key. If it returns an error, the
// tree is unchanged.
func (t *Tree) Insert(key string, val cbor.CID) error {
	if !IsValidMstKey(key) {
		return fmt.Errorf("%w: %q", ErrInvalidKey, key)
	}
	h := HeightForKey(key)
	newRoot, err := t.insertNode(t.root, key, val, h)
	if err != nil {
		return err
	}
	t.root = newRoot
	return nil
}

func (t *Tree) insertNode(n *node, key string, val cbor.CID, height uint8) (*node, error) {
	if n == nil {
		return newLeafNode(key, val, height), nil
	}

	if err := t.ensureLoaded(n); err != nil {
		return nil, err
	}

	if height > n.height {
		// Step up one level at a time, wrapping the current node as a child.
		// This creates intermediate nodes when the height jump is > 1.
		parent := &node{
			left:   n,
			height: n.height + 1,
			dirty:  true,
		}
		return t.insertNode(parent, key, val, height)
	}

	if height < n.height {
		// Descend into the appropriate subtree.
		return t.insertBelow(n, key, val, height)
	}

	// Same height — insert into this node's entries.
	return t.insertAtLevel(n, key, val, height)
}

// insertBelow inserts a key into a subtree of n (key height < n.height).
func (t *Tree) insertBelow(n *node, key string, val cbor.CID, height uint8) (*node, error) {
	idx := t.findChildIndex(n, key)

	var child *node
	if idx == 0 {
		child = n.left
	} else {
		child = n.entries[idx-1].right
	}

	// If no child exists and we're exactly one level above, create the
	// final leaf node directly instead of creating an empty intermediate.
	if child == nil {
		if n.height-1 == height {
			child = newLeafNode(key, val, height)
			n.markDirty()
			if idx == 0 {
				n.left = child
			} else {
				n.entries[idx-1].right = child
			}
			return n, nil
		}
		child = &node{
			height: n.height - 1,
			dirty:  true,
		}
	}

	newChild, err := t.insertNode(child, key, val, height)
	if err != nil {
		return nil, err
	}

	n.markDirty()
	if idx == 0 {
		n.left = newChild
	} else {
		n.entries[idx-1].right = newChild
	}
	return n, nil
}

// insertAtLevel inserts a key at the same height level as n.
func (t *Tree) insertAtLevel(n *node, key string, val cbor.CID, _ uint8) (*node, error) {
	// Binary search for insertion point.
	entries := n.entries
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if entries[mid].key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	i := lo

	// Check for update of existing key.
	if i < len(entries) && entries[i].key == key {
		n.entries[i].val = val
		n.markDirty()
		return n, nil
	}

	// Split the child between entries[i-1] and entries[i].
	var childToSplit *node
	if i == 0 {
		childToSplit = n.left
	} else {
		childToSplit = entries[i-1].right
	}

	left, right, err := t.splitNode(childToSplit, key)
	if err != nil {
		return nil, err
	}

	newEntry := entry{key: key, val: val, right: right}

	// Insert newEntry at position i.
	n.entries = append(n.entries, entry{})
	copy(n.entries[i+1:], n.entries[i:])
	n.entries[i] = newEntry

	// Update the left pointer or previous entry's right.
	if i == 0 {
		n.left = left
	} else {
		n.entries[i-1].right = left
	}

	n.markDirty()
	return n, nil
}

// splitNode splits a node at key, returning (left, right) subtrees.
// Left contains everything < key, right contains everything > key.
// Child subtrees at the split boundary are recursively split.
func (t *Tree) splitNode(n *node, key string) (*node, *node, error) {
	if n == nil {
		return nil, nil, nil
	}

	if err := t.ensureLoaded(n); err != nil {
		return nil, nil, err
	}

	// Binary search for split point: first entry with key >= key.
	entries := n.entries
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if entries[mid].key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	splitIdx := -1
	if lo < len(entries) {
		splitIdx = lo
	}

	if splitIdx == -1 {
		// All entries < key. The rightmost child may still need splitting.
		var lastChild *node
		if len(n.entries) > 0 {
			lastChild = n.entries[len(n.entries)-1].right
		} else {
			lastChild = n.left
		}
		childLeft, childRight, err := t.splitNode(lastChild, key)
		if err != nil {
			return nil, nil, err
		}
		if len(n.entries) > 0 {
			n.entries[len(n.entries)-1].right = childLeft
		} else {
			n.left = childLeft
		}
		n.markDirty()
		// Wrap childRight at this node's height.
		var rightNode *node
		if childRight != nil {
			rightNode = &node{left: childRight, height: n.height, dirty: true}
		}
		return trimNode(n), trimNode(rightNode), nil
	}

	if splitIdx == 0 {
		// All entries >= key. The left child may still need splitting.
		childLeft, childRight, err := t.splitNode(n.left, key)
		if err != nil {
			return nil, nil, err
		}
		n.left = childRight
		n.markDirty()
		// Wrap childLeft at this node's height.
		var leftNode *node
		if childLeft != nil {
			leftNode = &node{left: childLeft, height: n.height, dirty: true}
		}
		return trimNode(leftNode), trimNode(n), nil
	}

	// Split in the middle.
	leftEntries := make([]entry, splitIdx)
	copy(leftEntries, n.entries[:splitIdx])

	rightEntries := make([]entry, len(n.entries)-splitIdx)
	copy(rightEntries, n.entries[splitIdx:])

	leftNode := &node{
		left:    n.left,
		entries: leftEntries,
		height:  n.height,
		dirty:   true,
	}

	// The child between the two halves needs to be recursively split.
	midChild := leftNode.entries[len(leftEntries)-1].right
	midLeft, midRight, err := t.splitNode(midChild, key)
	if err != nil {
		return nil, nil, err
	}
	leftNode.entries[len(leftEntries)-1].right = midLeft

	rightNode := &node{
		left:    midRight,
		entries: rightEntries,
		height:  n.height,
		dirty:   true,
	}

	return trimNode(leftNode), trimNode(rightNode), nil
}

// trimNode removes completely empty nodes (no entries and no children).
func trimNode(n *node) *node {
	if n == nil {
		return nil
	}
	if len(n.entries) == 0 && n.left == nil {
		return nil
	}
	return n
}

// findChildIndex returns the entry index where key would be found.
// Returns 0 if key < all entries (meaning use n.left).
// Returns i if key should be in the subtree after entries[i-1].
func (t *Tree) findChildIndex(n *node, key string) int {
	entries := n.entries
	lo, hi := 0, len(entries)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if entries[mid].key < key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// Remove deletes a key from the tree. If it returns an error, the tree
// is unchanged.
func (t *Tree) Remove(key string) error {
	if t.root == nil {
		return nil
	}
	// Load what the trim below needs before removeNode mutates anything.
	// A root that keeps an entry stays the root, so skip the call for it.
	if r := t.root; len(r.entries) == 0 || (len(r.entries) == 1 && r.entries[0].key == key) {
		if err := t.loadRootAfterRemove(key); err != nil {
			return err
		}
	}
	newRoot, changed, err := t.removeNode(t.root, key)
	if err != nil || !changed {
		return err
	}
	// Trim the top: collapse empty-passthrough root nodes that only
	// have a left child. ensureLoaded each candidate before testing —
	// an unloaded stub looks like an empty node (entries==nil and
	// left==nil) at the Go level, but on disk it may carry a real
	// child subtree. Without loading it first, the loop would walk
	// off the end of the chain and produce an empty tree, dropping
	// every record below the removed key.
	for newRoot != nil {
		if err := t.ensureLoaded(newRoot); err != nil {
			return err
		}
		if len(newRoot.entries) > 0 {
			break
		}
		newRoot = newRoot.left
	}
	t.root = newRoot
	return nil
}

// loadRootAfterRemove loads the nodes Remove's trim will visit, so a
// missing block errors before the tree is mutated. It stops at the first
// level where either side of the removed entry holds an entry: the merge
// roots there, and loading deeper could fail a removal that would succeed.
func (t *Tree) loadRootAfterRemove(key string) error {
	// Walk down any entry-less nodes above the topmost entry, as the trim does.
	n := t.root
	for {
		if err := t.ensureLoaded(n); err != nil {
			return err
		}
		if len(n.entries) > 0 {
			break
		}
		if n.left == nil {
			return nil
		}
		n = n.left
	}
	// Any other entry stays put and the trim stops at n.
	if len(n.entries) > 1 || n.entries[0].key != key {
		return nil
	}

	// mergeNodes folds the two sides together level by level through each
	// side's left child, until a level where either side holds an entry.
	left, right := n.left, n.entries[0].right
	for left != nil || right != nil {
		entries := 0
		for _, side := range [2]*node{left, right} {
			if side == nil {
				continue
			}
			if err := t.ensureLoaded(side); err != nil {
				return err
			}
			entries += len(side.entries)
		}
		if entries > 0 {
			return nil
		}
		if left != nil {
			left = left.left
		}
		if right != nil {
			right = right.left
		}
	}
	return nil
}

// removeNode removes key from the subtree rooted at n. It returns the
// subtree's new root, nil once the subtree holds nothing, and whether
// anything changed.
func (t *Tree) removeNode(n *node, key string) (*node, bool, error) {
	if n == nil {
		return nil, false, nil
	}
	if err := t.ensureLoaded(n); err != nil {
		return nil, false, err
	}

	i := t.findChildIndex(n, key)
	if i < len(n.entries) && n.entries[i].key == key {
		// Found it. Merge left and right children around this entry.
		leftChild := n.left
		if i > 0 {
			leftChild = n.entries[i-1].right
		}
		merged, err := t.mergeNodes(leftChild, n.entries[i].right)
		if err != nil {
			return nil, false, err
		}

		// Remove entry i in-place (shift left, truncate).
		copy(n.entries[i:], n.entries[i+1:])
		n.entries[len(n.entries)-1] = entry{} // clear for GC
		n.entries = n.entries[:len(n.entries)-1]

		if i == 0 {
			n.left = merged
		} else {
			n.entries[i-1].right = merged
		}
		n.markDirty()
	} else {
		// Descend into the child that would hold key.
		child := n.left
		if i > 0 {
			child = n.entries[i-1].right
		}
		newChild, changed, err := t.removeNode(child, key)
		if err != nil || !changed {
			return n, false, err
		}
		if i == 0 {
			n.left = newChild
		} else {
			n.entries[i-1].right = newChild
		}
		n.markDirty()
	}

	// A node left with no entries and no child holds nothing, so the parent
	// drops it. One with no entries but a left child stays: the canonical
	// shape needs that empty node to fill the height gap between its parent
	// and the child. Returning n.left directly would skip a level.
	if len(n.entries) == 0 && n.left == nil {
		return nil, true, nil
	}
	return n, true, nil
}

// mergeNodes merges two sibling subtrees back together.
func (t *Tree) mergeNodes(left, right *node) (*node, error) {
	if left == nil {
		return right, nil
	}
	if right == nil {
		return left, nil
	}

	if err := t.ensureLoaded(left); err != nil {
		return nil, err
	}
	if err := t.ensureLoaded(right); err != nil {
		return nil, err
	}

	// Merge the rightmost child of left with the left child of right recursively.
	var leftRightChild *node
	if len(left.entries) > 0 {
		leftRightChild = left.entries[len(left.entries)-1].right
	} else {
		leftRightChild = left.left
	}

	merged, err := t.mergeNodes(leftRightChild, right.left)
	if err != nil {
		return nil, err
	}

	if len(left.entries) > 0 {
		left.entries[len(left.entries)-1].right = merged
	} else {
		left.left = merged
	}

	// Append right's entries to left.
	left.entries = append(left.entries, right.entries...)
	left.markDirty()

	return left, nil
}

// Walk traverses all key/value pairs in sorted order. It returns an error
// wrapping ErrInvalidTree if the keys are not in strictly ascending order
// across the whole tree, which also stops a walk that reaches the same
// subtree twice through a hostile block graph.
func (t *Tree) Walk(fn func(key string, val cbor.CID) error) error {
	if t.root == nil {
		return nil
	}
	var prev string // valid keys are non-empty, so every key sorts after ""
	return t.walkNode(t.root, fn, 0, &prev)
}

// walkNode visits n's subtree in order, calling fn if it is non-nil. prev
// holds the last key visited.
func (t *Tree) walkNode(n *node, fn func(key string, val cbor.CID) error, depth int, prev *string) error {
	if n == nil {
		return nil
	}
	if depth > MaxDepth {
		return ErrMaxDepthExceeded
	}
	if err := t.ensureLoaded(n); err != nil {
		return err
	}

	// Visit left subtree first.
	if err := t.walkNode(n.left, fn, depth+1, prev); err != nil {
		return err
	}

	for _, e := range n.entries {
		// Keys within a node are checked on load; this catches a subtree
		// holding keys outside the range its position allows.
		if e.key <= *prev {
			return fmt.Errorf("%w: key %q is not greater than previous key %q", ErrInvalidTree, e.key, *prev)
		}
		*prev = e.key
		if fn != nil {
			if err := fn(e.key, e.val); err != nil {
				return err
			}
		}
		if err := t.walkNode(e.right, fn, depth+1, prev); err != nil {
			return err
		}
	}
	return nil
}

// Precomputed canonical empty MST node encoding and its CID.
var (
	emptyNodeBytes = []byte{0xa2, 0x61, 0x65, 0x80, 0x61, 0x6c, 0xf6}
	emptyNodeCID   = cbor.ComputeCID(cbor.CodecDagCBOR, emptyNodeBytes)
)

// RootCID computes and returns the root CID of the tree.
func (t *Tree) RootCID() (cbor.CID, error) {
	if t.root == nil {
		return emptyNodeCID, nil
	}
	return t.computeCID(t.root)
}

func (t *Tree) computeCID(n *node) (cbor.CID, error) {
	if n.cidFresh || (!n.dirty && n.cid.Defined()) {
		return n.cid, nil
	}

	if err := t.ensureLoaded(n); err != nil {
		return cbor.CID{}, err
	}

	if n.left != nil {
		if _, err := t.computeCID(n.left); err != nil {
			return cbor.CID{}, err
		}
	}
	for i := range n.entries {
		if n.entries[i].right != nil {
			if _, err := t.computeCID(n.entries[i].right); err != nil {
				return cbor.CID{}, err
			}
		}
	}

	// Encode directly into a stack scratch buffer (non-recursive encodeLoadedNode
	// lets Go's escape analyzer keep scratch on the stack for zero heap allocs).
	var scratch [1024]byte
	data := encodeLoadedNode(scratch[:0], n)
	// Cache the CID, but leave the node dirty: it is not written yet.
	n.cid = cbor.ComputeCID(cbor.CodecDagCBOR, data)
	n.cidFresh = true
	return n.cid, nil
}

// WriteBlocks serializes every node changed since the tree was loaded or
// last written, writes them to the store, and returns the root CID. Nodes
// left unchanged since loading are not copied.
func (t *Tree) WriteBlocks(store BlockStore) (cbor.CID, error) {
	if t.root == nil {
		data := append([]byte(nil), emptyNodeBytes...)
		if err := store.PutBlock(emptyNodeCID, data); err != nil {
			return cbor.CID{}, err
		}
		return emptyNodeCID, nil
	}
	return t.writeNode(store, t.root)
}

func (t *Tree) writeNode(store BlockStore, n *node) (cbor.CID, error) {
	if !n.dirty && n.cid.Defined() {
		return n.cid, nil
	}

	if err := t.ensureLoaded(n); err != nil {
		return cbor.CID{}, err
	}

	// Recursively write children first.
	if n.left != nil {
		cid, err := t.writeNode(store, n.left)
		if err != nil {
			return cbor.CID{}, err
		}
		n.left.cid = cid
	}
	for i := range n.entries {
		if n.entries[i].right != nil {
			cid, err := t.writeNode(store, n.entries[i].right)
			if err != nil {
				return cbor.CID{}, err
			}
			n.entries[i].right.cid = cid
		}
	}

	data := encodeLoadedNode(make([]byte, 0, estimateLoadedNodeSize(n)), n)
	cid := cbor.ComputeCID(cbor.CodecDagCBOR, data)
	if err := store.PutBlock(cid, data); err != nil {
		return cbor.CID{}, err
	}
	n.cid = cid
	n.dirty = false
	n.cidFresh = true
	return cid, nil
}

// estimateLoadedNodeSize returns a tight upper bound on the encoded DAG-CBOR
// byte size of n so writeNode allocates once without intermediate NodeData.
func estimateLoadedNodeSize(n *node) int {
	sz := 12 // map(2) + "e" + arrayHdr + "l" + null
	if n.left != nil {
		sz += 41
	}
	for i := range n.entries {
		// map(4)+"k"+len+suffix + "p"+uint + "t"+(null|41) + "v"+41
		sz += 60 + len(n.entries[i].key)
		if n.entries[i].right != nil {
			sz += 40
		}
	}
	return sz
}

// encodeLoadedNode encodes n directly to DAG-CBOR bytes assuming n and all
// present child CIDs (n.left.cid, n.entries[i].right.cid) are already populated.
func encodeLoadedNode(buf []byte, n *node) []byte {
	buf = append(buf, 0xa2, 0x61, 0x65) // map(2), "e"
	buf = cbor.AppendArrayHeader(buf, uint64(len(n.entries)))

	prevKey := ""
	for i := range n.entries {
		e := &n.entries[i]
		prefixLen := sharedPrefixLen(prevKey, e.key)
		suffix := e.key[prefixLen:]

		buf = append(buf, 0xa4, 0x61, 0x6b) // map(4), "k"
		if len(suffix) < 24 {
			buf = append(buf, 0x40|byte(len(suffix)))
		} else {
			buf = cbor.AppendBytesHeader(buf, uint64(len(suffix)))
		}
		buf = append(buf, suffix...)

		buf = append(buf, 0x61, 0x70) // "p"
		buf = cbor.AppendUint(buf, uint64(prefixLen))

		buf = append(buf, 0x61, 0x74) // "t"
		if e.right != nil {
			buf = cbor.AppendCIDLink(buf, &e.right.cid)
		} else {
			buf = append(buf, 0xf6)
		}

		buf = append(buf, 0x61, 0x76) // "v"
		buf = cbor.AppendCIDLink(buf, &e.val)

		prevKey = e.key
	}

	buf = append(buf, 0x61, 0x6c) // "l"
	if n.left != nil {
		buf = cbor.AppendCIDLink(buf, &n.left.cid)
	} else {
		buf = append(buf, 0xf6)
	}
	return buf
}

// ensureLoaded loads a node from the store if it hasn't been loaded yet.
//
// Blocks are untrusted, so it checks everything about the node that can be
// checked without its neighbours: every key valid, in order, compressed
// against the previous key as far as possible, and at the height its parent
// expects; no child below layer 0; and no empty node except the root of an
// empty tree. Walk checks key order across nodes.
func (t *Tree) ensureLoaded(n *node) error {
	if n.dirty || len(n.entries) > 0 || n.left != nil || n.loaded {
		return nil // already loaded or newly created
	}
	if !n.cid.Defined() {
		return nil // empty node
	}

	data, err := t.store.GetBlock(n.cid)
	if err != nil {
		return fmt.Errorf("mst: loading node %s: %w", n.cid.String(), err)
	}

	var stackEntries [32]EntryData
	nd, err := DecodeNodeDataInto(data, stackEntries[:0])
	if err != nil {
		return invalidNode(n.cid, "%w", err)
	}

	// Empty nodes are pruned from the top and bottom of the tree.
	if len(nd.Entries) == 0 && !n.isRoot && !nd.Left.HasVal() {
		return invalidNode(n.cid, "empty node below the root")
	}

	// Pre-validate prefix lengths and sum total reconstructed key bytes so all
	// entry keys in this node share one contiguous byte-slice allocation.
	childCount := 0
	if nd.Left.HasVal() {
		childCount++
	}
	totalKeyBytes := 0
	curLen := 0
	for i := range nd.Entries {
		ed := &nd.Entries[i]
		if ed.PrefixLen > curLen {
			return invalidNode(n.cid, "entry %d: prefix length %d exceeds previous key length %d", i, ed.PrefixLen, curLen)
		}
		curLen = ed.PrefixLen + len(ed.KeySuffix)
		totalKeyBytes += curLen
		if ed.Right.HasVal() {
			childCount++
		}
	}

	var children []node
	if childCount > 0 {
		children = t.allocNodes(childCount)
	}
	ci := 0

	var left *node
	if nd.Left.HasVal() {
		children[ci].cid = nd.Left.Val()
		left = &children[ci]
		ci++
	}

	height := n.height

	var keyArena []byte
	if totalKeyBytes > 0 {
		keyArena = t.allocKeyBytes(totalKeyBytes)
	}
	arenaOff := 0
	prevKey := ""
	prevSlash := -1

	var entries []entry
	if len(nd.Entries) > 0 {
		entries = t.allocEntries(len(nd.Entries))
	}
	for i := range nd.Entries {
		ed := &nd.Entries[i]
		// Prefix compression is mandatory, so the prefix must cover every
		// byte shared with the previous key.
		if ed.PrefixLen < len(prevKey) && len(ed.KeySuffix) > 0 && ed.KeySuffix[0] == prevKey[ed.PrefixLen] {
			return invalidNode(n.cid, "entry %d: prefix length %d is shorter than the prefix shared with the previous key", i, ed.PrefixLen)
		}

		keyLen := ed.PrefixLen + len(ed.KeySuffix)
		var key string
		if keyLen > 0 {
			dst := keyArena[arenaOff : arenaOff+keyLen]
			if ed.PrefixLen > 0 {
				copy(dst, prevKey[:ed.PrefixLen])
			}
			copy(dst[ed.PrefixLen:], ed.KeySuffix)
			key = unsafe.String(&dst[0], keyLen)
			arenaOff += keyLen
		}

		if i > 0 && key <= prevKey {
			return invalidNode(n.cid, "entry %d: key %q is not greater than previous key %q", i, key, prevKey)
		}

		// Validate key incrementally: bytes in prevKey[:ed.PrefixLen] were
		// already validated on the preceding entry, so we only scan KeySuffix.
		slash := prevSlash
		if slash >= ed.PrefixLen {
			slash = -1
		}
		validKey := keyLen > 0 && keyLen <= maxKeyLen
		if validKey {
			for j, b := range ed.KeySuffix {
				if mstKeyChars[b] {
					continue
				}
				if b != '/' || slash >= 0 {
					validKey = false
					break
				}
				slash = ed.PrefixLen + j
			}
			if slash <= 0 || slash >= keyLen-1 {
				validKey = false
			}
		}
		if !validKey {
			return invalidNode(n.cid, "entry %d: invalid key %q", i, key)
		}
		prevSlash = slash
		prevKey = key

		keyHeight := HeightForKey(key)
		if i == 0 && n.isRoot {
			height = keyHeight
		}
		if keyHeight != height {
			return invalidNode(n.cid, "entry %d: key %q has height %d in a node at height %d", i, key, keyHeight, height)
		}
		entries[i] = entry{
			key: key,
			val: ed.Value,
		}
		if ed.Right.HasVal() {
			children[ci].cid = ed.Right.Val()
			entries[i].right = &children[ci]
			ci++
		}
	}
	if childCount > 0 && height == 0 {
		return invalidNode(n.cid, "node at height 0 has a child")
	}

	// Seed each child stub with the height it must have when it loads.
	for i := range children {
		children[i].height = height - 1
	}
	n.left = left
	n.entries = entries
	n.height = height
	n.loaded = true
	return nil
}

// invalidNode returns an error wrapping ErrInvalidTree for the node at cid.
func invalidNode(cid cbor.CID, format string, args ...any) error {
	return fmt.Errorf("%w: node %s: %w", ErrInvalidTree, cid.String(), fmt.Errorf(format, args...))
}

// sharedPrefixLen returns the length of the common prefix between two strings,
// comparing 8 bytes at a time via little-endian uint64 XOR + TZCNT.
func sharedPrefixLen(a, b string) int {
	n := min(len(a), len(b))
	if n == 0 {
		return 0
	}
	ab := unsafe.Slice(unsafe.StringData(a), n)
	bb := unsafe.Slice(unsafe.StringData(b), n)
	i := 0
	for i+8 <= n {
		diff := binary.LittleEndian.Uint64(ab[i:]) ^ binary.LittleEndian.Uint64(bb[i:])
		if diff != 0 {
			return i + (bits.TrailingZeros64(diff) >> 3)
		}
		i += 8
	}
	for i < n && ab[i] == bb[i] {
		i++
	}
	return i
}

// IsValidMstKey checks if a string is a valid MST key.
// Valid keys have the format "collection/rkey", are at most 1024 bytes,
// and contain only [a-zA-Z0-9_~\-:.] characters.
func IsValidMstKey(key string) bool {
	n := len(key)
	if n < 3 || n > maxKeyLen {
		return false
	}
	slash := -1
	i := 0
	for i+4 <= n {
		c0, c1, c2, c3 := key[i], key[i+1], key[i+2], key[i+3]
		if mstKeyChars[c0] && mstKeyChars[c1] && mstKeyChars[c2] && mstKeyChars[c3] {
			i += 4
			continue
		}
		for range 4 {
			c := key[i]
			if !mstKeyChars[c] {
				if c != '/' || slash >= 0 {
					return false
				}
				slash = i
			}
			i++
		}
	}
	for ; i < n; i++ {
		c := key[i]
		if mstKeyChars[c] {
			continue
		}
		if c != '/' || slash >= 0 {
			return false
		}
		slash = i
	}
	return slash > 0 && slash < n-1
}

// mstKeyChars marks the bytes allowed in an MST key, other than the slash
// separating collection from rkey. Every loaded key is checked, so a table
// lookup beats a chain of range comparisons.
var mstKeyChars = func() (chars [256]bool) {
	for c := range len(chars) {
		chars[c] = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '_' || c == '~' || c == '-' || c == ':' || c == '.'
	}
	return chars
}()
