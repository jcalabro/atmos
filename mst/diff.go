package mst

import (
	"fmt"

	"github.com/jcalabro/atmos/cbor"
)

// DiffOp represents a single difference between two trees.
type DiffOp struct {
	Key string
	Old *cbor.CID // nil for creates
	New *cbor.CID // nil for deletes
}

// cidSlab batches *cbor.CID allocations for DiffOp.Old / DiffOp.New into
// non-moving chunks so individual CID pointers don't each require a heap alloc.
type cidSlab struct {
	buf []cbor.CID
}

func (s *cidSlab) alloc(c cbor.CID) *cbor.CID {
	if len(s.buf) == cap(s.buf) {
		nextCap := 64
		if cap(s.buf) > 0 {
			nextCap = min(cap(s.buf)*2, 512)
		}
		s.buf = make([]cbor.CID, 0, nextCap)
	}
	i := len(s.buf)
	s.buf = append(s.buf, c)
	return &s.buf[i]
}

func (s *cidSlab) allocPair(a, b cbor.CID) (*cbor.CID, *cbor.CID) {
	if cap(s.buf)-len(s.buf) < 2 {
		nextCap := 64
		if cap(s.buf) > 0 {
			nextCap = min(cap(s.buf)*2, 512)
		}
		s.buf = make([]cbor.CID, 0, nextCap)
	}
	i := len(s.buf)
	s.buf = append(s.buf, a, b)
	return &s.buf[i], &s.buf[i+1]
}

type cursorFrame struct {
	n   *node
	idx int
}

// diffCursor performs an iterative in-order traversal of an MST, pausing at
// unloaded child subtrees (c.sub != nil) so identical content-addressed
// subtrees shared between oldTree and newTree can be skipped in O(1) without
// reading blocks or hashing keys.
type diffCursor struct {
	tree    *Tree
	sub     *node
	frames  []cursorFrame
	stack   [32]cursorFrame
	prevKey string
	done    bool
}

func (c *diffCursor) init(t *Tree) {
	c.tree = t
	c.frames = c.stack[:0]
	if t.root == nil {
		c.done = true
	} else {
		c.sub = t.root
	}
}

func (c *diffCursor) curEntry() *entry {
	top := &c.frames[len(c.frames)-1]
	return &top.n.entries[top.idx]
}

// expandOne loads c.sub one level deeper, exposing its left child (if any) or
// positioning the cursor at its first entry.
func (c *diffCursor) expandOne() error {
	n := c.sub
	if len(c.frames) > MaxDepth {
		return ErrMaxDepthExceeded
	}
	if err := c.tree.ensureLoaded(n); err != nil {
		return err
	}
	if len(n.entries) > 0 {
		c.frames = append(c.frames, cursorFrame{n: n, idx: 0})
		if n.left != nil {
			c.sub = n.left
			return nil
		}
		c.sub = nil
		key := n.entries[0].key
		if key <= c.prevKey {
			return fmt.Errorf("%w: key %q is not greater than previous key %q", ErrInvalidTree, key, c.prevKey)
		}
		c.prevKey = key
		return nil
	}
	if n.left != nil {
		c.frames = append(c.frames, cursorFrame{n: n, idx: 0})
		c.sub = n.left
		return nil
	}
	return c.finishSub()
}

// finishSub completes or skips the current pending subtree c.sub and positions
// the cursor at the next ancestor entry, or marks the cursor done.
func (c *diffCursor) finishSub() error {
	c.sub = nil
	for len(c.frames) > 0 {
		top := &c.frames[len(c.frames)-1]
		if top.idx < len(top.n.entries) {
			key := top.n.entries[top.idx].key
			if key <= c.prevKey {
				return fmt.Errorf("%w: key %q is not greater than previous key %q", ErrInvalidTree, key, c.prevKey)
			}
			c.prevKey = key
			return nil
		}
		c.frames = c.frames[:len(c.frames)-1]
	}
	c.done = true
	return nil
}

// advanceEntry moves past the current entry (precondition: c.sub == nil && !c.done)
// into its right subtree if present, or to the next ancestor entry.
func (c *diffCursor) advanceEntry() error {
	top := &c.frames[len(c.frames)-1]
	right := top.n.entries[top.idx].right
	top.idx++
	if right != nil {
		c.sub = right
		return nil
	}
	return c.finishSub()
}

// Diff computes the differences between two MST roots.
// Returns creates, updates, and deletes needed to go from oldRoot to newRoot.
//
// Both trees are walked in sorted order simultaneously via dual iterative
// cursors that skip any shared content-addressed subtrees (where oldChild.cid
// == newChild.cid) without loading or hashing unchanged blocks.
func Diff(store BlockStore, oldRoot, newRoot cbor.CID) ([]DiffOp, error) {
	if oldRoot.Equal(newRoot) {
		return nil, nil
	}

	var oldCur, newCur diffCursor
	oldCur.init(LoadTree(store, oldRoot))
	newCur.init(LoadTree(store, newRoot))

	// Expand both roots once so child stubs receive their canonical heights.
	if oldCur.sub != nil {
		if err := oldCur.expandOne(); err != nil {
			return nil, err
		}
	}
	if newCur.sub != nil {
		if err := newCur.expandOne(); err != nil {
			return nil, err
		}
	}

	var ops []DiffOp
	var slab cidSlab

	for !oldCur.done || !newCur.done {
		if oldCur.done {
			if newCur.sub != nil {
				if err := newCur.expandOne(); err != nil {
					return nil, err
				}
				continue
			}
			ne := newCur.curEntry()
			ops = append(ops, DiffOp{Key: ne.key, New: slab.alloc(ne.val)})
			if err := newCur.advanceEntry(); err != nil {
				return nil, err
			}
			continue
		}

		if newCur.done {
			if oldCur.sub != nil {
				if err := oldCur.expandOne(); err != nil {
					return nil, err
				}
				continue
			}
			oe := oldCur.curEntry()
			ops = append(ops, DiffOp{Key: oe.key, Old: slab.alloc(oe.val)})
			if err := oldCur.advanceEntry(); err != nil {
				return nil, err
			}
			continue
		}

		if oldCur.sub != nil && newCur.sub != nil {
			if oldCur.sub.cid == newCur.sub.cid && oldCur.sub.height == newCur.sub.height {
				if err := oldCur.finishSub(); err != nil {
					return nil, err
				}
				if err := newCur.finishSub(); err != nil {
					return nil, err
				}
				continue
			}
			switch {
			case oldCur.sub.height > newCur.sub.height:
				if err := oldCur.expandOne(); err != nil {
					return nil, err
				}
			case newCur.sub.height > oldCur.sub.height:
				if err := newCur.expandOne(); err != nil {
					return nil, err
				}
			default:
				if err := oldCur.expandOne(); err != nil {
					return nil, err
				}
				if err := newCur.expandOne(); err != nil {
					return nil, err
				}
			}
			continue
		}

		if oldCur.sub != nil {
			if err := oldCur.expandOne(); err != nil {
				return nil, err
			}
			continue
		}

		if newCur.sub != nil {
			if err := newCur.expandOne(); err != nil {
				return nil, err
			}
			continue
		}

		oe := oldCur.curEntry()
		ne := newCur.curEntry()
		switch {
		case oe.key < ne.key:
			ops = append(ops, DiffOp{Key: oe.key, Old: slab.alloc(oe.val)})
			if err := oldCur.advanceEntry(); err != nil {
				return nil, err
			}
		case oe.key > ne.key:
			ops = append(ops, DiffOp{Key: ne.key, New: slab.alloc(ne.val)})
			if err := newCur.advanceEntry(); err != nil {
				return nil, err
			}
		default:
			if !oe.val.Equal(ne.val) {
				oldPtr, newPtr := slab.allocPair(oe.val, ne.val)
				ops = append(ops, DiffOp{Key: oe.key, Old: oldPtr, New: newPtr})
			}
			if err := oldCur.advanceEntry(); err != nil {
				return nil, err
			}
			if err := newCur.advanceEntry(); err != nil {
				return nil, err
			}
		}
	}

	return ops, nil
}
