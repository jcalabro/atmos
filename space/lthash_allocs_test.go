//go:build !race

package space

import (
	"testing"

	"github.com/jcalabro/atmos"
	"github.com/stretchr/testify/require"
)

// TestLtHash_ZeroAllocs is gated behind !race because Go's sync.Pool.Put
// intentionally drops 25% of pooled objects when the race detector is enabled.
//
//nolint:paralleltest // AllocsPerRun cannot run under t.Parallel
func TestLtHash_ZeroAllocs(t *testing.T) {
	h := NewLtHash()
	coll := atmos.NSID("org.example.post")
	rkey := atmos.RecordKey("3l9k2xyz98765")
	cidStr := "bafyreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"

	allocs := testing.AllocsPerRun(100, func() {
		h.Add(coll, rkey, cidStr)
		h.Remove(coll, rkey, cidStr)
	})
	require.Zero(t, allocs)
	require.Equal(t, EmptyRepoDigest, h.Digest())
}
