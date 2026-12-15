package lru_test

import (
	"strconv"
	"testing"

	"github.com/jcalabro/atmos/internal/lru"
)

func BenchmarkCache_GetHit(b *testing.B) {
	c := lru.New[string, int](256, 0)
	keys := make([]string, 256)
	for i := range keys {
		keys[i] = "did:plc:" + strconv.Itoa(i)
		c.Set(keys[i], i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	i := 0
	for b.Loop() {
		_, _ = c.Get(keys[i&255])
		i++
	}
}

func BenchmarkCache_SetEvict(b *testing.B) {
	c := lru.New[int, int](256, 0)
	for i := range 256 {
		c.Set(i, i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	i := 256
	for b.Loop() {
		c.Set(i, i)
		i++
	}
}

func BenchmarkCache_PinOrAddUnpin(b *testing.B) {
	c := lru.New[string, int](256, 0)
	keys := make([]string, 256)
	for i := range keys {
		keys[i] = "did:plc:" + strconv.Itoa(i)
		c.Set(keys[i], i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	i := 0
	for b.Loop() {
		k := keys[i&255]
		_, _ = c.PinOrAdd(k, func() int { return i })
		c.Unpin(k)
		i++
	}
}
