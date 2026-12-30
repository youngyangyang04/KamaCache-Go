package consistenthash

import (
	"fmt"
	"sync"
	"testing"
)

func TestMapGetConcurrentSafe(t *testing.T) {
	m := New()
	if err := m.Add("node-1", "node-2", "node-3"); err != nil {
		t.Fatalf("Add failed: %v", err)
	}

	const goroutines = 32
	const iters = 200

	var wg sync.WaitGroup
	wg.Add(goroutines + 1)

	for g := 0; g < goroutines; g++ {
		go func(id int) {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				node := m.Get(fmt.Sprintf("key-%d-%d", id, i))
				if node == "" {
					t.Errorf("Get returned empty node")
					return
				}
			}
		}(g)
	}

	go func() {
		defer wg.Done()
		for i := 0; i < iters; i++ {
			_ = m.GetStats()
		}
	}()

	wg.Wait()
}
