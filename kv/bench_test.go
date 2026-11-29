package kv_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// End-to-end through the client, the network, Raft and the state machine,
// on three in-process nodes with snapshots every 1000 entries.
func BenchmarkPut(b *testing.B) {
	for _, workers := range []int{1, 32} {
		b.Run(fmt.Sprintf("%dclients", workers), func(b *testing.B) {
			c := newKVCluster(b, 3, 1000)
			c.leader()
			time.Sleep(100 * time.Millisecond)
			clients := make([]interface {
				Put(context.Context, string, string) error
			}, workers)
			for i := range clients {
				clients[i] = c.client()
			}
			ctx := context.Background()
			per := b.N / workers
			if per == 0 {
				per = 1
			}
			var wg sync.WaitGroup
			b.ResetTimer()
			start := time.Now()
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					for i := 0; i < per; i++ {
						if err := clients[w].Put(ctx, fmt.Sprintf("k%d", i%100), "value-value-value"); err != nil {
							b.Error(err)
							return
						}
					}
				}(w)
			}
			wg.Wait()
			el := time.Since(start)
			b.StopTimer()
			b.ReportMetric(float64(per*workers)/el.Seconds(), "puts/s")
		})
	}
}
