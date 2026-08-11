package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"qmax/internal/queue"
)

// TestConcurrentProducersConsumers hammers one queue with parallel producers
// and consumers and verifies: no message is lost, no message is acked twice
// (i.e. no double delivery within lease bounds), and the queue drains to
// exactly empty.
func TestConcurrentProducersConsumers(t *testing.T) {
	const (
		producers   = 8
		consumers   = 8
		perProducer = 250
		total       = producers * perProducer
	)

	dir := t.TempDir()
	b, err := Open(Options{Dir: dir, TickInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, _, err := b.CreateQueue(queue.Config{Name: "stress", Ordering: queue.FIFO}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	// Producers.
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				bodyJSON := json.RawMessage(fmt.Sprintf(`{"p":%d,"i":%d}`, p, i))
				if _, err := b.Enqueue("stress", bodyJSON, int64(i%5), 0); err != nil {
					t.Errorf("enqueue: %v", err)
					return
				}
			}
		}(p)
	}

	// Consumers: ack everything, record every acked ID exactly once.
	var ackedCount atomic.Int64
	var ackedIDs sync.Map
	var cwg sync.WaitGroup
	for c := 0; c < consumers; c++ {
		cwg.Add(1)
		go func() {
			defer cwg.Done()
			for ackedCount.Load() < total {
				ds, err := b.Dequeue(context.Background(), "stress", 10, 200*time.Millisecond, time.Minute)
				if err != nil {
					t.Errorf("dequeue: %v", err)
					return
				}
				for _, d := range ds {
					if err := b.Ack("stress", d.Message.ID, d.LeaseToken); err != nil {
						t.Errorf("ack %d: %v", d.Message.ID, err)
						continue
					}
					if _, loaded := ackedIDs.LoadOrStore(d.Message.ID, true); loaded {
						t.Errorf("message %d acked twice", d.Message.ID)
					}
					ackedCount.Add(1)
				}
			}
		}()
	}

	wg.Wait()
	done := make(chan struct{})
	go func() { cwg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatalf("stalled: %d/%d acked", ackedCount.Load(), total)
	}

	if n := ackedCount.Load(); n != total {
		t.Fatalf("acked %d, want %d", n, total)
	}
	info, err := b.Queue("stress")
	if err != nil {
		t.Fatal(err)
	}
	if info.Stats.Ready != 0 || info.Stats.Delayed != 0 || info.Stats.InFlight != 0 {
		t.Fatalf("queue not empty after drain: %+v", info.Stats)
	}
}

// TestConcurrentMixedOps mixes enqueues, dequeues, acks, nacks and lease
// expirations under -race to shake out data races.
func TestConcurrentMixedOps(t *testing.T) {
	dir := t.TempDir()
	b, err := Open(Options{Dir: dir, TickInterval: 5 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if _, _, err := b.CreateQueue(queue.Config{Name: "mixed", MaxDeliveries: 3, VisibilityTimeoutSecs: 1}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			i := 0
			for ctx.Err() == nil {
				i++
				b.Enqueue("mixed", json.RawMessage(`{}`), int64(i%3), time.Duration(i%2)*50*time.Millisecond)
			}
		}(w)
	}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for ctx.Err() == nil {
				ds, err := b.Dequeue(ctx, "mixed", 5, 100*time.Millisecond, 200*time.Millisecond)
				if err != nil {
					return
				}
				for i, d := range ds {
					switch i % 3 {
					case 0:
						b.Ack("mixed", d.Message.ID, d.LeaseToken)
					case 1:
						b.Nack("mixed", d.Message.ID, d.LeaseToken, 20*time.Millisecond)
					default:
						// Abandon: let the lease expire and redeliver.
					}
				}
			}
		}(w)
	}
	wg.Wait()
	// Sanity: broker still healthy and consistent.
	if _, err := b.Queue("mixed"); err != nil {
		t.Fatal(err)
	}
	if err := b.Checkpoint(); err != nil {
		t.Fatal(err)
	}
}
