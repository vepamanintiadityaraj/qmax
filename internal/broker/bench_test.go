package broker

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"qmax/internal/queue"
)

// BenchmarkEnqueue measures durable enqueue throughput with parallel
// producers. Every op includes a WAL append; group commit batches the
// fsyncs across goroutines.
func BenchmarkEnqueue(b *testing.B) {
	br, err := Open(Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()
	if _, _, err := br.CreateQueue(queue.Config{Name: "bench"}); err != nil {
		b.Fatal(err)
	}
	body := json.RawMessage(`{"benchmark":true,"payload":"0123456789abcdef"}`)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := br.Enqueue("bench", body, 0, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkEnqueueNoFsync measures enqueue throughput in relaxed-durability
// mode (flush to OS per append, fsync on rotation/checkpoint/close only).
func BenchmarkEnqueueNoFsync(b *testing.B) {
	br, err := Open(Options{Dir: b.TempDir(), NoFsync: true})
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()
	if _, _, err := br.CreateQueue(queue.Config{Name: "bench"}); err != nil {
		b.Fatal(err)
	}
	body := json.RawMessage(`{"benchmark":true,"payload":"0123456789abcdef"}`)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := br.Enqueue("bench", body, 0, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkEnqueueDequeueAck measures the full round trip: durable enqueue,
// leased dequeue, durable ack (3 WAL records per message).
func BenchmarkEnqueueDequeueAck(b *testing.B) {
	br, err := Open(Options{Dir: b.TempDir()})
	if err != nil {
		b.Fatal(err)
	}
	defer br.Close()
	if _, _, err := br.CreateQueue(queue.Config{Name: "bench"}); err != nil {
		b.Fatal(err)
	}
	body := json.RawMessage(`{"benchmark":true}`)
	var produced atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			if _, err := br.Enqueue("bench", body, 0, 0); err != nil {
				b.Fatal(err)
			}
			produced.Add(1)
			ds, err := br.Dequeue(ctx, "bench", 1, time.Second, time.Minute)
			if err != nil {
				b.Fatal(err)
			}
			for _, d := range ds {
				if err := br.Ack("bench", d.Message.ID, d.LeaseToken); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
