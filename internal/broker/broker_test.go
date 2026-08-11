package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"qmax/internal/queue"
)

func openTest(t *testing.T, dir string) *Broker {
	t.Helper()
	b, err := Open(Options{Dir: dir, TickInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func body(s string) json.RawMessage { return json.RawMessage(s) }

func TestRecoveryFromWAL(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)

	if _, _, err := b.CreateQueue(queue.Config{Name: "q", Ordering: queue.FIFO}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if _, err := b.Enqueue("q", body(fmt.Sprintf(`{"n":%d}`, i)), int64(i%2*5), 0); err != nil {
			t.Fatal(err)
		}
	}
	// Consume one and ack it; nack another with a long delay.
	ds, err := b.Dequeue(context.Background(), "q", 2, 0, time.Minute)
	if err != nil || len(ds) != 2 {
		t.Fatalf("dequeue: %v, got %d", err, len(ds))
	}
	if err := b.Ack("q", ds[0].Message.ID, ds[0].LeaseToken); err != nil {
		t.Fatal(err)
	}
	if err := b.Nack("q", ds[1].Message.ID, ds[1].LeaseToken, time.Hour); err != nil {
		t.Fatal(err)
	}
	// Close WITHOUT relying on the snapshot alone: also test WAL-only replay
	// by opening a second broker from the same dir after deleting nothing.
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	b2 := openTest(t, dir)
	defer b2.Close()
	info, err := b2.Queue("q")
	if err != nil {
		t.Fatal(err)
	}
	// 5 enqueued, 1 acked -> 4 remain; 1 nacked with 1h delay -> delayed.
	if info.Stats.Ready != 3 || info.Stats.Delayed != 1 || info.Stats.InFlight != 0 {
		t.Fatalf("recovered stats wrong: %+v", info.Stats)
	}
	// Delivery counts must survive restarts.
	msgs, _ := b2.Peek("q", 10)
	for _, m := range msgs {
		if m.ID == ds[0].Message.ID {
			t.Fatalf("acked message %d came back after restart", m.ID)
		}
	}
}

func TestRecoveryWithoutCleanClose(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)
	if _, _, err := b.CreateQueue(queue.Config{Name: "q"}); err != nil {
		t.Fatal(err)
	}
	var lastID uint64
	for i := 0; i < 20; i++ {
		m, err := b.Enqueue("q", body(`{}`), 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		lastID = m.ID
	}
	// No Close: recover purely from the WAL, as after a crash.
	b2 := openTest(t, dir)
	defer b2.Close()
	info, err := b2.Queue("q")
	if err != nil {
		t.Fatal(err)
	}
	if info.Stats.Ready != 20 {
		t.Fatalf("want 20 ready after crash recovery, got %d", info.Stats.Ready)
	}
	// New IDs must not collide with pre-crash IDs.
	m, err := b2.Enqueue("q", body(`{}`), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if m.ID <= lastID {
		t.Fatalf("ID went backwards after recovery: %d <= %d", m.ID, lastID)
	}
}

func TestRecoveryReplaysDeleteAndDeliveryCounts(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)
	if _, _, err := b.CreateQueue(queue.Config{Name: "keep"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.CreateQueue(queue.Config{Name: "gone"}); err != nil {
		t.Fatal(err)
	}
	m, err := b.Enqueue("keep", body(`{}`), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Deliver without acking: the delivery count must survive the restart.
	if _, err := b.Dequeue(context.Background(), "keep", 1, 0, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteQueue("gone"); err != nil {
		t.Fatal(err)
	}
	// Crash-style recovery (no clean close).
	b2 := openTest(t, dir)
	defer b2.Close()
	if _, err := b2.Queue("gone"); err != ErrQueueNotFound {
		t.Fatalf("deleted queue resurrected: %v", err)
	}
	msgs, err := b2.Peek("keep", 1)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("peek: %v %d", err, len(msgs))
	}
	if msgs[0].ID != m.ID || msgs[0].DeliveryCount != 1 {
		t.Fatalf("delivery count lost across restart: %+v", msgs[0])
	}
}

func TestCheckpointAndWALPruning(t *testing.T) {
	dir := t.TempDir()
	b, err := Open(Options{
		Dir:             dir,
		TickInterval:    10 * time.Millisecond,
		SegmentMaxBytes: 4 << 10,
		CheckpointBytes: 16 << 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := b.CreateQueue(queue.Config{Name: "q"}); err != nil {
		t.Fatal(err)
	}
	// Write enough to force several rotations and background checkpoints.
	pad := make([]byte, 200)
	for i := range pad {
		pad[i] = 'x'
	}
	for i := 0; i < 300; i++ {
		if _, err := b.Enqueue("q", body(fmt.Sprintf(`{"n":%d,"pad":%q}`, i, pad)), 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	// Explicit checkpoint, then keep writing.
	if err := b.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		if _, err := b.Enqueue("q", body(`{"post":"snapshot"}`), 0, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}

	b2 := openTest(t, dir)
	defer b2.Close()
	info, err := b2.Queue("q")
	if err != nil {
		t.Fatal(err)
	}
	if info.Stats.Ready != 350 {
		t.Fatalf("want 350 messages after snapshot+WAL recovery, got %d", info.Stats.Ready)
	}
}

func TestDeadLetterRouting(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)
	defer b.Close()
	if _, _, err := b.CreateQueue(queue.Config{Name: "q", MaxDeliveries: 2}); err != nil {
		t.Fatal(err)
	}
	m, err := b.Enqueue("q", body(`{"poison":true}`), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		ds, err := b.Dequeue(context.Background(), "q", 1, time.Second, time.Minute)
		if err != nil || len(ds) != 1 {
			t.Fatalf("attempt %d: %v %d", i, err, len(ds))
		}
		if err := b.Nack("q", ds[0].Message.ID, ds[0].LeaseToken, 0); err != nil {
			t.Fatal(err)
		}
	}
	dlq, err := b.Queue("q" + DLQSuffix)
	if err != nil {
		t.Fatalf("DLQ should exist: %v", err)
	}
	if dlq.Stats.Ready != 1 {
		t.Fatalf("want 1 dead-lettered message, got %d", dlq.Stats.Ready)
	}
	msgs, _ := b.Peek("q"+DLQSuffix, 1)
	if len(msgs) != 1 || msgs[0].ID != m.ID {
		t.Fatalf("DLQ should contain original message %d: %+v", m.ID, msgs)
	}
}

func TestLongPollWakesOnEnqueue(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)
	defer b.Close()
	if _, _, err := b.CreateQueue(queue.Config{Name: "q"}); err != nil {
		t.Fatal(err)
	}
	got := make(chan []queue.Delivery, 1)
	go func() {
		ds, _ := b.Dequeue(context.Background(), "q", 1, 5*time.Second, time.Minute)
		got <- ds
	}()
	time.Sleep(50 * time.Millisecond) // let the poller park
	start := time.Now()
	if _, err := b.Enqueue("q", body(`{}`), 0, 0); err != nil {
		t.Fatal(err)
	}
	select {
	case ds := <-got:
		if len(ds) != 1 {
			t.Fatalf("expected 1 delivery, got %d", len(ds))
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("long poll should wake immediately, took %s", elapsed)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("long poll never woke")
	}
}

func TestDeleteQueueWakesLongPollers(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)
	defer b.Close()
	if _, _, err := b.CreateQueue(queue.Config{Name: "q"}); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := b.Dequeue(context.Background(), "q", 1, 10*time.Second, time.Minute)
		result <- err
	}()
	time.Sleep(50 * time.Millisecond) // let the poller park
	if err := b.DeleteQueue("q"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != ErrQueueNotFound {
			t.Fatalf("want ErrQueueNotFound, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("long-poller was not woken by queue deletion")
	}
}

func TestDelayedDeliveryThroughBroker(t *testing.T) {
	dir := t.TempDir()
	b := openTest(t, dir)
	defer b.Close()
	if _, _, err := b.CreateQueue(queue.Config{Name: "q"}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Enqueue("q", body(`{}`), 0, 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	ds, err := b.Dequeue(context.Background(), "q", 1, 0, time.Minute)
	if err != nil || len(ds) != 0 {
		t.Fatalf("delayed message visible too early: %v %d", err, len(ds))
	}
	// Long poll should pick it up once the tick loop promotes it.
	ds, err = b.Dequeue(context.Background(), "q", 1, 2*time.Second, time.Minute)
	if err != nil || len(ds) != 1 {
		t.Fatalf("delayed message never arrived: %v %d", err, len(ds))
	}
}
