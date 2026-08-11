package queue

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

func mkQueue(t *testing.T, ordering Ordering, maxDeliveries int) *Queue {
	t.Helper()
	cfg := Config{Name: "test", Ordering: ordering, MaxDeliveries: maxDeliveries}
	if err := cfg.Normalize(); err != nil {
		t.Fatal(err)
	}
	return New(cfg)
}

func mkMsg(id uint64, priority int64, delay time.Duration) *Message {
	now := time.Now()
	return &Message{
		ID:         id,
		Seq:        id,
		Priority:   priority,
		Body:       json.RawMessage(fmt.Sprintf(`{"n":%d}`, id)),
		EnqueuedAt: now,
		VisibleAt:  now.Add(delay),
	}
}

func drainIDs(t *testing.T, q *Queue, n int) []uint64 {
	t.Helper()
	var ids []uint64
	for i := 0; i < n; i++ {
		d, ok := q.Dequeue(time.Minute)
		if !ok {
			t.Fatalf("expected %d messages, queue empty after %d", n, i)
		}
		ids = append(ids, d.Message.ID)
		if err := q.Ack(d.Message.ID, d.LeaseToken); err != nil {
			t.Fatalf("ack: %v", err)
		}
	}
	return ids
}

func expectOrder(t *testing.T, got, want []uint64) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("position %d: got %v, want %v", i, got, want)
		}
	}
}

// The full ordering matrix: FIFO, LIFO, priority x both.
func TestOrderingMatrix(t *testing.T) {
	cases := []struct {
		name       string
		ordering   Ordering
		priorities []int64 // priority of messages 1..n in enqueue order
		want       []uint64
	}{
		{"fifo", FIFO, []int64{0, 0, 0, 0}, []uint64{1, 2, 3, 4}},
		{"lifo", LIFO, []int64{0, 0, 0, 0}, []uint64{4, 3, 2, 1}},
		{"priority-fifo", FIFO, []int64{1, 9, 1, 9, 5}, []uint64{2, 4, 5, 1, 3}},
		{"priority-lifo", LIFO, []int64{1, 9, 1, 9, 5}, []uint64{4, 2, 5, 3, 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q := mkQueue(t, tc.ordering, 0)
			for i, p := range tc.priorities {
				q.Enqueue(mkMsg(uint64(i+1), p, 0))
			}
			expectOrder(t, drainIDs(t, q, len(tc.priorities)), tc.want)
		})
	}
}

func TestDelayedMessagesAreInvisibleUntilDue(t *testing.T) {
	q := mkQueue(t, FIFO, 0)
	q.Enqueue(mkMsg(1, 0, 80*time.Millisecond))
	q.Enqueue(mkMsg(2, 0, 0)) // visible now

	if got := drainIDs(t, q, 1); got[0] != 2 {
		t.Fatalf("expected immediate message 2 first, got %d", got[0])
	}
	if _, ok := q.Dequeue(time.Minute); ok {
		t.Fatal("delayed message should not be visible yet")
	}
	s := q.Stats()
	if s.Delayed != 1 {
		t.Fatalf("want 1 delayed, got %d", s.Delayed)
	}

	time.Sleep(100 * time.Millisecond)
	if got := drainIDs(t, q, 1); got[0] != 1 {
		t.Fatalf("expected delayed message 1, got %d", got[0])
	}
}

// A delayed high-priority message jumps ahead of everything once due:
// the "delayed priority LIFO" composition from the assignment.
func TestDelayedPriorityLIFO(t *testing.T) {
	q := mkQueue(t, LIFO, 0)
	q.Enqueue(mkMsg(1, 0, 0))
	q.Enqueue(mkMsg(2, 9, 60*time.Millisecond)) // urgent, but scheduled
	q.Enqueue(mkMsg(3, 0, 0))

	time.Sleep(80 * time.Millisecond)
	expectOrder(t, drainIDs(t, q, 3), []uint64{2, 3, 1})
}

func TestLeaseExpiryRedelivers(t *testing.T) {
	q := mkQueue(t, FIFO, 0)
	q.Enqueue(mkMsg(1, 0, 0))

	d, ok := q.Dequeue(30 * time.Millisecond)
	if !ok {
		t.Fatal("expected delivery")
	}
	if d.Message.DeliveryCount != 1 {
		t.Fatalf("want delivery count 1, got %d", d.Message.DeliveryCount)
	}
	// No second delivery while leased.
	if _, ok := q.Dequeue(time.Minute); ok {
		t.Fatal("message should be exclusively leased")
	}

	time.Sleep(50 * time.Millisecond)
	q.Tick(time.Now())
	d2, ok := q.Dequeue(time.Minute)
	if !ok {
		t.Fatal("expected redelivery after lease expiry")
	}
	if d2.Message.DeliveryCount != 2 {
		t.Fatalf("want delivery count 2, got %d", d2.Message.DeliveryCount)
	}
	// The original lease token is now stale.
	if err := q.Ack(1, d.LeaseToken); err != ErrBadToken {
		t.Fatalf("stale token should be rejected, got %v", err)
	}
	if err := q.Ack(1, d2.LeaseToken); err != nil {
		t.Fatalf("current token should ack: %v", err)
	}
}

func TestNackRedeliversWithDelay(t *testing.T) {
	q := mkQueue(t, FIFO, 0)
	q.Enqueue(mkMsg(1, 0, 0))
	d, _ := q.Dequeue(time.Minute)
	if dead, err := q.Nack(d.Message.ID, d.LeaseToken, time.Now().Add(40*time.Millisecond)); err != nil || dead != nil {
		t.Fatalf("nack: dead=%v err=%v", dead, err)
	}
	if _, ok := q.Dequeue(time.Minute); ok {
		t.Fatal("nacked message should be delayed")
	}
	time.Sleep(60 * time.Millisecond)
	d2, ok := q.Dequeue(time.Minute)
	if !ok || d2.Message.ID != 1 {
		t.Fatalf("expected redelivery of 1, ok=%v", ok)
	}
}

func TestMaxDeliveriesDeadLetters(t *testing.T) {
	q := mkQueue(t, FIFO, 2)
	q.Enqueue(mkMsg(1, 0, 0))

	d, _ := q.Dequeue(time.Minute)
	dead, err := q.Nack(d.Message.ID, d.LeaseToken, time.Now())
	if err != nil || dead != nil {
		t.Fatalf("first failure should redeliver: dead=%v err=%v", dead, err)
	}
	d, _ = q.Dequeue(time.Minute)
	dead, err = q.Nack(d.Message.ID, d.LeaseToken, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if dead == nil {
		t.Fatal("second failure should dead-letter (max_deliveries=2)")
	}
	if s := q.Stats(); s.Ready != 0 || s.InFlight != 0 || s.TotalDeadLettered != 1 {
		t.Fatalf("unexpected stats after dead-letter: %+v", s)
	}
}

func TestPeekDoesNotLease(t *testing.T) {
	q := mkQueue(t, FIFO, 0)
	q.Enqueue(mkMsg(1, 1, 0))
	q.Enqueue(mkMsg(2, 9, 0))
	peeked := q.Peek(10)
	if len(peeked) != 2 || peeked[0].ID != 2 {
		t.Fatalf("peek should show delivery order, got %+v", peeked)
	}
	if s := q.Stats(); s.Ready != 2 || s.InFlight != 0 {
		t.Fatalf("peek must not lease: %+v", s)
	}
}

func TestRestoreRebuildsVisibility(t *testing.T) {
	q := mkQueue(t, FIFO, 0)
	q.Enqueue(mkMsg(1, 0, 0))
	q.Enqueue(mkMsg(2, 0, time.Hour)) // still delayed after restore
	// Message 3 in flight at snapshot time -> visible after restore.
	q.Enqueue(mkMsg(3, 0, 0))
	q.Dequeue(time.Minute) // leases 1 (FIFO)

	cfg, msgs, stats := q.SnapshotState()
	q2 := Restore(cfg, msgs, stats)
	s := q2.Stats()
	if s.Ready != 2 || s.Delayed != 1 || s.InFlight != 0 {
		t.Fatalf("restored stats wrong: %+v", s)
	}
}
