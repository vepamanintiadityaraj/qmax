// Package queue implements the in-memory core of a single "frankenstein"
// queue: priority + FIFO/LIFO ordering, delayed visibility, and lease-based
// (visibility timeout) consumption.
//
// The unified ordering model: every message carries (VisibleAt, Priority, Seq).
// A message is eligible for delivery once VisibleAt <= now. Among eligible
// messages, ordering is by Priority (higher first), then by Seq — ascending
// for FIFO, descending for LIFO. Delay, priority, FIFO and LIFO therefore
// compose freely instead of being separate modes.
//
// The Queue is purely an in-memory data structure; durability is layered on
// top by the broker package, which persists a WAL record for every mutation.
package queue

import (
	"container/heap"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"sync"
	"time"
)

// Ordering controls how ties within the same priority are broken.
type Ordering string

const (
	FIFO Ordering = "fifo"
	LIFO Ordering = "lifo"
)

var (
	// ErrNotFound is returned when acking/nacking a message that is not in
	// flight (already acked, lease expired, or never existed).
	ErrNotFound = errors.New("message is not in flight")
	// ErrBadToken is returned when the provided lease token does not match
	// the current lease, i.e. the caller holds a stale lease.
	ErrBadToken = errors.New("lease token mismatch")
	// ErrInvalidConfig wraps all queue configuration validation failures.
	ErrInvalidConfig = errors.New("invalid queue configuration")
)

var nameRE = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)

// Config is the durable configuration of a queue.
type Config struct {
	Name                  string   `json:"name"`
	Ordering              Ordering `json:"ordering"`
	VisibilityTimeoutSecs int      `json:"visibility_timeout_secs"`
	// MaxDeliveries caps delivery attempts; once a message has been delivered
	// this many times and fails again (nack or lease expiry), it is moved to
	// the dead-letter queue "<name>.dlq". 0 means unlimited redeliveries.
	MaxDeliveries int `json:"max_deliveries"`
}

// Normalize validates the config and fills in defaults.
func (c *Config) Normalize() error {
	if !nameRE.MatchString(c.Name) {
		return fmt.Errorf("%w: bad name %q (allowed: [a-zA-Z0-9._-], max 128 chars)", ErrInvalidConfig, c.Name)
	}
	if c.Ordering == "" {
		c.Ordering = FIFO
	}
	if c.Ordering != FIFO && c.Ordering != LIFO {
		return fmt.Errorf("%w: bad ordering %q (want %q or %q)", ErrInvalidConfig, c.Ordering, FIFO, LIFO)
	}
	if c.VisibilityTimeoutSecs <= 0 {
		c.VisibilityTimeoutSecs = 30
	}
	if c.MaxDeliveries < 0 {
		c.MaxDeliveries = 0
	}
	return nil
}

// VisibilityTimeout returns the default lease duration for this queue.
func (c Config) VisibilityTimeout() time.Duration {
	return time.Duration(c.VisibilityTimeoutSecs) * time.Second
}

type location uint8

const (
	locNone location = iota
	locReady
	locDelayed
	locInFlight
)

// Message is a single queued message. Exported fields are persisted; lease
// state is runtime-only and intentionally does not survive a restart (a
// restart voids all leases, which yields at-least-once delivery).
type Message struct {
	ID            uint64          `json:"id"`
	Seq           uint64          `json:"seq"`
	Priority      int64           `json:"priority"`
	Body          json.RawMessage `json:"body"`
	EnqueuedAt    time.Time       `json:"enqueued_at"`
	VisibleAt     time.Time       `json:"visible_at"`
	DeliveryCount int             `json:"delivery_count"`

	loc         location
	idx         int
	leaseToken  string
	leaseExpiry time.Time
}

// Delivery is a message handed to a consumer together with its lease.
type Delivery struct {
	Message     Message   `json:"message"`
	LeaseToken  string    `json:"lease_token"`
	LeaseExpiry time.Time `json:"lease_expiry"`
}

// Stats is a point-in-time snapshot of queue counters.
type Stats struct {
	Ready             int    `json:"ready"`
	Delayed           int    `json:"delayed"`
	InFlight          int    `json:"in_flight"`
	TotalEnqueued     uint64 `json:"total_enqueued"`
	TotalDequeued     uint64 `json:"total_dequeued"`
	TotalAcked        uint64 `json:"total_acked"`
	TotalNacked       uint64 `json:"total_nacked"`
	TotalExpired      uint64 `json:"total_expired"`
	TotalDeadLettered uint64 `json:"total_dead_lettered"`
}

// msgHeap is a heap of messages ordered by an arbitrary comparator. It keeps
// each message's index up to date so heap.Remove works for random removal.
type msgHeap struct {
	items []*Message
	less  func(a, b *Message) bool
}

func (h *msgHeap) Len() int           { return len(h.items) }
func (h *msgHeap) Less(i, j int) bool { return h.less(h.items[i], h.items[j]) }
func (h *msgHeap) Push(x any) {
	m := x.(*Message)
	m.idx = len(h.items)
	h.items = append(h.items, m)
}
func (h *msgHeap) Pop() any {
	n := len(h.items)
	m := h.items[n-1]
	h.items[n-1] = nil
	h.items = h.items[:n-1]
	m.idx = -1
	return m
}
func (h *msgHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].idx = i
	h.items[j].idx = j
}

// Queue is a single in-memory queue. All methods are safe for concurrent use.
type Queue struct {
	mu       sync.Mutex
	cfg      Config
	ready    *msgHeap
	delayed  *msgHeap
	inflight map[uint64]*Message
	byID     map[uint64]*Message
	notify   chan struct{} // closed and replaced to broadcast "new ready message"
	totals   Stats         // only the Total* fields are maintained here
}

// New creates an empty queue. cfg must already be normalized.
func New(cfg Config) *Queue {
	q := &Queue{
		cfg:      cfg,
		inflight: make(map[uint64]*Message),
		byID:     make(map[uint64]*Message),
		notify:   make(chan struct{}),
	}
	lifo := cfg.Ordering == LIFO
	q.ready = &msgHeap{less: func(a, b *Message) bool {
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		if lifo {
			return a.Seq > b.Seq
		}
		return a.Seq < b.Seq
	}}
	q.delayed = &msgHeap{less: func(a, b *Message) bool {
		if !a.VisibleAt.Equal(b.VisibleAt) {
			return a.VisibleAt.Before(b.VisibleAt)
		}
		return a.Seq < b.Seq
	}}
	return q
}

// Restore rebuilds a queue from snapshotted state. Messages that were in
// flight at snapshot time come back as immediately visible (their leases died
// with the process).
func Restore(cfg Config, msgs []Message, totals Stats) *Queue {
	q := New(cfg)
	now := time.Now()
	for i := range msgs {
		m := msgs[i]
		q.place(&m, now)
	}
	q.totals = totals
	return q
}

// Config returns the queue's configuration.
func (q *Queue) Config() Config {
	return q.cfg
}

// WaitChan returns a channel that is closed the next time a message becomes
// ready. Callers must fetch the channel *before* attempting a dequeue to
// avoid missed wakeups.
func (q *Queue) WaitChan() <-chan struct{} {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.notify
}

func (q *Queue) broadcastLocked() {
	close(q.notify)
	q.notify = make(chan struct{})
}

// Wake releases all long-poll waiters immediately (used on queue deletion so
// parked consumers re-check and observe the queue is gone).
func (q *Queue) Wake() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.broadcastLocked()
}

// place inserts m into ready or delayed depending on its visibility.
// Caller must hold q.mu (or have exclusive access during construction).
func (q *Queue) place(m *Message, now time.Time) {
	q.byID[m.ID] = m
	if m.VisibleAt.After(now) {
		m.loc = locDelayed
		heap.Push(q.delayed, m)
	} else {
		m.loc = locReady
		heap.Push(q.ready, m)
		q.broadcastLocked()
	}
}

// promote moves due delayed messages into the ready heap. Caller holds q.mu.
func (q *Queue) promote(now time.Time) {
	promoted := false
	for q.delayed.Len() > 0 {
		m := q.delayed.items[0]
		if m.VisibleAt.After(now) {
			break
		}
		heap.Pop(q.delayed)
		m.loc = locReady
		heap.Push(q.ready, m)
		promoted = true
	}
	if promoted {
		q.broadcastLocked()
	}
}

// Enqueue inserts a fully-formed message (ID, Seq, VisibleAt set by caller).
func (q *Queue) Enqueue(m *Message) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.totals.TotalEnqueued++
	q.place(m, time.Now())
}

// Dequeue pops the highest-ordered ready message and puts it in flight under
// a lease of the given duration. Returns false if nothing is ready.
func (q *Queue) Dequeue(visTimeout time.Duration) (Delivery, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	q.promote(now)
	if q.ready.Len() == 0 {
		return Delivery{}, false
	}
	m := heap.Pop(q.ready).(*Message)
	m.loc = locInFlight
	m.DeliveryCount++
	m.leaseToken = newToken()
	m.leaseExpiry = now.Add(visTimeout)
	q.inflight[m.ID] = m
	q.totals.TotalDequeued++
	c := *m
	c.leaseToken = ""
	return Delivery{Message: c, LeaseToken: m.leaseToken, LeaseExpiry: m.leaseExpiry}, true
}

// Ack permanently removes an in-flight message.
func (q *Queue) Ack(id uint64, token string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	m, ok := q.inflight[id]
	if !ok {
		return ErrNotFound
	}
	if m.leaseToken != token {
		return ErrBadToken
	}
	delete(q.inflight, id)
	delete(q.byID, id)
	m.loc = locNone
	q.totals.TotalAcked++
	return nil
}

// Nack returns an in-flight message to the queue, visible again at visibleAt.
// If the message has exhausted MaxDeliveries it is removed instead and
// returned as dead, for the caller to route to a dead-letter queue.
func (q *Queue) Nack(id uint64, token string, visibleAt time.Time) (dead *Message, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	m, ok := q.inflight[id]
	if !ok {
		return nil, ErrNotFound
	}
	if m.leaseToken != token {
		return nil, ErrBadToken
	}
	delete(q.inflight, id)
	m.leaseToken = ""
	m.leaseExpiry = time.Time{}
	q.totals.TotalNacked++
	if q.cfg.MaxDeliveries > 0 && m.DeliveryCount >= q.cfg.MaxDeliveries {
		delete(q.byID, id)
		m.loc = locNone
		q.totals.TotalDeadLettered++
		return m, nil
	}
	m.VisibleAt = visibleAt
	q.place(m, time.Now())
	return nil, nil
}

// Tick promotes due delayed messages and expires stale leases. Expired
// messages return to the queue, except those that exhausted MaxDeliveries,
// which are removed and returned for dead-letter routing.
func (q *Queue) Tick(now time.Time) (dead []*Message) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.promote(now)
	requeued := false
	for id, m := range q.inflight {
		if m.leaseExpiry.After(now) {
			continue
		}
		delete(q.inflight, id)
		m.leaseToken = ""
		m.leaseExpiry = time.Time{}
		q.totals.TotalExpired++
		if q.cfg.MaxDeliveries > 0 && m.DeliveryCount >= q.cfg.MaxDeliveries {
			delete(q.byID, id)
			m.loc = locNone
			q.totals.TotalDeadLettered++
			dead = append(dead, m)
			continue
		}
		m.loc = locReady
		heap.Push(q.ready, m)
		requeued = true
	}
	if requeued {
		q.broadcastLocked()
	}
	return dead
}

// IncrementDelivery is used during WAL replay: a persisted dequeue record
// means the message was delivered once; the lease itself did not survive.
func (q *Queue) IncrementDelivery(id uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if m := q.byID[id]; m != nil {
		m.DeliveryCount++
		q.totals.TotalDequeued++
	}
}

// Remove deletes a message wherever it currently lives (WAL replay of ack).
func (q *Queue) Remove(id uint64) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	m := q.byID[id]
	if m == nil {
		return false
	}
	q.removeLocked(m)
	q.totals.TotalAcked++
	return true
}

func (q *Queue) removeLocked(m *Message) {
	switch m.loc {
	case locReady:
		heap.Remove(q.ready, m.idx)
	case locDelayed:
		heap.Remove(q.delayed, m.idx)
	case locInFlight:
		delete(q.inflight, m.ID)
	}
	m.loc = locNone
	delete(q.byID, m.ID)
}

// Requeue makes a message visible at the given time regardless of where it
// currently lives (WAL replay of nack).
func (q *Queue) Requeue(id uint64, visibleAt time.Time) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	m := q.byID[id]
	if m == nil {
		return false
	}
	switch m.loc {
	case locReady:
		heap.Remove(q.ready, m.idx)
	case locDelayed:
		heap.Remove(q.delayed, m.idx)
	case locInFlight:
		delete(q.inflight, m.ID)
	}
	m.leaseToken = ""
	m.leaseExpiry = time.Time{}
	m.VisibleAt = visibleAt
	q.totals.TotalNacked++
	q.place(m, time.Now())
	return true
}

// Peek returns copies of the next messages that would be delivered, in
// delivery order, without leasing them.
func (q *Queue) Peek(limit int) []Message {
	q.mu.Lock()
	defer q.mu.Unlock()
	items := make([]*Message, len(q.ready.items))
	copy(items, q.ready.items)
	sort.Slice(items, func(i, j int) bool { return q.ready.less(items[i], items[j]) })
	if limit <= 0 || limit > len(items) {
		limit = len(items)
	}
	out := make([]Message, 0, limit)
	for _, m := range items[:limit] {
		c := *m
		c.leaseToken = ""
		out = append(out, c)
	}
	return out
}

// Stats returns current counters.
func (q *Queue) Stats() Stats {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.totals
	s.Ready = q.ready.Len()
	s.Delayed = q.delayed.Len()
	s.InFlight = len(q.inflight)
	return s
}

// SnapshotState returns a consistent copy of the queue's full contents for
// checkpointing. Lease state is deliberately excluded.
func (q *Queue) SnapshotState() (Config, []Message, Stats) {
	q.mu.Lock()
	defer q.mu.Unlock()
	msgs := make([]Message, 0, len(q.byID))
	appendCopy := func(m *Message) {
		c := *m
		c.leaseToken = ""
		c.leaseExpiry = time.Time{}
		msgs = append(msgs, c)
	}
	for _, m := range q.ready.items {
		appendCopy(m)
	}
	for _, m := range q.delayed.items {
		appendCopy(m)
	}
	for _, m := range q.inflight {
		appendCopy(m)
	}
	s := q.totals
	s.Ready = q.ready.Len()
	s.Delayed = q.delayed.Len()
	s.InFlight = len(q.inflight)
	return q.cfg, msgs, s
}

func newToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand failure is unrecoverable
	}
	return hex.EncodeToString(b[:])
}
