// Package broker ties the in-memory queue cores to the WAL to provide a
// durable, concurrent, multi-queue message broker.
//
// Consistency model: every mutating operation appends a WAL record (fsynced
// via group commit) and applies the change in memory while holding a shared
// operation lock (opMu.RLock). Checkpointing takes opMu exclusively, which
// guarantees the captured memory state corresponds exactly to the WAL
// position at that instant — so recovery (snapshot + replay of records with
// LSN > snapshot LSN) is exact, with no double- or missed application.
package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"qmax/internal/queue"
	"qmax/internal/wal"
)

var (
	ErrQueueNotFound = errors.New("queue not found")
	ErrQueueExists   = errors.New("queue already exists with a different configuration")
)

// DLQSuffix is appended to a queue's name to form its dead-letter queue.
const DLQSuffix = ".dlq"

// Options configures a Broker.
type Options struct {
	Dir             string
	SegmentMaxBytes int64         // WAL segment rotation size (default 8 MiB)
	CheckpointBytes int64         // checkpoint when total WAL size exceeds this (default 32 MiB)
	TickInterval    time.Duration // delay-promotion / lease-expiry granularity (default 100ms)
	// NoFsync trades durability for throughput: writes are flushed to the OS
	// per append but fsynced only on segment rotation, checkpoint and close.
	// Survives process crashes; can lose the newest records on power loss.
	NoFsync bool
}

func (o *Options) defaults() {
	if o.SegmentMaxBytes <= 0 {
		o.SegmentMaxBytes = 8 << 20
	}
	if o.CheckpointBytes <= 0 {
		o.CheckpointBytes = 32 << 20
	}
	if o.TickInterval <= 0 {
		o.TickInterval = 100 * time.Millisecond
	}
}

// QueueInfo bundles a queue's config with its live stats.
type QueueInfo struct {
	Config queue.Config `json:"config"`
	Stats  queue.Stats  `json:"stats"`
}

// Broker is a durable multi-queue broker. Safe for concurrent use.
type Broker struct {
	opts Options

	// opMu: mutating ops hold RLock around (WAL append + memory apply);
	// Checkpoint holds Lock to get a consistent WAL/memory cut.
	opMu sync.RWMutex

	mu     sync.RWMutex // guards queues map
	queues map[string]*queue.Queue

	w      *wal.WAL
	lastID atomic.Uint64 // high-water mark for message IDs/seqs

	checkpointing atomic.Bool
	stopTick      chan struct{}
	tickDone      chan struct{}
	closeOnce     sync.Once
	closeErr      error
}

// Open recovers state from dir (creating it if needed) and starts the broker.
func Open(opts Options) (*Broker, error) {
	opts.defaults()
	if opts.Dir == "" {
		return nil, errors.New("broker: Dir is required")
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	b := &Broker{
		opts:     opts,
		queues:   make(map[string]*queue.Queue),
		stopTick: make(chan struct{}),
		tickDone: make(chan struct{}),
	}

	snap, err := loadSnapshot(opts.Dir)
	if err != nil {
		return nil, err
	}
	var snapLSN uint64
	if snap != nil {
		snapLSN = snap.LSN
		b.lastID.Store(snap.LastID)
		for _, sq := range snap.Queues {
			b.queues[sq.Config.Name] = queue.Restore(sq.Config, sq.Messages, sq.Stats)
		}
	}

	entries, lastLSN, err := wal.Scan(opts.Dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.LSN <= snapLSN {
			continue
		}
		rec, err := decodeRecord(e.Data)
		if err != nil {
			return nil, fmt.Errorf("broker: corrupt WAL record at LSN %d: %w", e.LSN, err)
		}
		b.applyRecord(rec)
	}

	nextLSN := max(lastLSN, snapLSN) + 1
	w, err := wal.Open(opts.Dir, nextLSN, wal.Options{SegmentMaxBytes: opts.SegmentMaxBytes, NoFsync: opts.NoFsync})
	if err != nil {
		return nil, err
	}
	b.w = w

	go b.tickLoop()
	return b, nil
}

// applyRecord folds one WAL record into memory state (recovery path only).
func (b *Broker) applyRecord(rec record) {
	switch rec.Type {
	case recCreateQueue:
		if rec.Config == nil {
			return
		}
		if _, ok := b.queues[rec.Config.Name]; !ok {
			b.queues[rec.Config.Name] = queue.New(*rec.Config)
		}
	case recDeleteQueue:
		delete(b.queues, rec.Queue)
	case recEnqueue:
		q, ok := b.queues[rec.Queue]
		if !ok || rec.Msg == nil {
			return
		}
		m := *rec.Msg
		q.Enqueue(&m)
		b.bumpID(m.ID)
		b.bumpID(m.Seq)
	case recDequeue:
		if q, ok := b.queues[rec.Queue]; ok {
			q.IncrementDelivery(rec.ID)
		}
	case recAck:
		if q, ok := b.queues[rec.Queue]; ok {
			q.Remove(rec.ID)
		}
	case recNack:
		if q, ok := b.queues[rec.Queue]; ok && rec.VisibleAt != nil {
			q.Requeue(rec.ID, *rec.VisibleAt)
		}
	}
}

func (b *Broker) bumpID(v uint64) {
	for {
		cur := b.lastID.Load()
		if v <= cur || b.lastID.CompareAndSwap(cur, v) {
			return
		}
	}
}

func (b *Broker) append(rec record) error {
	data, err := encodeRecord(rec)
	if err != nil {
		return err
	}
	_, err = b.w.Append(data)
	return err
}

func (b *Broker) getQueue(name string) (*queue.Queue, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	q, ok := b.queues[name]
	if !ok {
		return nil, ErrQueueNotFound
	}
	return q, nil
}

// CreateQueue creates a queue. Creating an existing queue with an identical
// config is a no-op (idempotent); with a different config it fails.
func (b *Broker) CreateQueue(cfg queue.Config) (queue.Config, bool, error) {
	if err := cfg.Normalize(); err != nil {
		return cfg, false, err
	}
	b.opMu.RLock()
	defer b.opMu.RUnlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	if existing, ok := b.queues[cfg.Name]; ok {
		if existing.Config() == cfg {
			return cfg, false, nil
		}
		return cfg, false, ErrQueueExists
	}
	if err := b.append(record{Type: recCreateQueue, Config: &cfg}); err != nil {
		return cfg, false, err
	}
	b.queues[cfg.Name] = queue.New(cfg)
	return cfg, true, nil
}

// DeleteQueue removes a queue and all of its messages.
func (b *Broker) DeleteQueue(name string) error {
	b.opMu.RLock()
	defer b.opMu.RUnlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	q, ok := b.queues[name]
	if !ok {
		return ErrQueueNotFound
	}
	if err := b.append(record{Type: recDeleteQueue, Queue: name}); err != nil {
		return err
	}
	delete(b.queues, name)
	q.Wake() // release long-pollers so they observe the deletion
	return nil
}

// Enqueue durably adds a message and returns it (with its assigned ID).
// The call returns only after the message is fsynced to the WAL.
func (b *Broker) Enqueue(qname string, body json.RawMessage, priority int64, delay time.Duration) (queue.Message, error) {
	q, err := b.getQueue(qname)
	if err != nil {
		return queue.Message{}, err
	}
	b.opMu.RLock()
	defer b.opMu.RUnlock()
	id := b.lastID.Add(1)
	now := time.Now()
	if delay < 0 {
		delay = 0
	}
	m := queue.Message{
		ID:         id,
		Seq:        id,
		Priority:   priority,
		Body:       body,
		EnqueuedAt: now,
		VisibleAt:  now.Add(delay),
	}
	if err := b.append(record{Type: recEnqueue, Queue: qname, Msg: &m}); err != nil {
		return queue.Message{}, err
	}
	mm := m
	q.Enqueue(&mm)
	return m, nil
}

// Dequeue leases up to max messages. If none are ready it long-polls up to
// wait (0 = non-blocking). visTimeout of 0 uses the queue's default.
func (b *Broker) Dequeue(ctx context.Context, qname string, max int, wait, visTimeout time.Duration) ([]queue.Delivery, error) {
	if max <= 0 {
		max = 1
	}
	deadline := time.Now().Add(wait)
	for {
		q, err := b.getQueue(qname)
		if err != nil {
			return nil, err
		}
		vt := visTimeout
		if vt <= 0 {
			vt = q.Config().VisibilityTimeout()
		}
		// Grab the wait channel before trying, to avoid a missed wakeup
		// between "queue is empty" and "start waiting".
		ch := q.WaitChan()

		var out []queue.Delivery
		for len(out) < max {
			d, ok, err := b.tryDequeue(qname, q, vt)
			if err != nil {
				return nil, err
			}
			if !ok {
				break
			}
			out = append(out, d)
		}
		if len(out) > 0 || wait <= 0 {
			return out, nil
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, nil
		}
		timer := time.NewTimer(remaining)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
			return nil, nil
		case <-ch:
			timer.Stop()
		}
	}
}

func (b *Broker) tryDequeue(qname string, q *queue.Queue, visTimeout time.Duration) (queue.Delivery, bool, error) {
	b.opMu.RLock()
	defer b.opMu.RUnlock()
	d, ok := q.Dequeue(visTimeout)
	if !ok {
		return queue.Delivery{}, false, nil
	}
	if err := b.append(record{Type: recDequeue, Queue: qname, ID: d.Message.ID}); err != nil {
		// The message stays leased in memory; its lease will expire and it
		// will be redelivered, which is safe under at-least-once semantics.
		return queue.Delivery{}, false, err
	}
	return d, true, nil
}

// Ack durably removes a delivered message. Only valid with a live lease.
func (b *Broker) Ack(qname string, id uint64, token string) error {
	q, err := b.getQueue(qname)
	if err != nil {
		return err
	}
	b.opMu.RLock()
	defer b.opMu.RUnlock()
	if err := q.Ack(id, token); err != nil {
		return err
	}
	return b.append(record{Type: recAck, Queue: qname, ID: id})
}

// Nack returns a message to the queue after delay. A message that exhausted
// its MaxDeliveries budget is moved to the dead-letter queue instead.
func (b *Broker) Nack(qname string, id uint64, token string, delay time.Duration) error {
	q, err := b.getQueue(qname)
	if err != nil {
		return err
	}
	b.opMu.RLock()
	defer b.opMu.RUnlock()
	if delay < 0 {
		delay = 0
	}
	visibleAt := time.Now().Add(delay)
	dead, err := q.Nack(id, token, visibleAt)
	if err != nil {
		return err
	}
	if dead == nil {
		return b.append(record{Type: recNack, Queue: qname, ID: id, VisibleAt: &visibleAt})
	}
	// Dead-letter: in the WAL this is an ack on the source queue plus an
	// enqueue on the DLQ, which replays deterministically.
	if err := b.append(record{Type: recAck, Queue: qname, ID: id}); err != nil {
		return err
	}
	return b.deadLetterLocked(qname, dead)
}

// deadLetterLocked routes a dead message to "<qname>.dlq", creating the DLQ
// on first use. Caller must hold opMu.RLock.
func (b *Broker) deadLetterLocked(qname string, m *queue.Message) error {
	dlqName := qname + DLQSuffix
	b.mu.Lock()
	dlq, ok := b.queues[dlqName]
	if !ok {
		cfg := queue.Config{Name: dlqName, Ordering: queue.FIFO}
		if err := cfg.Normalize(); err != nil {
			b.mu.Unlock()
			return err
		}
		if err := b.append(record{Type: recCreateQueue, Config: &cfg}); err != nil {
			b.mu.Unlock()
			return err
		}
		dlq = queue.New(cfg)
		b.queues[dlqName] = dlq
	}
	b.mu.Unlock()

	m2 := *m
	m2.Seq = b.lastID.Add(1)
	m2.VisibleAt = time.Now()
	if err := b.append(record{Type: recEnqueue, Queue: dlqName, Msg: &m2}); err != nil {
		return err
	}
	dlq.Enqueue(&m2)
	return nil
}

// Peek returns upcoming messages without leasing them.
func (b *Broker) Peek(qname string, limit int) ([]queue.Message, error) {
	q, err := b.getQueue(qname)
	if err != nil {
		return nil, err
	}
	return q.Peek(limit), nil
}

// Queue returns config and stats for one queue.
func (b *Broker) Queue(name string) (QueueInfo, error) {
	q, err := b.getQueue(name)
	if err != nil {
		return QueueInfo{}, err
	}
	return QueueInfo{Config: q.Config(), Stats: q.Stats()}, nil
}

// List returns all queues sorted by name.
func (b *Broker) List() []QueueInfo {
	b.mu.RLock()
	infos := make([]QueueInfo, 0, len(b.queues))
	for _, q := range b.queues {
		infos = append(infos, QueueInfo{Config: q.Config(), Stats: q.Stats()})
	}
	b.mu.RUnlock()
	sort.Slice(infos, func(i, j int) bool { return infos[i].Config.Name < infos[j].Config.Name })
	return infos
}

func (b *Broker) tickLoop() {
	defer close(b.tickDone)
	ticker := time.NewTicker(b.opts.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-b.stopTick:
			return
		case <-ticker.C:
		}
		b.tick(time.Now())
		b.maybeCheckpoint()
	}
}

func (b *Broker) tick(now time.Time) {
	b.mu.RLock()
	names := make([]string, 0, len(b.queues))
	qs := make([]*queue.Queue, 0, len(b.queues))
	for name, q := range b.queues {
		names = append(names, name)
		qs = append(qs, q)
	}
	b.mu.RUnlock()

	for i, q := range qs {
		b.opMu.RLock()
		// Promotions and lease-expiry requeues need no WAL records: replay
		// derives visibility from VisibleAt, and a restart voids leases
		// anyway. Only dead-letter moves must be persisted.
		dead := q.Tick(now)
		for _, m := range dead {
			err := b.append(record{Type: recAck, Queue: names[i], ID: m.ID})
			if err == nil {
				err = b.deadLetterLocked(names[i], m)
			}
			if err != nil {
				// The message is out of memory but not durably moved; after
				// a restart it simply reappears in the source queue.
				fmt.Fprintf(os.Stderr, "qmax: dead-letter of message %d from %q failed: %v\n", m.ID, names[i], err)
			}
		}
		b.opMu.RUnlock()
	}
}

func (b *Broker) maybeCheckpoint() {
	if b.w.TotalSize() < b.opts.CheckpointBytes {
		return
	}
	if !b.checkpointing.CompareAndSwap(false, true) {
		return
	}
	defer b.checkpointing.Store(false)
	if err := b.Checkpoint(); err != nil {
		fmt.Fprintf(os.Stderr, "qmax: checkpoint failed: %v\n", err)
	}
}

// Checkpoint writes a snapshot of the full broker state and prunes WAL
// segments it covers. Ops are paused only while capturing the in-memory
// state, not during the disk write.
func (b *Broker) Checkpoint() error {
	b.opMu.Lock()
	st := &snapshotState{
		LSN:    b.w.LastLSN(),
		LastID: b.lastID.Load(),
	}
	b.mu.RLock()
	for _, q := range b.queues {
		cfg, msgs, stats := q.SnapshotState()
		st.Queues = append(st.Queues, snapQueue{Config: cfg, Messages: msgs, Stats: stats})
	}
	b.mu.RUnlock()
	b.opMu.Unlock()

	if err := saveSnapshot(b.opts.Dir, st); err != nil {
		return err
	}
	return b.w.DeleteUpTo(st.LSN)
}

// Close stops background work, writes a final checkpoint and closes the WAL.
func (b *Broker) Close() error {
	b.closeOnce.Do(func() {
		close(b.stopTick)
		<-b.tickDone
		if err := b.Checkpoint(); err != nil {
			b.closeErr = err
		}
		if err := b.w.Close(); err != nil && b.closeErr == nil {
			b.closeErr = err
		}
	})
	return b.closeErr
}
