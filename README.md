# QMax — a Frankenstein queue

QMax is a durable, concurrent HTTP message queue where **FIFO/LIFO, priority
and delay compose instead of being separate modes**: you can have a delayed
priority LIFO queue, a priority FIFO queue, or any other combination. It is a
single Go binary with **zero runtime dependencies** — storage is a custom
write-ahead log + snapshot engine built from scratch (no database, no
embedded KV store), and it ships with a live web dashboard and a demo job
system.

```
┌──────────┐   HTTP    ┌──────────────────────────────────────────┐
│ producers │ ───────▶ │  QMax broker                             │
└──────────┘           │  ┌────────────┐   ┌────────────────────┐ │
┌──────────┐  long-poll │  │ queue cores │  │ storage engine     │ │
│ consumers │ ◀──────── │  │ (heaps +    │  │ WAL (group commit) │ │
└──────────┘   lease/ack│  │  leases)    │  │ + snapshots + CRC  │ │
┌──────────┐           │  └────────────┘   └────────────────────┘ │
│ dashboard │ ◀──────── │  embedded web UI                        │
└──────────┘           └──────────────────────────────────────────┘
```

## Quick start

```bash
make run          # broker + dashboard on http://localhost:8080
make demo         # in a second terminal: producers + workers + poison pills
```

Open http://localhost:8080 and watch orders flow: priorities jump the line,
delayed messages appear on schedule, failed deliveries retry, and poison
messages land in `orders.dlq`. Then `kill -9` the broker mid-run and `make
run` again — nothing acknowledged is lost.

![QMax dashboard](docs/dashboard.png)

### Accessing the dashboard

The broker serves the dashboard itself — there is nothing extra to install
or run. Start the broker and open **http://localhost:8080** in a browser
(if you changed the port with `-addr`, use that port instead). From there
you can watch live queue depths, rates and sparklines, peek at messages
without leasing them, and enqueue/dequeue/ack interactively.

No `make`? `go run ./cmd/qmax` and `go run ./cmd/demo` work directly.

## Design lineage

QMax is written in Go (same language as [Artie Transfer](https://github.com/artie-labs/transfer))
and is deliberately assembled from the primitives that power CDC replication:

- The storage engine is a Postgres-style **write-ahead log with LSNs**;
  recovery follows the Debezium model — take a snapshot, then stream/replay
  every record above the snapshot's LSN.
- Producers are acknowledged only after their record is fsynced, the same
  discipline as committing a Kafka offset only after the destination write
  succeeds: both yield at-least-once delivery with idempotent replay.
- The Pub/Sub evolution path (retention + durable consumer-group cursors,
  below) is exactly Kafka's consumption model.

## The unified queue model

Every message carries three ordering ingredients:

| Ingredient  | Meaning                                                        |
|-------------|----------------------------------------------------------------|
| `visible_at`| the message is invisible until this instant (**delay**)        |
| `priority`  | higher delivers first (**priority**)                           |
| `seq`       | globally monotonic sequence number (**FIFO/LIFO tiebreak**)    |

Delivery order among *visible* messages is `priority DESC, seq ASC` (FIFO) or
`priority DESC, seq DESC` (LIFO). Delay is just a visibility gate in front of
that ordering. All the "frankenstein" combinations fall out of one comparator
instead of special-cased modes.

Internally each queue is two binary heaps and a map:

- **ready heap** ordered by the comparator above — O(log n) enqueue/dequeue,
- **delayed heap** ordered by `visible_at` — due messages are promoted to
  ready by the next dequeue or the 100ms background tick,
- **in-flight map** of leased messages with their visibility deadlines.

### Delivery semantics: leases (at-least-once)

Dequeue does not delete: it **leases**. The consumer gets the message plus a
`lease_token` and must ack within the visibility timeout, or the message
returns to the queue (with `delivery_count` incremented) and is redelivered.
A stale token can no longer ack — this closes the classic race where a slow
consumer acks a message that was already redelivered to someone else. After
`max_deliveries` failed attempts a message moves to `<queue>.dlq`
automatically.

## Durability (built from scratch, as required)

Storage is not delegated to anything: QMax owns a segmented, checksummed,
append-only **write-ahead log** plus periodic **snapshots**.

**WAL.** Every mutation (create/delete queue, enqueue, dequeue, ack, nack) is
serialized as a record and appended before the operation is acknowledged:

```
frame: | length u32 | crc32 u32 | lsn u64 | payload |
```

- The CRC covers `lsn + payload`; the LSN is strictly monotonic.
- A **torn write** (crash mid-append) fails the length/CRC check on recovery
  and is dropped — safe, because a torn record was never acknowledged.
- **Group commit**: concurrent appends batch behind a single `fsync`, issued
  outside the lock so new appends keep accumulating while the disk works.
  Every producer still only gets its HTTP 200 *after* its record is on disk.
- The log rotates into 8 MiB segments.

**Snapshots.** When the WAL exceeds a threshold (or on graceful shutdown),
the broker freezes a consistent cut of all queues, writes it to
`snapshot.db.tmp`, fsyncs, atomically renames, then deletes fully-covered WAL
segments. The snapshot records the LSN it covers; recovery loads the snapshot
and replays only records with a higher LSN. A crash at *any* point of a
checkpoint is safe: the rename is atomic and replay-by-LSN is idempotent.

**Recovery** = load snapshot → replay WAL tail → rebuild heaps. In-flight
leases don't survive (by design): those messages come back as immediately
visible, preserving at-least-once. Delivery counts *do* survive, because
dequeues are logged — so a poison message keeps marching toward the DLQ
across restarts.

**Consistency cut.** Mutating ops hold a shared lock around (WAL append +
memory apply); checkpointing takes it exclusively. The snapshot therefore
corresponds *exactly* to a WAL position — no record is double-applied or
missed on recovery.

This is verified by `TestCrashDurability`, which floods a child process with
enqueues, `SIGKILL`s it mid-write (with tiny segments so the crash lands
during rotations and checkpoints too), recovers the directory, and asserts
every acknowledged message survived. Run it with `make test`.

## Concurrency

- Any number of producers and consumers can operate simultaneously; a message
  is never delivered to two consumers within a lease.
- Long-polling (`wait_secs`) parks consumers on a per-queue wakeup channel;
  enqueues and delayed-message promotions wake them immediately — no busy
  polling.
- The whole suite runs under `go test -race`, including a mixed-ops stress
  test (parallel enqueue/dequeue/ack/nack/lease-expiry) and an 8×8
  producer/consumer drain test asserting zero loss and zero double-acks.

## HTTP API

| Method & path                       | Body / params                                            | Effect |
|-------------------------------------|----------------------------------------------------------|--------|
| `POST /api/queues`                  | `{name, ordering: fifo\|lifo, visibility_timeout_secs, max_deliveries}` | create queue (idempotent) |
| `GET /api/queues`                   | —                                                        | list queues + stats |
| `GET /api/queues/{q}`               | —                                                        | one queue's config + stats |
| `DELETE /api/queues/{q}`            | —                                                        | delete queue |
| `POST /api/queues/{q}/messages`     | `{body, priority, delay_secs}` or `{messages: [...]}`    | enqueue (durable on return) |
| `POST /api/queues/{q}/dequeue`      | `{max_messages, wait_secs, visibility_timeout_secs}`     | lease messages (long-poll) |
| `POST /api/queues/{q}/ack`          | `{id, lease_token}`                                      | delete delivered message |
| `POST /api/queues/{q}/nack`         | `{id, lease_token, delay_secs}`                          | retry later (or DLQ) |
| `GET /api/queues/{q}/peek?limit=n`  | —                                                        | inspect without leasing |

Example — a delayed, priority LIFO queue:

```bash
curl -X POST localhost:8080/api/queues -d '{"name":"tasks","ordering":"lifo"}'
curl -X POST localhost:8080/api/queues/tasks/messages \
     -d '{"body":{"job":"urgent"},"priority":9,"delay_secs":10}'
curl -X POST localhost:8080/api/queues/tasks/dequeue -d '{"wait_secs":15}'
# ... then ack with the returned id + lease_token
```

## The demo application

`cmd/demo` is a small job system over the HTTP API: producers enqueue orders
with weighted priorities (normal/express/CRITICAL), ~15% scheduled with a
delay, and ~2% "poison". A pool of workers long-polls, occasionally fails
(nack with retry backoff), and poison orders exhaust `max_deliveries=3` and
land in `orders.dlq`. A second, LIFO queue handles "alerts" — newest first.
The dashboard (served by the broker itself, vanilla JS, no CDN) shows live
depths, rates, sparklines, peeking, and interactive enqueue/dequeue/ack.

## Benchmarks

Apple M4, `go test -bench . -cpu=8` (parallel producers, ~60-byte bodies):

| Scenario                                | Throughput |
|-----------------------------------------|------------|
| Durable enqueue (fsync every append)    | ~830 msg/s (macOS `F_FULLFSYNC` ≈ 1.2 ms; group commit batches concurrent producers behind each flush) |
| Enqueue with `--no-fsync` (flush to OS) | ~157,000 msg/s |
| Full enqueue→dequeue→ack round trip     | ~280 msg/s strict (3 WAL records per message) |

Strict mode is disk-bound by definition — that is the price of "an HTTP 200
means it is on stable storage". On Linux (`fdatasync` ≈ 50–500 µs) strict
throughput is roughly an order of magnitude higher. `--no-fsync` keeps
crash-safety against *process* death (every append is flushed to the OS
before acknowledgment) but can lose the newest records on power loss.

## Testing

```bash
make test    # full suite with -race: ordering matrix, WAL corruption/torn
             # tails, recovery, checkpointing, DLQ, long-poll, stress,
             # SIGKILL crash-durability
make bench   # throughput benchmarks
```

~75% statement coverage; `go vet`, `staticcheck` and `gofmt` clean (enforced
in CI). Notable hardening details: a failed fsync permanently poisons the WAL
rather than trusting a later retry (the PostgreSQL "fsyncgate" lesson), and
deleting a queue wakes its parked long-pollers immediately.

## Additional questions

Answers to the assignment's four questions (replay, Pub/Sub refactor, future
features, and why pick this over SQS/RabbitMQ/Pulsar) live in
**[ANSWERS.md](ANSWERS.md)**.

## Repository layout

```
cmd/qmax/        server binary
cmd/demo/        demo job system (producers, workers, poison pills)
internal/queue/  in-memory queue core: heaps, leases, ordering model
internal/wal/    write-ahead log: segments, CRC framing, group commit
internal/broker/ durability + concurrency glue: records, snapshots, recovery
internal/api/    HTTP handlers + embedded dashboard (internal/api/web)
```
