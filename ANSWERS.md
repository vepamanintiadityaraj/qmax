# Additional questions

These are the answers to the four questions from the assignment. All of them
refer to the actual implementation in this repo, not a hypothetical design.

## 1. How do you handle replay messages?

There are two kinds of replay, and QMax handles both.

The first kind is redelivery of messages that were never acknowledged. QMax
gives out messages on a lease, not a delete. When a consumer dequeues, it
gets the message plus a lease token, and it has to ack within the visibility
timeout. If it crashes or just goes quiet, the lease expires and the message
goes back into the queue with its delivery count bumped up. A consumer can
also nack to ask for a retry right away or after a delay. This means delivery
is at least once, so the same message can show up twice. The message id stays
the same across every redelivery, so consumers that care can dedupe on it.
The stale lease token also closes a classic race: if a slow consumer tries to
ack a message that already expired and got handed to someone else, that ack
is rejected instead of silently deleting someone else's work.

Replay cannot go on forever. After a message fails max_deliveries times it is
moved to a dead letter queue (orders.dlq in the demo). Replaying the DLQ is
simple: dequeue from it and enqueue back into the source queue.

The second kind is historical replay, meaning "give me everything again from
some point in the past". The building blocks for that already exist. Every
enqueue is written to the write-ahead log with a monotonic sequence number,
so the log is a complete ordered history. To offer real replay I would keep
acked messages around for a retention window instead of compacting them away,
and add a cursor API so a consumer can say "start me from sequence N". That
is the same machinery as the Pub/Sub answer below.

## 2. How would you refactor your queue into a Pub/Sub?

The storage layer barely changes. What changes is what "consuming" means.

Right now the queue deletes a message once it is acked, so exactly one
consumer gets each message. Pub/Sub means every subscriber gets every
message, and they each track their own progress. The refactor has three
parts:

1. Retention instead of deletion. Messages stay in the log for a time or
   size window. Ack no longer removes data, it just records progress.
2. Consumer groups as cursors. A subscription becomes a pair of (topic,
   group) with a durable cursor that stores the last sequence number the
   group acked. That cursor is a few bytes and gets persisted through the
   same write-ahead log everything else uses. Independent groups each
   receive the full stream, while workers inside one group split it between
   them. This is the same model Kafka uses. The existing lease mechanism
   still handles redelivery inside a group.
3. Fan-out delivery. The per-queue wakeup channel that long-pollers park on
   already broadcasts to everyone waiting, so notifying many subscribers is
   mostly done. Dequeue changes from "pop from the heap" to "read forward
   from your cursor".

One honest caveat: priority and LIFO ordering fight with cursors, because a
cursor wants a stable log order to walk through. That tension is the real
reason queues and pub/sub logs are usually separate systems. My plan would be
to let each topic pick a mode: ordered queue semantics, or log-order pub/sub.

## 3. If you had more time, what other features would you add?

Roughly in the order I would build them:

- Replication. This is the big one. A single node can be durable but it
  cannot be highly available. I would replicate the write-ahead log to
  followers with Raft or chain replication and only ack once a quorum has
  the record.
- Idempotent producing. Let producers attach an idempotency key to an
  enqueue so a retried HTTP request does not create a duplicate message.
- Cheaper acks. Today every operation is fsynced before it returns. Acks do
  not strictly need that, because losing an ack just causes a redelivery,
  which at-least-once already allows. Making only enqueues strict would
  roughly triple round-trip throughput without weakening the loss guarantee.
- Observability. A Prometheus metrics endpoint, structured logs, and traces.
  The dashboard is great for a demo but production wants alerting.
- Operational tooling. A DLQ redrive endpoint, message TTLs, per-queue rate
  limits, queue purge, authentication, and a gRPC interface with streaming
  consumers.
- A binary WAL format. Records are JSON today, which is easy to debug but
  about twice as large and slower to encode than a fixed binary layout.
- A lease-expiry heap. Expired leases are currently found by scanning the
  in-flight map on a timer, which is fine for thousands of leases but not
  for hundreds of thousands.

## 4. Why would users choose your queue over incumbents like Amazon SQS, RabbitMQ or Apache Pulsar?

- It has semantics the incumbents do not. None of them compose delay,
  priority, and FIFO/LIFO freely. SQS FIFO has no priorities and caps delay
  at 15 minutes, and standard SQS does not guarantee order at all. RabbitMQ
  has priorities but delay needs a plugin and LIFO does not exist. Pulsar
  has neither LIFO nor priorities. In QMax a delayed priority LIFO queue is
  just a normal queue, because delay, priority, and direction are three
  fields on every message rather than separate product modes.
- Almost nothing to operate. It is one static Go binary of about 10 MB and
  one data directory. There is no Erlang runtime, no ZooKeeper or BookKeeper
  cluster, and no cloud account. Copy it to a box and you have a durable
  queue with a live dashboard.
- Latency and data locality. Talking to a queue on the same host or rack
  takes microseconds to low milliseconds, versus a WAN round trip to SQS.
  Your data also never leaves your hardware.
- You can actually read it. The whole thing is about 2,000 lines of Go. If
  the queue sits on your critical path, being able to audit the entire
  durability story in an afternoon is a real feature, not a nice to have.
- The honest counterpoint: pick SQS if you want infinite managed scale and
  zero servers, RabbitMQ if you need protocol breadth like AMQP and MQTT,
  and Pulsar for multi datacenter log streaming. QMax is for teams that want
  rich queue semantics on a single node without adopting a distributed
  system.
