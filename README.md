# Martinet

Martinet is a webhook delivery system I built to learn the ideas in *Designing Data-Intensive Applications* by building them. The interesting parts are written from scratch: a storage engine, a message queue, a stream processor and a lab for Parquet encodings. Open any of them up, break it and watch what happens.

An app publishes an event like `order.created`, and Martinet delivers it to every URL subscribed to it. If a URL is down, Martinet retries later. If it stays down, the delivery lands in a dead letter queue, where you can inspect it and replay it.

The name is French for the swift, a bird that almost never lands.

![overview](docs/overview.svg)

## What I built to learn

| Piece | The idea it taught me |
|---|---|
| **the services** (Go) | Idempotency, "at-least-once" delivery, and keeping a log as the source of truth |
| **mq** (Go) | How a message queue works inside: leases, delayed retries, a dead letter queue, a journal that survives crashes, and a fair share for every tenant |
| **pouls** (C++) | Stream processing: counting failures in time windows, even when events arrive late |
| **carnet** (C++) | How databases store data: a log-structured merge-tree with a write-ahead log, sorted files, bloom filters and compaction |
| **parquet** (Go) | How analytics files stay small: Parquet's column encodings, benchmarked on Martinet's own data |

The experiments follow one webhook through the system. Each one starts where the last one left off.

## Experiment 0: one webhook, start to finish

Before breaking anything, watch it work.

```bash
martinetctl subscribe -tenant acme -url http://sink:8088/ok
martinetctl publish   -tenant acme -type order.created -data '{"order":7}' -key order-7
martinetctl publish   -tenant acme -type order.created -data '{"order":7}' -key order-7   # duplicate=true
martinetctl event <event_id>      # one attempt, 204
curl -s localhost:8088/stats      # received, duplicates, bad signatures
```

What happened:

1. **ingest** checked the idempotency key. The second publish returned the same event ID instead of creating a new event, so a client can retry safely.
2. ingest appended the event to the `events` log in Kafka. That log is the source of truth: everything after it can be rebuilt by reading it again.
3. **fanout** found every subscription for `order.created` and put one job per URL on **mq**, Martinet's own work queue.
4. **courier** took the job, signed the body (HMAC-SHA256 with a timestamp, so the receiver can reject replays) and POSTed it.
5. courier appended a record of the attempt to the `attempts` log.

Steps 3 and 4 are where things go wrong, and step 5 is how we find out. The rest of the experiments are about those three steps.

## Experiment 1: a message queue from scratch

![mq](docs/mq.svg)

The job in step 3 needs somewhere to wait until a courier is free. That's `mq`, about 300 lines in [`internal/mq/broker.go`](internal/mq/broker.go). The trick that makes it reliable is the **lease**:

1. A worker takes a message and has a deadline to finish it.
2. If the worker crashes, the deadline passes and the message becomes visible again for another worker.
3. Nothing gets lost, but a message can be delivered twice.

That trade-off is called *at-least-once* delivery. It's why every webhook carries a delivery ID that receivers can use to spot duplicates.

Things worth poking at:
- Kill a courier mid-delivery and watch the message come back.
- Set `MQ_MAX_RECEIVES=2` and watch poison messages end up in the DLQ.

## Experiment 2: making the queue survive a crash

Leases protect against a courier dying. But the first `mq` kept everything in memory, so if `mq` itself died, every queued message went with it. Now every change is appended to a journal ([`internal/mq/journal.go`](internal/mq/journal.go)), one line per change:

| record | written when |
|---|---|
| `put` | a message is queued: send, retry, dead-letter, replay |
| `recv` | a worker leases it (so the poison-message counter survives too) |
| `del` | it's acked and gone for good |

On startup `mq` replays the journal, then **compacts** it: it rewrites the file with one `put` per message still alive, so it doesn't grow forever.

What I learned building it:
- **Leases aren't saved.** A message that was in flight when `mq` died comes back as ready, as if its lease ran out. Same at-least-once promise, much smaller journal.
- **Only messages are saved, not counters.** After a restart `martinetctl mq` shows `SENT 0`, but the DLQ entries are all still there.
- **`write` isn't `fsync`.** Each record is one `write`, so `kill -9` loses nothing because the bytes are already in the OS cache. Surviving a power cut needs `MQ_FSYNC=1`, which makes every send wait on the disk.
- **A torn line and a flipped bit are different problems.** Each line starts with a CRC32C of the record, like carnet's write-ahead log.
  - A last line with no newline means `mq` died mid-write, so it's dropped.
  - A complete line with a bad checksum means the disk corrupted it. Only that record is skipped, and the journal as found is kept as `mq.journal.corrupt`.
  - The first version stopped at the first bad line and then compacted. So one flipped bit could silently delete everything after it, forever.

Turn it on with `MQ_DATA_DIR` (docker compose already does). Try it:

```bash
./scripts/mq-restart.sh   # unit tests, then kill -9 mq and check the DLQ is still there
```

## Experiment 3: retries and dead letters

![retries](docs/retries.svg)

With a queue that can hold a job and hide it for a while, a failed delivery can simply be tried again later. Every delivery ends in one of three places:

- **Success:** the job is done.
- **A flaky failure** (a 5xx or a timeout): it waits and tries again, after 5s, then 30s, 2m and 10m.
- **A real failure** (a 4xx, or out of tries): it goes to the dead letter queue.

Try it:

```bash
martinetctl subscribe -tenant acme -url 'http://sink:8088/flaky?p=0.6'   # fails 60% of the time
martinetctl subscribe -tenant acme -url http://sink:8088/gone            # always 410
martinetctl publish   -tenant acme -type order.created -data '{"order":8}'
martinetctl event <event_id>       # watch the retries happen
martinetctl dlq list               # the 410 is sitting here
martinetctl dlq replay -sub <id>   # send it back for another go
```

## Experiment 4: a circuit breaker

![breaker](docs/breaker.svg)

Retries are right for one flaky request, but wrong for an endpoint that is completely down: every courier keeps calling it and keeps failing. `pouls` reads the `attempts` log and counts failures per endpoint in 10-second windows. When an endpoint is clearly down, it tells the couriers to stop calling it for a while, then lets a few test calls through to see if it has recovered.

The subtle part is time:
- Events arrive late and out of order, so windows are based on when things *happened*, not when they arrived.
- A *watermark* decides when a window is complete.

## Experiment 5: a storage engine from scratch

`martinetctl event` shows every attempt for an event, so something has to store them. The status service reads the `attempts` log into `carnet`, a key-value store written from scratch.

**Writes** are fast because nothing is ever overwritten in place:

![lsm write](docs/lsm-write.svg)

**Reads** are fast because most files can be skipped without touching the disk:

![lsm read](docs/lsm-read.svg)

Numbers from my laptop (`make bench`, 200k keys):

| | ops/sec |
|---|---|
| writes | 103k |
| reads | 88k |
| reads for keys that don't exist | 451k ← bloom filters at work |

The tests are a good way to explore it. They:
- corrupt the log;
- crash before a flush;
- take a snapshot while compaction rewrites the files underneath it.

## Experiment 6: analytics in BigQuery

![bigquery](docs/bigquery.svg)

carnet answers "what happened to this one delivery?". Bigger questions, across every attempt, need a different kind of database. On GCP, every attempt also streams into BigQuery, with no extra service in between. [`docs/bigquery.sql`](docs/bigquery.sql) has queries like "which endpoints fail the most?" and "how many tries does a delivery usually need?". It's fun to compare the answers with what `pouls` worked out in real time.

## Experiment 7: columnar files and Parquet encodings

BigQuery can scan billions of attempts cheaply because it stores them by column, not by row. Every value in a column has the same type and usually a similar shape, so each column can be encoded in the way that suits it. [`parquet/`](parquet/) implements Parquet's encodings from scratch:

| encoding | stores | wins on |
|---|---|---|
| `PLAIN` | values as they are | nothing: it's the baseline |
| `RLE_DICTIONARY` | each distinct value once, then small indices | few distinct values: status codes, hosts, tenants |
| `DELTA_BINARY_PACKED` | differences between neighbours, bit-packed | sorted or slowly changing numbers: timestamps |
| `DELTA_LENGTH_BYTE_ARRAY` | all lengths delta-packed, then all the bytes | strings of similar length |
| `DELTA_BYTE_ARRAY` | only what differs from the previous string | IDs and keys with shared prefixes |

`parquetlab archive` reads the real `attempts` log, splits it into columns and writes each one with whichever encoding comes out smallest. `parquetlab bench` compares every encoding on every column (size, speed, memory). The tests check the bytes against [parquet-go](https://github.com/parquet-go/parquet-go), so this is real Parquet and not something that only round-trips with itself.

From my laptop, on 11,139 real attempts from the local stack:

| column | best encoding | vs PLAIN |
|---|---|---|
| `attempted_at_ms` | DELTA_BINARY_PACKED | 24x smaller |
| `latency_ms` | RLE_DICTIONARY | 16x |
| `endpoint` | RLE_DICTIONARY | one host, so 19 bytes in total |
| `delivery_id` | DELTA_BYTE_ARRAY | 1.3x: the biggest column by far |
| **whole file** | | **671 KB, vs 2.0 MB as protobuf** |

What I learned building it:
- **No encoding wins everywhere.** Dictionaries win on most columns here, delta wins on timestamps, and the prefix encoding only helps on IDs. Picking per column is the point.
- **Sort order is part of the encoding.** Kafka splits attempts across partitions, so they arrive slightly out of time order. Sorting before writing makes the timestamp column ~30% smaller (`archive -sort=false` to compare).
- **Smaller isn't free.** Decoding PLAIN is 3–4x faster than decoding DELTA. Columns that get scanned constantly might be worth keeping bigger.
- **The biggest column is redundant.** `delivery_id` is just `event_id:subscription_id`, both of which are already stored and compress well. Leaving it out of the file would shrink it by three quarters.
- **Reading one column reads under 1% of the file.** `parquetlab cat -col http_status` seeks to the footer, then reads only that column. This is why analytics engines love columnar files.

Try it:

```bash
parquetlab bench                       # synthetic attempts, no stack needed
parquetlab archive -o attempts.mcol    # the real attempts log (make up, then loadgen)
parquetlab bench -in attempts.mcol
parquetlab cat   -in attempts.mcol -col http_status
```

The file is a small format of my own (columns, then a JSON footer, like Parquet's layout but without its Thrift metadata), not a real `.parquet` file.

## Experiment 8: one noisy tenant

Back to the queue. Every delivery for every tenant waits in the same `deliveries` queue, and the first `mq` served it strictly in arrival order. So when one tenant published 10,000 events, a second tenant's single event waited behind all 10,000 of them. Nothing was broken, it was just slow for everyone who wasn't the noisy one.

Now `mq` keeps one FIFO lane per tenant and serves the lanes round robin ([`internal/mq/fair.go`](internal/mq/fair.go)):

```
lanes:  acme   [a1 a2 a3 a4 a5]      served: a1 b1 c1 a2 b2 a3 a4 a5
        bolt   [b1 b2]
        crane  [c1]
```

fanout and courier tag every job with a `tenant` attribute, and `MQ_SHARE_BY` picks the attribute to share by (`tenant` by default, empty for the old FIFO). From `TestNoisyNeighbour`, with 1,000 jobs from one tenant queued just before 5 from another:

| | jobs a worker takes before the quiet tenant is fully served |
|---|---|
| FIFO | 1,005 |
| fair | 10 |

What I learned building it:
- **Only ready messages count.** A tenant with nothing waiting has no lane, so it can't save up turns while idle and spend them all at once later.
- **Where a new lane goes matters.** At first a new tenant took the very next turn. But then a stream of one-off tenants could keep cutting in front of a busy one forever. Now a new lane joins at the end of the current round, so it waits at most one round.
- **Fair by message isn't fair by time.** Round robin hands out messages, not courier time. A tenant whose endpoint takes 10 seconds to answer still holds couriers far longer than one that answers in 10ms. Fixing that means counting in-flight leases per tenant, or giving slow tenants a smaller budget, like deficit round robin does.
- **Order is only kept inside a lane.** Two events from the same tenant still go out in the order they were queued, but there's no single global order any more. `Peek` (and so `martinetctl dlq list`) shows the order `Receive` would hand messages out.

```bash
go test ./internal/mq -run NoisyNeighbour -v
```

## Run it

You need Docker and Go.

```bash
make up                         # start everything locally
make build                      # build the CLI tools
export PATH=$PWD/bin:$PATH
make e2e                        # guided demo
make chaos                      # kill things under load, then check nothing was lost
./scripts/mq-restart.sh         # crash mq and check the queue survived
make parquet                    # the encodings benchmark
```

Other ways to run it:
- **Kubernetes**: `make tf-local k8s-load k8s-apply` creates a kind cluster with Terraform and deploys to it.
- **GCP**: `terraform/envs/gcp` sets up GKE, Pub/Sub and BigQuery.

## Where to look

```
cmd/courier     the delivery loop   process() is the heart of it
internal/mq     message queue       broker.go, then journal.go for durability, fair.go for tenants
cpp/pouls       stream processor    start with src/window.cc
cpp/carnet      storage engine      start with src/db.cc
parquet         column encodings    delta.go, then encoding.go for dictionaries
docs/           diagrams + BigQuery queries
```

## Next experiments

- Write real `.parquet` files (page headers and Thrift metadata) that DuckDB and BigQuery can open directly.
- Replicate carnet across three nodes with Raft.
- Share courier time fairly, not just messages: cap how many leases one tenant can hold at once.
