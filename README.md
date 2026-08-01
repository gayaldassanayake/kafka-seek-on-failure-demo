# Kafka retry patterns demo: `seek()` vs. retry topic

Verifies, against a real Kafka broker, two different ways to retry a failed message —
and shows the circumstance each one is actually suited to:

- **In-partition blocking retry**, via `caller->seek()` back to the failed record's own
  offset. Cheap, needs no extra topics, but has no backoff and blocks the partition
  while it's retrying.
- **Retry-topic chain**, for failures that don't clear quickly: hand the record off to a
  separate topic with a built-in delay, so the live partition is never blocked, then
  escalate to a dead letter topic (DLT) if it still doesn't succeed.

The recommended approach is both, combined: a few tight blocking retries first, and
only escalate to the non-blocking retry topic if those don't clear it.

## Layout

- `broker/` — docker-compose for a single-node KRaft Kafka broker (`apache/kafka:3.9.2`)
  with SASL_PLAINTEXT enabled. Credentials come from `broker/kafka_server_jaas.conf`
  (user `trade_client` / password `trade-client-secret`).
- `producer/` — publishes 6 trade events to the `trade-events` topic. Each one carries a
  `failureMode` that decides which path it takes:

  | tradeId | failureMode | What happens |
  |---|---|---|
  | TRADE-001, TRADE-002, TRADE-005 | `none` | Succeeds immediately. |
  | TRADE-003 | `transient` | Fails the main consumer's first 2 (blocking) attempts, succeeds on the 3rd — resolved entirely by `seek()`. |
  | TRADE-004 | `persistent` | Fails all blocking attempts, gets escalated to the retry topic, succeeds there after the delay. |
  | TRADE-006 | `always` | Fails blocking attempts *and* the retry topic attempt, ends up in the DLT. |

- `consumer/` — the main `kafka:Listener` service (`autoCommit: false`). On failure it
  retries in place via `seek()` up to `BLOCKING_RETRY_LIMIT` (2) times. If it's still
  failing after that, instead of blocking the partition further, it produces the record
  to `trade-events-retry-30s` (with a `due-at` header 30s out, plus the original
  topic/partition/offset for provenance) and moves on — that offset is then committed
  as part of the normal batch commit, since responsibility for it has been handed off.
- `retry-consumer/` — a **plain `kafka:Consumer`**, polled manually in a loop, subscribed
  to `trade-events-retry-30s`. This isn't a `kafka:Service` listener, because
  `kafka:Caller` (what a listener service gets) only exposes `commit()`,
  `commitOffset()`, and `seek()` — it has no `pause()`/`resume()`. Delaying a message
  needs both: `seek()` back to the not-yet-due record so it's redeliverable, then
  `pause()` on that partition so the loop isn't busy re-fetching it every cycle,
  `resume()` once it's due. That combination only exists on `kafka:Consumer`. On
  success it commits; on failure (attempts exhausted) it produces to `trade-events.DLT`
  with failure headers and commits anyway, since it's been handed off again.

## Run it

1. Start the broker:
   ```
   cd broker
   docker compose up -d
   ```
2. Start the main consumer (its own terminal):
   ```
   cd consumer
   bal run
   ```
3. Start the retry-tier consumer (its own terminal):
   ```
   cd retry-consumer
   bal run
   ```
4. Run the producer:
   ```
   cd producer
   bal run
   ```

Give it about 30-35 seconds after the producer finishes for the retry-topic tier to
resolve TRADE-004 and TRADE-006.

## What to look for

**Main consumer** — TRADE-003 resolved entirely by blocking retry; TRADE-004 and
TRADE-006 exhaust their blocking budget and get handed off instead of continuing to
block:
```
processed trade event tradeId=TRADE-001 offset=10 attempt=1
batch committed
processed trade event tradeId=TRADE-002 offset=11 attempt=1
batch committed
SIMULATED FAILURE - blocking retry via seek() tradeId=TRADE-003 offset=12 attempt=1
SIMULATED FAILURE - blocking retry via seek() tradeId=TRADE-003 offset=12 attempt=2
processed trade event tradeId=TRADE-003 offset=12 attempt=3
SIMULATED FAILURE - blocking retry via seek() tradeId=TRADE-004 offset=13 attempt=1
SIMULATED FAILURE - blocking retry via seek() tradeId=TRADE-004 offset=13 attempt=2
blocking retries exhausted - escalating to retry topic tradeId=TRADE-004 offset=13 topic=trade-events-retry-30s
processed trade event tradeId=TRADE-005 offset=14 attempt=1
SIMULATED FAILURE - blocking retry via seek() tradeId=TRADE-006 offset=15 attempt=1
SIMULATED FAILURE - blocking retry via seek() tradeId=TRADE-006 offset=15 attempt=2
blocking retries exhausted - escalating to retry topic tradeId=TRADE-006 offset=15 topic=trade-events-retry-30s
batch committed
```
(Exact offsets depend on the topic's prior history — the pattern of repeats and
escalations is what matters, not the specific numbers.)

**Retry-tier consumer**, roughly 30 seconds later — TRADE-004 clears, TRADE-006 doesn't:
```
retry-tier consumer started topic=trade-events-retry-30s group=trade-retry-30s-group
not due yet - seeking back and pausing this partition offset=0 remainingSeconds=...
processed trade event via retry topic tradeId=TRADE-004 symbol=GOOG offset=0
SIMULATED FAILURE on retry topic - attempts exhausted, routing to DLT tradeId=TRADE-006 offset=1
```

**The DLT** — inspect it directly to see TRADE-006 landed there with provenance headers:
```
docker exec kafka-seek-demo /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --consumer.config /tmp/client.properties \
  --topic trade-events.DLT --from-beginning --property print.headers=true
```
```
dlt-orig-topic:trade-events,dlt-orig-partition:0,dlt-orig-offset:15,dlt-reason:retry topic attempts exhausted	{"tradeId":"TRADE-006","symbol":"TSLA","quantity":15,"price":812.40,"failureMode":"always"}
```

This is the proof, not just a claim:
- **`offset=12`/`offset=13`/`offset=15` each repeat** across separate poll cycles in the
  main consumer's log — that's `seek()` forcing real redelivery to the live consumer.
- **TRADE-004 and TRADE-006 never repeat in the main consumer past attempt 2** — once
  handed off, the main partition moves on and isn't blocked by them.
- **TRADE-004 succeeds only after the retry topic's delay elapses**, and only there —
  proof the `pause()`/`resume()`/`seek()` combination in `retry-consumer` is what's
  enforcing the wait, not Kafka itself (Kafka has no delayed-delivery feature).
- **TRADE-006 reaches the DLT with the original topic/partition/offset preserved** —
  nothing is silently dropped once both retry layers are exhausted.

## Tear down

```
cd broker
docker compose down -v
```

## Security notes (this is a local demo, not a deployable config)

- The broker's port is bound to `127.0.0.1` only — it is not reachable from your network.
- `kafka_server_jaas.conf` contains hardcoded demo credentials for this disposable,
  loopback-only broker. They aren't real secrets, but don't reuse them or this file
  beyond the demo.
- The broker uses `SASL_PLAINTEXT`, which authenticates but does **not** encrypt
  traffic. That's sufficient to demonstrate the patterns this repo is about, but a real
  deployment should use `SASL_SSL` instead.
