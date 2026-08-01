# Kafka `seek()`-on-failure redelivery demo

Verifies, against a real Kafka broker, the pattern discussed earlier: on a processing
failure, a Ballerina Kafka consumer calls `caller->seek()` back to the failed record's
own offset (instead of just withholding `commit()`), which forces that exact offset to
be redelivered on the *next poll of the same running consumer* — no restart or
rebalance required.

## Layout

- `broker/` — docker-compose for a single-node KRaft Kafka broker (`apache/kafka:3.9.2`)
  with SASL_PLAINTEXT enabled. Credentials come from `broker/kafka_server_jaas.conf`
  (user `trade_client` / password `trade-client-secret`).
- `producer/` — publishes 5 trade events to the `trade-events` topic.
- `consumer/` — a `kafka:Listener` service (`autoCommit: false`) that is rigged to fail
  processing `TRADE-003` on its first 2 attempts. On each failure it logs a warning and
  calls `caller->seek()` back to that record's offset before returning (without
  committing). On success, it commits the batch.

## Run it

1. Start the broker:
   ```
   cd broker
   docker compose up -d
   ```
2. Start the consumer (leave it running in its own terminal):
   ```
   cd consumer
   bal run
   ```
3. In another terminal, run the producer:
   ```
   cd producer
   bal run
   ```

## What to look for in the consumer's logs

```
processed trade event tradeId=TRADE-001 offset=0 attempt=1
batch committed
processed trade event tradeId=TRADE-002 offset=1 attempt=1
batch committed
SIMULATED FAILURE - seeking back to retry this offset tradeId=TRADE-003 offset=2 attempt=1
SIMULATED FAILURE - seeking back to retry this offset tradeId=TRADE-003 offset=2 attempt=2
processed trade event tradeId=TRADE-003 offset=2 attempt=3
processed trade event tradeId=TRADE-004 offset=3 attempt=1
processed trade event tradeId=TRADE-005 offset=4 attempt=1
batch committed
```

This is the proof, not just a claim:
- **`offset=2` appears three times**, across three separate poll cycles, for the same
  message — that's `seek()` actually forcing redelivery of that exact offset to the
  live, still-running consumer, not a restart or rebalance doing it.
- **TRADE-001 and TRADE-002 are never reprocessed** — `seek()` rewinds only to the
  failed offset, not to the start of the batch, so already-succeeded messages aren't
  duplicated.
- **TRADE-004 and TRADE-005 proceed normally** right after TRADE-003 finally succeeds,
  and the batch commits once everything in it has gone through.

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
  traffic. That's sufficient to demonstrate the `seek()` pattern this repo is about,
  but a real deployment should use `SASL_SSL` instead.
