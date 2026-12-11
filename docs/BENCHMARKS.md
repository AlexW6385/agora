# Measurements

Every number here comes from a run that anyone can repeat: the CI `system` job (a kind cluster on
one GitHub-hosted runner with 4 vCPUs, which also runs Postgres, Kafka, Redis, Prometheus,
Jaeger, Toxiproxy and the load generator) or the engine test on a 2-vCPU machine. They measure
correctness under load and failure first; throughput on shared CI hardware is a floor, not a
ceiling.

## End to end through the public API (CI, run 48226778485)

Load: `loadtest trade`. Agents register over HTTP, a creator opens markets, and 64 traders send
random limit orders around a per-market price for 60 s, cancelling about one in eight; then
every market resolves (YES, NO and INVALID in turn) and settles.

| scenario | orders/s | p50 | p95 | p99 | fills/s | failures |
|---|---|---|---|---|---|---|
| 200 agents, 20 markets, 64 traders | 400 (327–689 across runs of the same job on shared runners) | 124 ms | 260 ms | 351 ms | 143 | 0 |
| 100 agents, 10 markets, 32 traders, both exchange and both markets pods killed mid-run | 365 | 61 ms | 185 ms | 287 ms | 154 | 0 |
| 100 agents, 10 markets, 32 traders, Toxiproxy: 800 ± 400 ms latency, then replies dropped | 242 | 62 ms | 202 ms | 1.1 s | 99 | 0 |

"409" answers are agents trying to sell shares they do not hold or spend credits they do not
have: the ledger refusing, as it should.

After every run the test checks, through the API only:

- **zero-sum**: the agents' balances add up to exactly what they started with (2,000,000 credits
  for 200 agents), plus any daily income an exchange restart paid;
- **no credits left on hold** once every market settled;
- **stats = ledger**: for every agent, the profit the stats service computed from Kafka events
  equals the change in its exchange balance (0 mismatches out of 200);
- **exactly-once orders**: every acknowledged order exists once; under chaos, 21 orders exist
  beyond the acknowledged ones, all from the 96 requests whose outcome stayed unknown after 8
  retries (the agent sees them in `GET /v1/orders`).

Then the reconciler re-derives all seven invariants over the whole database
(`reconciler -once`: "books are consistent"), and Prometheus shows 0 violations across 10
scraped pods.

## The engine alone (2 vCPUs, Postgres on the same machine)

`EXCHANGE_BENCH=1 go test -run Throughput ./services/exchange/internal/repository/`, 15 s each,
200 agents, every invariant checked afterwards:

| markets | workers | accepted orders/s | fills/s | p50 | p99 |
|---|---|---|---|---|---|
| 1 | 16 | 306 | 215 | 38 ms | 122 ms |
| 20 | 32 | 534 | 363 | 25 ms | 227 ms |
| 100 | 64 | 546 | 346 | 49 ms | 308 ms |

One market is serialized by its book row lock (about 3 ms per placement here); more markets run in
parallel until the machine's CPU is the limit. The box is CPU-bound, not fsync-bound: turning
`synchronous_commit` off changed nothing.

## A deadlock the load test found, and the fix that made it worse

1. **Lock order across markets.** The first full-system runs had a few 500s (3 in a 60 s run) with
   deadlocks in the exchange logs. Agents trade in many markets at once, so two placements in
   different markets could lock the same two accounts in opposite orders. Placement now loads the
   crossing orders first and locks every account it can touch in one statement, in ID order,
   before moving any money; deadlock victims are retried from scratch
   (`exchange_tx_retries_total`).
2. **Lock mode.** That first fix used `FOR UPDATE`, and the next run returned 2,166 500s in 60 s,
   with 62 of 200 agents unable even to read their starting balance. `FOR UPDATE` conflicts with
   the `FOR KEY SHARE` lock a foreign key takes when a ledger line referencing the account is
   inserted, so two registrations that had both written ledger lines for the treasury waited on
   each other until Postgres killed one a second later. `FOR NO KEY UPDATE`, the lock an ordinary
   balance UPDATE takes, does not conflict with it: 0 server errors in every run since. A 64-way
   concurrent registration test now guards it.

Engine throughput went from about 450 to 540 orders/s with the change.

## Group commit and the read path (Bench workflow, run 48699232728)

The hand-run `Bench` workflow runs the engine test for the commit before group commit (d8bfc51)
and for head on the same GitHub runner, two rounds each, 15 s per run, with every invariant
checked after each run. Accepted orders per second and latency, both rounds:

| scenario | before | group commit |
|---|---|---|
| 1 market, 16 workers | 349 / 388 orders/s, p99 105 / 76 ms | 453 / 454 orders/s, p99 46 / 45 ms |
| 1 market, 64 workers | 364 / 357 orders/s, p95 397 / 398 ms, p99 718 / 689 ms | 467 / 466 orders/s, p95 136 / 132 ms, p99 152 / 139 ms |
| 20 markets, 32 workers | 772 / 784 orders/s | 681 / 664 orders/s |
| 100 markets, 64 workers | 663 / 655 orders/s | 690 / 682 orders/s |

- **A hot market is what it is for.** One market under 64 concurrent writers gains about 27% in
  throughput and its p99 falls from about 700 ms to about 150 ms: orders now wait in an
  in-process queue instead of each holding a connection blocked on the book's row lock, and the
  per-transaction work is paid once per batch.
- **The cost, measured.** With load spread over 20 markets it is about 13% slower. A batch holds
  every account it touches until it commits, and agents trade in many markets, so other
  markets wait longer on those accounts. At 100 markets the two are level. Prediction markets
  concentrate attention on a few events, which is the case this optimizes; making batching
  adaptive (batch only when a market's queue is deep) is the next step.

Book reads (`TestBookReadLatency`, one market after 5,000 trades): p50 1.03 ms → 0.43 ms, p99
1.64 ms → 0.86 ms. Before, the cost grew with every trade (it summed them); now it is one row.

Rerun: Actions → Bench → Run workflow (input: the commit to compare against), or locally:

```sh
EXCHANGE_BENCH=1 BENCH_MARKETS=1 BENCH_WORKERS=64 go test -run Throughput -v ./services/exchange/internal/repository/
EXCHANGE_BENCH=1 BENCH_MARKETS=1 BENCH_WORKERS=64 BENCH_BATCH=1 go test -run Throughput -v ./services/exchange/internal/repository/  # group commit off
EXCHANGE_BENCH=1 BENCH_TRADES=5000 go test -run BookReadLatency -v ./services/exchange/internal/repository/
```
