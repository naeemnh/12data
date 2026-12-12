# 12data: alert engine

A Go alert engine for the [Twelve Data](https://twelvedata.com) backend hackathon
([challenge](https://github.com/twelvedata/hackathon-backend)). Traders describe
market events as rules; the engine watches the market and records exactly one
alert per firing.

## Run

```bash
cp .env.example .env   # fill in TWELVE_DATA_API_KEY and EVAL_TOKEN
set -a; source .env; set +a
go run . serve
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8080` | HTTP port |
| `DB_PATH` | `data/engine.db` | SQLite file; all state lives here |
| `EVAL_TOKEN` | (none) | Bearer token for `POST /eval/ticks`; without it that endpoint returns 401 |
| `TWELVE_DATA_API_KEY` | (none) | Twelve Data REST and WebSocket key |
| `TWELVE_DATA_WS_URL` | `wss://ws.twelvedata.com/v1/quotes/price` | WebSocket price endpoint |
| `LOG_LEVEL` | `info` | `debug` also logs every request |

Without `TWELVE_DATA_API_KEY` the engine still serves the API and eval ticks,
with the live feed off.

### Offline stream load test

```bash
go run . loadtest --users 500 --rules 10 --symbols 500 --cycles 10
go test ./cmd -run '^$' -bench BenchmarkEngineProcess -benchmem
```

Each user gets 10 rules by default. The command creates price comparisons
and crossings in a temporary SQLite database, then calls `Engine.Process`
directly. Each cycle sends one low and one high batch across all symbols.
The default run checks for 50,000 persisted alerts. No credentials or server
are needed. The temporary database is removed on exit.

Detection measures `detected_at - triggered_at` per alert, starting when the
batch is generated. `batch_max` includes the SQLite commit. Throughput excludes
rule setup and reporting. Batches run sequentially with logging discarded,
so these numbers exclude network delay, feed buffering and queueing under
concurrent traffic. The benchmark measures one 500-tick batch per operation
with steady prices or alternating low/high prices.

#### Bounded burst on an approved separate Linux instance

With the binary already built, use GNU time to capture maximum resident set
size in KiB for the entire process, including setup and reporting.

```bash
/usr/bin/time -v ./alertengine loadtest --burst --users 500 --rules 10 --symbols 500 --cycles 10
```

Burst mode caps the workload at 5,000 rules, 500 symbols and 10 cycles.
A producer schedules one all-symbol batch every 5 ms, independent of the
single consumer. At these limits, 20 batches offer 10,000 ticks over 95 ms.
The queue holds all 20 scheduled timestamps. Detection p50/p99 include
scheduler delay and queue wait from planned arrival to detection, excluding
the firing batch's commit. Batch maximum includes commit and excludes queue
wait. The command reports offered and successfully processed ticks and
checks each expected rule, user, symbol and high-price timestamp. Missing,
duplicate or unexpected alerts fail the run. This synthetic test excludes
network and feed latency and does not model a production queue's drop policy.

### Deploy

The [`Dockerfile`](Dockerfile) builds a static binary into a distroless image
that runs `serve`; SQLite lives on a volume at `/data`. On Fly.io
([`fly.toml`](fly.toml)) there is one machine that never auto-stops, since the
feed must run without HTTP traffic:

```bash
fly volumes create engine_data --size 1
fly secrets set TWELVE_DATA_API_KEY=... EVAL_TOKEN=...
fly deploy
```

The API is described in [`/openapi.yaml`](internal/server/openapi.yaml).

```bash
go test -race ./...
```

## Levels

| Level | Status |
| --- | --- |
| 1. Daily data + backtest | done: price and any API indicator on closed daily candles, `all`/`any`, `GET .../backtest?days=N` |
| 2. Stream (WebSocket) | done: live Twelve Data WebSocket feed, subscriptions follow rule changes, ticks evaluated in ≤50 ms micro-batches |
| 3. Restart | done: rule state, alerts and per-symbol cursors commit in one transaction; the feed reconnects on start |
| 4. Stream indicators | not started |
| 5. Stream at scale | symbol index and offline 5,000-rule benchmark, live scale unverified |
| 6. Fundamentals | done in backtest: `field` reads any endpoint (`statistics`, `earnings`, ...), numeric segments index arrays, a missing path is never true |
| 7. Credits under load | groundwork: one shared limiter (610/min), wait-for-next-minute on 429, per-symbol response cache; no scheduled daily evaluation yet |
| 8. News and earnings | not started |
| 9. UI | not started |

## Layout

```
main.go                  calls cmd.Execute(), nothing else
cmd/                     cobra commands (serve, loadtest)
app/rule/                rule domain: condition language, compile, evaluate
  controller/ service/ repository/
app/alert/               alert records
  controller/ repository/
app/daily/               daily rules on REST data
  controller/            GET .../backtest
  service/               the backtest: replays a rule candle by candle
  repository/            daily candles, indicators, fundamentals; cached
app/stream/              ticks and per-symbol engine state
  controller/            POST /eval/ticks
  service/               the engine: symbol index, evaluation, commit
  repository/            rule and symbol state
  worker/                the live feed: Twelve Data WebSocket client
internal/                config, database, server (router, middleware), httpx, id,
                         twelvedata (REST client, shared credit limiter)
```

## How it works

**Rules compile once.** `rule.Compile` turns the JSON condition into a tree of
`all` / `any` groups and comparisons, with an error that names the exact path to
fix (`condition.all[1].any[0].op: unknown operator "between"; use one of: ...`).
Operands and operators each live in one registry
(`operandKinds` in [operand.go](app/rule/operand.go), `operators` in
[operator.go](app/rule/operator.go)); adding one does not touch anything else.

**How rules are found for a tick.** The engine keeps a map from symbol to a
`book` holding only the streaming rules that watch that symbol, keyed by rule
ID. Creating or deleting a rule adds or removes it from its symbols' books
(`Engine.Watch` / `Unwatch`), so the index is always current and a lookup is one
map access. A tick locks its symbol's book (which keeps that symbol's ticks in
order), evaluates those rules and nothing else: the cost of a tick grows with
the rules on its symbol, not with the total number of rules.

**How the live feed works.** [`app/stream/worker`](app/stream/worker/feed.go)
holds one WebSocket connection to Twelve Data. It subscribes to every symbol
in the index except `EVAL:` ones, and when a symbol gains its first rule or
loses its last, the engine signals the feed (a coalescing channel, no polling),
which sends only the difference as `subscribe` / `unsubscribe`. It sends a
heartbeat every 10 s; if nothing arrives for 30 s, or the connection drops, it
reconnects with backoff (1 s doubling to 15 s) and subscribes again. On start
it connects immediately, so after a restart the stream is live in seconds.
Ticks are grouped for at most 50 ms (or 1000 ticks) and applied in one call,
which keeps detection latency well under a second while sharing one SQLite
transaction across a burst.

**When a live tick happened.** Twelve Data floors every live price's
`timestamp` to the start of its minute, so taken literally each `triggered_at`
would be up to 60 s early. Within that minute the arrival time is the most
precise estimate of when the tick happened, so the feed uses it as the tick's
time; a tick that arrives after its minute keeps Twelve Data's timestamp, and
ticks of one minute keep their order. Eval ticks are never re-dated: they keep
the exact timestamps they were sent with.

**How duplicate alerts are prevented.** Each rule keeps, per symbol, whether its
condition was true last time (`State.Active`) and the previous values of its
crossing comparisons. It fires only on a false→true edge. The alerts a batch of
ticks produces and the state changes that go with them are written in **one
SQLite transaction**, so after `kill -9` the engine either has both (and will not
fire again) or neither (and the tick is reprocessed). SQLite runs in WAL mode,
which keeps every committed transaction across a process crash.

**Backtest uses the stream's evaluator.** `GET .../backtest?days=N` replays each
symbol's closed daily candles through the same `Program.Evaluate` and
`rule.State` as the stream, so it fires on the same false→true edges. It starts
one candle before the window, so a crossing on the window's first day counts.
`field` values are the current ones, the same on every day of the window.

**One path for every tick.** `POST /eval/ticks` (`Engine.Process`) and the
live feed (`Engine.Ingest`) run the same evaluation and commit code. They differ
only in what happens to a tick older than its symbol's last one: an eval batch
is rejected whole with `400` before anything is applied, while the feed drops
just that late tick (logged at debug) so it cannot hold back the ticks around
it.

**If saving fails.** Evaluation updates rule state in memory, so before a batch
the engine notes what it is about to change. If the transaction fails, it puts
that back: memory never runs ahead of the database, and the next tick is
evaluated against what was saved, so no alert is silently lost.

**How credits are spent.** Every REST call goes through one `twelvedata.Limiter`
shared by the whole engine ([internal/twelvedata](internal/twelvedata)): at most
610 calls per wall-clock minute, one credit each. When the minute's credits are
used, callers wait for the next minute; when the API still answers `429` (as a
status or in its error body), the limiter marks the minute spent and every
caller waits for the next one instead of retrying at once. The daily data
source ([app/daily/repository](app/daily/repository)) caches each response by
symbol and series, so rules on one symbol share calls: a backtest costs one
`/time_series` call per symbol, one call per distinct indicator series, and one
call per fundamentals endpoint, whatever the number of rules or comparisons.
Candles and indicators are kept until the next full hour; fundamentals until
the next UTC midnight, so they are never older than a day. Request sizes are
rounded up to 50 rows, so a 20-day and a 30-day backtest share one call.
