# 12data: alert engine

A Go alert engine for the [Twelve Data](https://twelvedata.com) backend hackathon
([challenge](https://github.com/twelvedata/hackathon-backend)). Traders describe
market events as rules; the engine watches the market and records exactly one
alert per firing.

**Public URL:** https://hackathon.naeemnh.com (HTTPS; the API and the
dashboard are served from its root; live until December 19). The same
engine also answers at https://52-28-224-91.sslip.io.

## Run

```bash
cp .env.example .env   # fill in TWELVE_DATA_API_KEY
set -a; source .env; set +a
go run . serve
```

Open [Alert desk](http://localhost:8080/) and enter a trader ID (default
`demo`). The embedded dashboard needs no frontend build. It polls alerts
every three seconds. Expand **Backtest** under an active rule, choose 1–1,000
trading days (default 30) and click **Run backtest**. Results use closed daily
candles and appear separately from live alerts. Intraday indicators are
unsupported in backtests.

| Variable | Default | Meaning |
| --- | --- | --- |
| `PORT` | `8080` | HTTP port |
| `DB_PATH` | `data/engine.db` | SQLite file; all state lives here |
| `TWELVE_DATA_API_KEY` | (none) | Twelve Data REST and WebSocket key |
| `TWELVE_DATA_WS_URL` | `wss://ws.twelvedata.com/v1/quotes/price` | WebSocket price endpoint |
| `LOG_LEVEL` | `info` | `debug` also logs every request |

Without `TWELVE_DATA_API_KEY` the engine still serves the API and eval ticks,
with the live feed off.

### Deploy

The judging instance runs on AWS EC2 (`m7g.large`, Graviton, `eu-central-1`)
with an Elastic IP, and only ports 80 and 443 are open to the internet. The
engine is a static `linux/arm64` binary run by systemd
([`deploy/alertengine.service`](deploy/alertengine.service)) with
`Restart=always`, so a `kill -9` brings it back in about 100 ms; SQLite lives
in `/var/lib/alertengine`. Caddy ([`deploy/Caddyfile`](deploy/Caddyfile))
terminates HTTPS with an automatic certificate and retries the upstream for
up to 10 s, so a request that lands during a restart waits instead of getting
a 502.

```bash
CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build -trimpath -o alertengine .
# on the host: install it as /usr/local/bin/alertengine, put
# TWELVE_DATA_API_KEY in /etc/alertengine/env (mode 600), then
sudo systemctl enable --now alertengine caddy
```

The [`Dockerfile`](Dockerfile) and [`fly.toml`](fly.toml) build the same
binary into a distroless image, for hosts that run containers.

The API is described in [`/openapi.yaml`](internal/server/openapi.yaml).

```bash
go test -race ./...
```

## Levels

| Level | Status |
| --- | --- |
| 1. Daily data + backtest | done: price and any API indicator on closed daily candles, `all`/`any`, `GET .../backtest?days=N` |
| 2. Stream (WebSocket) | done: live Twelve Data WebSocket feed, subscriptions follow rule changes, ticks evaluated in ≤50 ms micro-batches (~50 ms detection latency on the live feed) |
| 3. Restart | done: rule state, alerts and per-symbol cursors commit in one transaction; the feed reconnects on start |
| 4. Stream indicators | done: candles built from ticks (1min, 5min, 1h), SMA/EMA/RSI/MACD/BBANDS/ROC updated incrementally, warmed up from `/time_series`; values match Twelve Data's own indicator endpoints to their rounding on recorded bars ([parity test](app/stream/parity_test.go)) |
| 5. Stream at scale | done: a tick checks only its own symbol's rules (per-symbol index), memory is bounded, each batch is one transaction with multi-row writes, and the live feed drains an already-queued backlog into one commit (at most 4,000 ticks). Measured on a separate `m7g.large` with the engine called directly (no HTTP) and synthetic `EVAL:` ticks, every expected alert stored exactly once in every run: 5,000 rules / 500 symbols p50 4 ms, p99 9 ms, peak RSS 38,300 KiB; 10,000 rules / 2,000 symbols p50 9 ms, p99 18 ms, peak RSS 54,008 KiB. Burst (all 5,000 rules firing on every other batch, 500-tick batches every 5 ms, i.e. 100,000 ticks/s offered for about 0.1 s; processed through commit at about 11,300 ticks/s): p99 736 ms on the eval path and 295 ms on the live-feed batcher (measured before the `EVAL:` candle-history change), down from 933 ms and 636 ms before the batching work. Separately, on the judging host the public stream evals measure 51 ms detection. Load tool: branch [`codex/task-5-loadtest`](https://github.com/naeemnh/12data/tree/codex/task-5-loadtest) |
| 6. Fundamentals | done: `field` reads any endpoint (`statistics`, `earnings`, ...), numeric segments index arrays, a missing path is never true; passes the public fundamentals evals live. Live daily rules use the same evaluation (see row 7) |
| 7. Credits under load | done: live daily rules checked once per closed candle per symbol, batch `time_series` (100 symbols a call), shared cache, one 610/min limiter that waits for the next minute on 429; usage at `GET /credits`. Firing once per new candle, including across a restart, is covered by tests with a fake clock; live, rules prime against real data (the public eval rules cost 32 credits in all). A live firing at a candle close was not observed before submission. Not load-tested |
| 8. News and earnings | done: earnings through `field` (e.g. `earnings.earnings.0.surprise_prc`); `{"event": "news"}` rules fire once per new press release (`/press_releases`) |
| 9. UI | nested rule builder, active rules, deletion, alert feed and daily backtesting |

## Layout

```
main.go                  calls cmd.Execute(), nothing else
cmd/                     cobra commands (serve)
app/rule/                rule domain: condition language, compile, evaluate
  controller/ service/ repository/
app/alert/               alert records
  controller/ repository/
app/daily/               daily rules on REST data
  controller/            GET .../backtest
  service/               the backtest: replays a rule candle by candle
  worker/                live daily rules: once per closed candle
  repository/            daily candles, indicators, fundamentals (cached);
                         state of off-stream rules
app/news/worker/         news rules: once per new press release
app/credit/controller/   GET /credits
app/stream/              ticks and per-symbol engine state
  controller/            POST /eval/ticks
  service/               the engine: symbol index, evaluation, commit
  repository/            rule and symbol state
  worker/                the live feed: Twelve Data WebSocket client
internal/                config, database, server (router, middleware), httpx, id,
                         twelvedata (REST client, shared credit limiter),
                         ui (embedded dashboard)
```

## How it works

**Rules compile once.** `rule.Compile` turns the JSON condition into a tree of
`all` / `any` groups and comparisons, with an error that names the exact path to
fix (`condition.all[1].any[0].op: unknown operator "between"; use one of: ...`).
Operands and operators each live in one registry
(`operandKinds` in [operand.go](app/rule/operand.go), `operators` in
[operator.go](app/rule/operator.go)). A new operator, or a new operand over
data the engine already has, is added there and nowhere else. An operand that
needs a new kind of market data also extends `rule.Snapshot` and the two places
that fill it (the stream engine and the daily evaluator). A new stream
indicator is still spread over `operand.go` and `app/stream/indicator.go`;
one registry for indicators is the next step.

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
Ticks are grouped for at most 50 ms (or 1000 ticks) and applied in one call;
when a full batch shows the feed is behind, up to 3000 already-queued ticks
join it, so one batch holds at most 4000. This keeps detection latency well under a
second while sharing one SQLite transaction across a burst.

**Stream indicators.** The first tick in a new UTC bucket closes the previous
OHLC candle. Empty buckets are skipped. Before evaluating that tick the book
updates each distinct SMA, EMA, RSI, MACD, Bollinger Bands or ROC series once.
Price still reads the incoming tick. `output` picks a line of a multi-line
indicator, named as in the API response: `macd`, `macd_signal`, `macd_hist`
for `macd`; `upper_band`, `middle_band`, `lower_band` for `bbands`. Without
`output` a rule uses the first line (`macd`, `upper_band`), on the stream and
in daily rules alike; any other `output` is a `400` naming the lines.

**Mixing stream and daily operands.** A rule that combines a stream interval
(`1min`, `5min`, `1h`) with a `1day` indicator or a `field` gets a `400`
("mixes daily operands ... put them in separate rules"). Stream rules run on
every tick and daily rules once per closed daily candle, so one rule cannot
have both meanings; two rules make each one explicit.
Eval candles and indicator windows commit alongside alerts and cursors.

Live indicators warm up in the background using the shared credit limiter.
One `/time_series` request per symbol and interval supplies up to 5,000 bars
for all pending series. Only closed bars preceding streamed candles are used.
Restarting reloads live history.

**`EVAL:` symbols are treated like real ones.** They have no API data, so
the ticks posted to `/eval/ticks` are their history. From its first tick an
`EVAL:` symbol builds `1min`, `5min` and `1h` candles, with or without a
rule, and keeps the latest 500 closed candles per interval
(`stream.HistoryCap`). A rule added later is seeded from that history through
the same `Frame.Warm` path the `/time_series` warm-up uses: post 20 minutes of
ticks, then create an `sma` with `time_period` 5 on `1min`, and it is ready
on the rule's first tick. With fewer candles than its period an indicator
stays not ready and its comparisons are false. Each closed candle is saved
once to `eval_candles` in the tick transaction, and older rows are pruned
there, so closed history survives `kill -9` and a failed commit rolls it back
in memory too. A batch that closes no candle writes nothing extra. The
unfinished candle is saved only for symbols with an indicator rule: saving it
for every `EVAL:` symbol made burst commits about 20% slower, so a restart can
lose the one unfinished candle of a symbol that no indicator uses yet.

**When a live tick happened.** Twelve Data floors every live price's
`timestamp` to the start of its minute, so taken literally each `triggered_at`
would be up to 60 s early. Within that minute the arrival time is the most
precise estimate of when the tick happened, so the feed uses it as the tick's
time. A tick that arrives just after its minute ended (a trade at 09:03:59.9
arriving at 09:04:00.2) is dated at that minute's last millisecond, the latest
time it can have happened, not at an earlier tick's time, which would report
seconds of latency that never happened. Ticks of one minute keep their order. Eval ticks are never re-dated: they keep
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

**Live daily rules.** [`app/daily/worker`](app/daily/worker/worker.go) owns
every rule with daily operands (1day indicators, `field`). It keeps one
schedule per symbol, not per rule: a symbol is checked just after midnight in
its exchange's timezone, when the day's candle has closed. Due symbols are
fetched together with batch `/time_series` calls; only a symbol whose new
candle has arrived has its indicators and fields read, and each of its rules
is evaluated once per new candle with the same `Program.Evaluate` and
`rule.State` as the stream. Each rule's state, including the date of the last
candle it saw, is saved in the same transaction as its alerts
(`triggered_at` = the candle's date), so a restart neither repeats nor skips a
candle. A new rule is primed on the candles before it existed and fires from
the next close on, as a stream rule fires from the next tick. If the candle or
its indicator values are not published yet (or it is a holiday), the symbol is
retried hourly, at most three times a day.

**News rules.** `{"event": "news"}` (registered in
[`app/rule/event.go`](app/rule/event.go)) fires once per new press release from
`/press_releases` for each of the rule's symbols.
[`app/news/worker`](app/news/worker/worker.go) polls each symbol at most every
5 minutes, using at most 60 credits a minute; the first poll only records what
already exists. Seen item IDs are saved with the alerts in one transaction, so
an item never fires twice, even across restarts. A symbol's news is what the
API returns for it: Twelve Data has no `/news` endpoint, and `/press_releases`
for a symbol includes broader market releases that mention it, not only the
company's own. The engine takes that list as is.

**How credits are spent.** Every REST call goes through one `twelvedata.Limiter`
shared by the whole engine ([internal/twelvedata](internal/twelvedata)): at most
610 credits per wall-clock minute. A batch request takes one credit per symbol
up front. When the minute's credits are used, callers wait for the next
minute; when the API still answers `429` (as a status or in its error body),
the limiter marks the minute spent and every caller waits for the next one
instead of retrying at once. `GET /credits` shows credits spent this minute,
last minute and in total, 429s seen and callers waiting, and every daily round
logs them.

What costs credits, deduplicated by symbol and endpoint
([app/daily/repository](app/daily/repository) caches every response):

- **Live daily rules:** per symbol per trading day, one share of a batch
  `/time_series` call, one call per distinct indicator series on it, and one
  call per fundamentals endpoint on it (cached until the next UTC midnight,
  so never older than a day), however many rules and users share them. Weekends
  and holidays add at most three cheap `/time_series` retries per symbol. With
  3,000 symbols and two indicators each, a day costs about 9,000 credits,
  about 15 minutes of the budget.
- **Backtests:** the same calls, served from the cache when a live check or
  another backtest made them in the last hour. Request sizes are rounded up to
  50 rows, so 20-day and 30-day backtests share a call.
- **News:** one call per symbol per poll, at most 60 a minute.

The live stream spends almost no REST credits. The WebSocket feed is one
connection; subscribing and receiving ticks costs no REST credits (Twelve Data
limits how many symbols a key may stream at once instead). The only REST calls
the stream makes are for indicator warm-up: one `/time_series` call (up to
5,000 rows) per symbol and interval when a new indicator series there needs
history, shared by every series waiting at that moment, through the same
limiter. A failed warm-up is retried after a minute, and a restart
warms each symbol and interval once more. Price-only rules and `EVAL:` symbols
never call REST.
