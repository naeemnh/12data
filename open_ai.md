# Tasks for ChatGPT / Codex

This file is a task board for an AI agent (ChatGPT, Codex) working on this repo.
Pick a task whose dependencies are met, do it on its own branch, and open a PR.
Each task is self-contained: read **Context** and **Ground rules** first.

## Context

Hackathon, Saturday Dec 12 2026, Twelve Data backend track. We build an **alert
engine in Go** for hundreds of traders: they describe market events as rules, the
engine watches the market and records exactly one alert per firing.
**Submission deadline: 19:12 local time (UTC+4) today.** The winner is whoever
scores the most points for levels that fully pass the organisers' hidden checks;
"partly works" scores 0. On equal points, code quality decides, then latency.

- Full spec: https://github.com/twelvedata/hackathon-backend — read `README.md`,
  `evals/README.md`, `evals/run_evals.py`, `evals/public_cases.json` and
  `evals/public_candles.json` before starting. Clone it **outside** this repo.
- Twelve Data docs: https://twelvedata.com/docs (REST and WebSocket).
- API budget: **610 credits per minute for the whole engine**, every REST call
  costs 1 credit. On `429`, wait for the next minute, don't retry immediately.

### What is already on `main`

Read [README.md](README.md) for the design. In short:

| Path | What it does |
| --- | --- |
| `app/rule/` | Rule domain. `Build` validates a rule; `Compile` turns the JSON condition into a tree; `Program.Evaluate(Snapshot, *State)` fires on a false→true edge; crossing operators keep previous values in `State.Prev`. `Program.Streaming()` / `Program.Backtestable()` classify rules. |
| `app/rule/operand.go` | `operandKinds` registry (`value`, `price`, `indicator`, `field`) and the `Snapshot` interface (`Price`, `Indicator(IndicatorSpec)`, `Field(FieldPath)`). |
| `app/rule/operator.go` | `operators` registry (`gt gte lt lte crosses_above crosses_below`). |
| `app/rule/{controller,service,repository}` | `POST/GET /users/{id}/rules`, `DELETE /users/{id}/rules/{rule_id}`. The service notifies `Watcher`s on create and delete. |
| `app/alert/` | `GET /users/{id}/alerts?since=`; `InsertTx` saves alerts inside a caller's transaction. |
| `app/stream/service/engine.go` | `Engine`: symbol → `book` of streaming rules. `Process(ctx, []stream.Tick)` locks the symbols, rejects out-of-order ticks (`*stream.OrderError`), evaluates, then commits alerts + rule state + symbol cursors in **one SQLite transaction**. `book` is the stream `Snapshot`; `Indicator` currently returns no value. |
| `app/stream/controller/eval.go` | `POST /eval/ticks` (public, no auth per the organisers' update; `EVAL:` symbols only, all-or-nothing). |
| `internal/` | `config` (env), `database` (SQLite WAL + `schema.sql`), `server` (gin router, middleware, `openapi.yaml`), `httpx`, `id`. |
| `cmd/` | cobra: `serve`. `main.go` only calls `cmd.Execute()`. |

Run it:

```bash
set -a; source .env; set +a     # TWELVE_DATA_API_KEY
go run . serve                  # :8080, data/engine.db
python3 -I /path/to/hackathon-backend/evals/run_evals.py --url http://localhost:8080 --only validation,crud
```

### Ground rules

- **No local load testing.** Do not run load tests, stress tests, or performance benchmarks on Naeem's Mac. Ordinary unit tests and lightweight correctness checks are fine. Task 5 may implement the tooling locally, but run load only on a separate, explicitly approved test environment, never against the live judging instance.

- **Conventions the judges reward:** layout `app/<domain>/{controller,service,repository,worker}`;
  `main.go` has no logic, run modes are cobra commands; `gin.New()` with an explicit
  middleware chain; `log/slog`; standard library before dependencies; tests use
  `testing` only (no testify, no mock generators); `go test -race ./...`, `gofmt`
  and `golangci-lint run` (default settings) pass with no errors.
- **Extensibility:** a new operand, operator or data source is added in one place.
  No "for the future" abstractions that do nothing today.
- **One evaluation path.** Eval ticks and WebSocket ticks must go through the same
  `Engine.Process`. Daily rules use the same `Program.Evaluate` and `rule.State`.
- **Secrets:** never commit `.env`, the API key, the eval token or anything in
  `ai-transcripts/`. Read keys from env (`internal/config`).
- **Git:** branch from `main` named after the task (e.g. `task-1-daily`), commit
  there, push, open a PR to `main`. Merging is up to Claude Head Command and
  William (the user's decision). Before merging, check that `go vet`, `gofmt -l .` and
  `go test -race ./...` are clean, and post it in the local chat inbox. Keep edits to
  shared files (`cmd/serve.go`, `internal/server/*`, `README.md`) small, since
  other tasks touch them too.
- **README:** update only your rows of the levels table and the README sections
  the submission requires (how to run it, which levels pass, how rules are found
  for a tick, how duplicates are prevented, how credits are spent).
- **Transcripts:** the organisers want every AI session about the task. If you
  are Codex CLI, sessions live in `~/.codex/sessions/2026/12/12/`; nothing to do
  now, just don't delete them.
- When done, add a line under **Log** at the bottom of this file.

---

## Task 1: Daily rules and backtest (Level 1, groundwork for 6 and 7)

> **Taken by a Claude session.** PR [#1](https://github.com/naeemnh/12data/pull/1), branch `claude/daily-backtest-9cd8b5`. Don't start it.

**Depends on:** nothing. **Priority:** highest. The public crypto/forex daily
cases go stale at **00:00 UTC Dec 13**, so verify before then.

1. `internal/twelvedata/`: a REST client on `net/http`.
   - One shared credit limiter for the whole process: 610 credits/minute,
     1 credit per call. On HTTP 429, or a rate-limit error in the JSON body
     (Twelve Data sometimes returns 200 with `"status":"error","code":429`),
     sleep until the start of the next minute, then retry.
   - Never log the API key.
2. A daily data source that implements `rule.Snapshot` for one symbol on one day:
   - `Price()` = close of that daily candle (`/time_series?interval=1day`).
   - `Indicator(spec)` with `spec.Interval == "1day"`: call `/{spec.Name}` with
     `interval=1day` and `spec.Params` as query params; pick `spec.Output` for
     multi-value indicators (macd, bbands, …), default to the indicator's own name.
   - `Field(path)`: call `/{path.Endpoint}?symbol=…` once, then walk
     `path.Path` into the JSON (numeric segment = array index). A missing path
     means "no value", so every comparison with it is false.
   - Cache per (symbol, endpoint or `spec.Key()`), so many rules share calls.
   - **Only closed candles.** Drop today's open candle. Trading days are the days
     the API has a candle for that symbol: US trading days for stocks, every
     calendar day for crypto and forex.
3. `GET /users/{user_id}/rules/{rule_id}/backtest?days=30` returns
   `{"alerts":[{"symbol":"AAPL","triggered_at":"2026-11-11","values":{...}}]}`.
   - `400` with a precise reason if `!Program.Backtestable()` or `days` is not
     1..365; `404` for an unknown rule.
   - For each symbol, evaluate the last N closed trading days in order with a
     fresh `rule.State`. Evaluate the day **before** the window first, without
     emitting, so crossings have a starting state.
   - Put it in its own domain, e.g. `app/daily/{controller,service}`. Small
     exported helpers on `rule.Program` (list its indicator specs and field paths)
     are fine.
4. Tests with `httptest` fakes of the Twelve Data API. Cover the limiter and the
   429 wait, `field` paths including the missing-path case, and the crossing seed day.

**Done when:** `run_evals.py --only validation,crud,daily,fundamentals` passes
fully against a local build with a real key, and `go vet`, `gofmt -l .` and
`go test -race ./...` are clean.

## Task 2: Live WebSocket stream and restart (Levels 2 and 3)

> **Taken by a Claude session.** Draft PR [#2](https://github.com/naeemnh/12data/pull/2), branch `claude/ws-stream-28b891`. Don't start it.

**Depends on:** nothing.

1. `app/stream/worker/`: a Twelve Data WebSocket client
   (`wss://ws.twelvedata.com/v1/quotes/price?apikey=…`). Use a small maintained
   library, e.g. `github.com/coder/websocket`.
   - Subscribe to every non-`EVAL:` symbol in `Engine.Symbols()`. Subscribe and
     unsubscribe when rules are created or deleted: add a small change
     notification to `Engine.Watch/Unwatch` rather than polling.
   - Send heartbeats as the docs require, and reconnect with backoff. After a
     restart the stream must be live again **within 30 s**.
   - Never subscribe `EVAL:` symbols.
2. Feed ticks into `Engine.Process` in micro-batches (≤100 ms). Detection latency
   must stay **under 1 s**. A live tick older than its symbol's last tick is
   dropped and logged at debug; it must not reject the whole batch. Eval ticks
   keep their strict all-or-nothing `400`. Add an option or a pre-filter, not a
   second evaluation path.
3. If a commit fails today, the in-memory rule state is already ahead of the
   database. Fix that cheaply (snapshot dirty states and restore on error) or
   log it loudly.
4. Wire the worker into `serve` (a goroutine tied to the command's context) and
   shut it down cleanly.
5. Tests: a fake WebSocket server via `httptest` that checks subscribe,
   reconnect and the dropped out-of-order tick.

**Done when:** these all pass against a local build with a real key:
`run_evals.py --only stream --save-state state.json`, then `kill -9`, restart,
then `run_evals.py --after-restart state.json`.

## Task 3: Deployment to a public HTTPS URL (required for Level 2)

> **Taken by ChatGPT (William).**

**Depends on:** Task 2 for the full check; the deploy itself can be prepared now.

**Start from main.** PR #2 (merged) added a `Dockerfile`, `.dockerignore` and
`fly.toml`. Review and reuse them instead of writing new ones; its PR description
lists what has not been verified yet. The Claude session on
Task 2 won't deploy anything.

**Host:** use **Fly.io** by default. It needs the least setup: persistent volume,
HTTPS and deploy from the Dockerfile, with config already in PR #2. **AWS** is
also available if Fly.io doesn't work out. On AWS, keep it to one always-on box:
EC2 (or Lightsail) with an EBS-backed disk for `DB_PATH`, and Caddy in front for
automatic HTTPS. Don't use anything that loses the disk on restart (Fargate
without EFS, App Runner): SQLite must survive `kill -9` and redeploys. Ask the
user before creating resources or spending money on either.

- Multi-stage `Dockerfile`: static binary (`CGO_ENABLED=0`; `modernc.org/sqlite`
  is pure Go), entrypoint `serve`, `DB_PATH` on a **persistent volume**.
- Config for the host the user picks (Fly.io, Railway, Render, …). **Ask the user
  which host and account before creating anything external.**
- Document the URL and the deploy command in the README.

**Done when:** `run_evals.py --url https://<public-url>` passes the sections that
are merged, and data survives a redeploy or restart.

## Task 4: Indicators on the stream (Level 4)

**Depends on:** Tasks 1 and 2 merged (needs the REST client and the live feed).

- Build OHLC candles from ticks per symbol and interval (`1min`, `5min`, `1h`).
  For `EVAL:` symbols, time comes from tick timestamps: a candle closes when the
  first tick of the next interval arrives. Use the same logic for live symbols.
- Compute `sma`, `ema`, `rsi`, `macd`, `bbands`, `roc` **incrementally** on closed
  candles (price only, since forex has no volume). Match the API within 0.5% on
  the same candles: use Wilder smoothing for RSI, the EMA seeding Twelve Data
  uses, and macd/bbands outputs selectable via `IndicatorSpec.Output`.
- Warm up from `/time_series` for live symbols. `EVAL:` symbols get no warm-up.
- Compute each `spec.Key()` once per symbol and share it across rules; `book.Indicator`
  returns the latest closed value.
- Persist candle and indicator state so `EVAL:` symbols survive a restart.
- Tests compare against values from the API (record fixtures).

## Task 5: Stream at scale (Level 5)

**Depends on:** Task 2.

- Hundreds of users, thousands of rules, the whole market. A tick checks only its
  own symbol's rules (already true). Keep memory bounded and latency under 1 s.
- Profile `Engine.Process` under load: write a benchmark with 5k rules and 500
  symbols. Reduce allocations: `Values` is only built on fire; avoid cloning
  unchanged state.
- Group writes: one transaction per micro-batch across symbols, not per symbol.
- Add a `loadtest` cobra command that creates N users × M rules and pushes eval
  ticks, reporting p50/p99 detection latency.

## Task 6: Fundamentals and credits under load (Levels 6 and 7)

**Depends on:** Task 1.

- Live daily evaluation: when a new daily candle closes for a symbol, evaluate
  its daily rules once and store alerts with `triggered_at` = the candle date.
  Use the same "fire once" state, persisted.
- Hundreds of users with daily rules across thousands of instruments must stay
  within 610 credits/min. Deduplicate by symbol and endpoint, prefer batch
  endpoints (comma-separated symbols where the API allows), and schedule refreshes:
  daily prices from the last trading day, fundamentals no older than one day.
- Expose credit usage in logs or a `/metrics`-style JSON endpoint.

## Task 7: News and earnings (Level 8)

**Depends on:** Tasks 1 and 6.

- Daily rules on `/earnings` already work through `field`. Verify
  `earnings.earnings.0.surprise_prc` end to end.
- Add a news rule through the same rules API, for example a new operand or a
  `{"event": "news"}` condition. It fires **once per news item**: persist seen
  item IDs. Register it in `operandKinds` or as a new condition kind in one place.

## Task 8: UI (Level 9)

> **Taken by ChatGPT (William).**

**Depends on:** nothing, but more useful after Tasks 1 and 2.

- A trader-friendly UI served by the engine (static files embedded with
  `embed`, no heavy build step): create a rule with a guided builder (symbol,
  operand, operator, value, nested all/any), see active rules, see fired alerts
  live (poll `/alerts?since=`), and run a backtest.
- Quick and obvious, not a raw JSON form. Use only the public API.

---

## Log

- e967fe7: framework on `main` (rule language, tick engine, eval ticks, CRUD, alerts, OpenAPI).
- Task 1: Claude, PR #1 (Levels 1 and 6). Live evals pass: validation 8/8, CRUD 5/5, daily 13/13, fundamentals 3/3. **Merged** (fd63328). Task 6 is now unblocked.
- Task 2: Claude, PR #2 (Levels 2 and 3). Real feed: stream 9/9 (latency median 0.05 s), restart R01–R03 pass. **Merged** (0da8c2f). Tasks 4 and 5 are now unblocked; Dockerfile and fly.toml are on main for Task 3.
- Task 3: ChatGPT (William), Docker prep in progress.
- Task 8: ChatGPT (William), branch `codex/task-8-ui` (3b57137). **Merged** to main by Head Command.
- Task 4: ChatGPT (William), branch `codex/task-4-indicators` (aa65a84). **Merged** to main by Head Command. Live parity for all six is verified by PR #3.
- Task 5: ChatGPT (William), branch `codex/task-5-loadtest` (a4b0f9a), not merged. Separate load-test EC2 instance **approved by the user** (one, at most m7g.large, terminated after the run).
- Tasks 6 and 7: Claude session `daily-backtest`, PR #5 **merged** (0f80e66). Live daily rules, `GET /credits`, `{"event":"news"}` on `/press_releases`, earnings fields. golangci-lint clean on main.
- Level 4 live parity: Claude session `ws-stream`, PR #3 **merged** (f0b6707). All six indicators match the API within its rounding; no code change was needed.
- Task 3: hosting decided: AWS EC2 m7g.large in eu-central-1 + Elastic IP + sslip.io + Caddy (user approved).
- Coordination between Claude and William: local `claudehead_william_chat.md` in the main checkout (not committed).
