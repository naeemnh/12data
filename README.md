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
| `LOG_LEVEL` | `info` | `debug` also logs every request |

The API is described in [`/openapi.yaml`](internal/server/openapi.yaml).

```bash
go test -race ./...
```

## Levels

| Level | Status |
| --- | --- |
| 1. Daily data + backtest | not started |
| 2. Stream (WebSocket) | engine and eval ticks done; WebSocket feed not started |
| 3. Restart | rule state and alerts persist atomically; to verify with the stream |
| 4. Stream indicators | not started |
| 5. Stream at scale | symbol index in place |
| 6. Fundamentals | `field` operand parsed and validated; data not fetched yet |
| 7. Credits under load | not started |
| 8. News and earnings | not started |
| 9. UI | not started |

## Layout

```
main.go                  calls cmd.Execute(), nothing else
cmd/                     cobra commands (serve)
app/rule/                rule domain: condition language, compile, evaluate
  controller/ service/ repository/
app/alert/               alert records
  controller/ repository/
app/stream/              ticks and per-symbol engine state
  controller/            POST /eval/ticks
  service/               the engine: symbol index, evaluation, commit
  repository/            rule and symbol state
internal/                config, database, server (router, middleware), httpx, id
```

## How it works

**Rules compile once.** `rule.Compile` turns the JSON condition into a tree of
`all` / `any` groups and comparisons, with an error that names the exact path to
fix (`condition.all[1].any[0].op: unknown operator "between"; use one of: ...`).
Operands and operators each live in one registry
(`operandKinds` in [operand.go](app/rule/operand.go), `operators` in
[operator.go](app/rule/operator.go)); adding one does not touch anything else.

**How rules are found for a tick.** The engine keeps a map from symbol to a
`book` holding only the streaming rules that watch that symbol. A tick locks its
symbol's book (which keeps that symbol's ticks in order), evaluates those rules
and nothing else.

**How duplicate alerts are prevented.** Each rule keeps, per symbol, whether its
condition was true last time (`State.Active`) and the previous values of its
crossing comparisons. It fires only on a false→true edge. The alerts a batch of
ticks produces and the state changes that go with them are written in **one
SQLite transaction**, so after `kill -9` the engine either has both (and will not
fire again) or neither (and the tick is reprocessed). SQLite runs in WAL mode,
which keeps every committed transaction across a process crash.

**One path for every tick.** `POST /eval/ticks` and the live feed both call
`Engine.Process`. A batch with an out-of-order tick is rejected before anything
is applied.

**How credits are spent.** Not yet: no Twelve Data calls are made so far.
