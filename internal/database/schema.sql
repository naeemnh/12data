-- Times are unix nanoseconds in UTC.

CREATE TABLE IF NOT EXISTS rules (
    rule_id    TEXT PRIMARY KEY,
    user_id    TEXT NOT NULL,
    name       TEXT NOT NULL,
    symbols    TEXT NOT NULL, -- JSON array
    condition  TEXT NOT NULL, -- JSON, as submitted
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS rules_by_user ON rules (user_id, created_at);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id     TEXT PRIMARY KEY,
    user_id      TEXT NOT NULL,
    rule_id      TEXT NOT NULL,
    symbol       TEXT NOT NULL,
    triggered_at INTEGER NOT NULL,
    detected_at  INTEGER NOT NULL,
    vals         TEXT NOT NULL -- JSON object
);
CREATE INDEX IF NOT EXISTS alerts_by_user ON alerts (user_id, detected_at);

-- Per rule and symbol: whether the condition is currently true, and previous
-- values of crossing comparisons. Written in the same transaction as the
-- alerts it produces, which is what keeps alerts from repeating on restart.
CREATE TABLE IF NOT EXISTS rule_state (
    rule_id TEXT NOT NULL,
    symbol  TEXT NOT NULL,
    state   TEXT NOT NULL, -- JSON rule.State
    PRIMARY KEY (rule_id, symbol)
);

-- Per symbol: the timestamp of the last processed tick.
CREATE TABLE IF NOT EXISTS symbol_state (
    symbol       TEXT PRIMARY KEY,
    last_tick_at INTEGER NOT NULL
);

-- Open candles and running indicators share the tick transaction.
CREATE TABLE IF NOT EXISTS stream_frames (
    symbol TEXT PRIMARY KEY,
    frames TEXT NOT NULL
);

-- Closed candles of EVAL: symbols, which have no API history: a rule added
-- later is seeded from them. Rows are added as candles close, in the tick
-- transaction, and at most stream.HistoryCap are kept per symbol and interval.
CREATE TABLE IF NOT EXISTS eval_candles (
    symbol   TEXT NOT NULL,
    interval TEXT NOT NULL,
    start    INTEGER NOT NULL,
    open     REAL NOT NULL,
    high     REAL NOT NULL,
    low      REAL NOT NULL,
    close    REAL NOT NULL,
    PRIMARY KEY (symbol, interval, start)
) WITHOUT ROWID;
