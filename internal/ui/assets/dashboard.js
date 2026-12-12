"use strict";

const byID = id => document.getElementById(id);
const operators = {
  gt: "is above", gte: "is at least", lt: "is below", lte: "is at most",
  crosses_above: "crosses above", crosses_below: "crosses below"
};

function element(tag, className = "", ...children) {
  const node = document.createElement(tag);
  node.className = className;
  node.append(...children);
  return node;
}

function button(label, action, className) {
  const node = element("button", className, label);
  node.type = "button";
  node.onclick = action;
  return node;
}

function select(label, options) {
  const node = element("select");
  node.setAttribute("aria-label", label);
  for (const [key, text] of Object.entries(options)) node.add(new Option(text, key));
  return node;
}

function input(label, placeholder, type = "text") {
  const node = element("input");
  node.setAttribute("aria-label", label);
  Object.assign(node, { type, placeholder, required: true });
  return node;
}

function operand(side, initial) {
  const kind = select(side + " operand", {
    price: "Price", value: "Value", indicator: "Indicator", field: "Fundamental"
  });
  kind.value = initial;
  const details = element("div", "details");
  const number = input(side + " value", "0.00", "number");
  number.step = "any";
  const field = input("Field path", "Endpoint.field");
  field.setAttribute("list", "fields");
  const name = select("Indicator", {
    rsi: "RSI", sma: "SMA", ema: "EMA", roc: "ROC", macd: "MACD", bbands: "Bollinger bands"
  });
  const interval = select("Interval", {"1day":"1 day", "1h":"1 hour", "5min":"5 min", "1min":"1 min"});
  const period = input("Time period", "Period", "number");
  Object.assign(period, { min: 1, max: 1000, value: 14 });
  const output = input("Indicator output", "Output (optional)");
  output.required = false;

  function update() {
    details.replaceChildren();
    if (kind.value === "field") details.append(field);
    if (kind.value === "value") details.append(number);
    if (kind.value === "indicator") {
      details.append(name, interval);
      if (name.value !== "macd") details.append(element("label", "", "Period", period));
      if (["macd", "bbands"].includes(name.value)) details.append(output);
    }
  }
  kind.onchange = name.onchange = update;
  update();

  function read() {
    switch (kind.value) {
      case "price": return { price: {} };
      case "value": return { value: number.valueAsNumber };
      case "field": return { field: field.value.trim() };
      case "indicator": {
        const indicator = { name: name.value, interval: interval.value };
        if (details.contains(period)) indicator.time_period = period.valueAsNumber;
        if (details.contains(output) && output.value.trim()) indicator.output = output.value.trim();
        return { indicator };
      }
    }
  }
  return { node: element("div", "", kind, details), read };
}

function comparison() {
  const left = operand("Left", "price");
  const op = select("Comparison", operators);
  const right = operand("Right", "value");
  return {
    node: element("div", "comparison", left.node, op, right.node),
    read: () => ({ left: left.read(), op: op.value, right: right.read() })
  };
}

function group() {
  const match = select("Match conditions", { all: "All conditions", any: "Any condition" });
  const list = element("div");
  const children = new Set();
  function add(child) {
    children.add(child);
    const remove = button("×", () => {
      children.delete(child);
      row.remove();
    }, "remove");
    remove.setAttribute("aria-label", "Remove " + (child.node.classList.contains("group") ? "group" : "condition"));
    const row = element("div", "child", child.node, remove);
    list.append(row);
  }
  add(comparison());
  const node = element("div", "group",
    element("div", "match", "Match", match), list,
    button("+ Condition", () => add(comparison())),
    button("+ Group", () => add(group())));
  return { node, read: () => ({ [match.value]: Array.from(children, child => child.read()) }) };
}

function describeOperand(value) {
  if (value.price) return "Price";
  if (value.field) return value.field;
  if (!value.indicator) return String(value.value);
  const { name, interval, ...params } = value.indicator;
  return [name.toUpperCase(), interval, ...Object.entries(params).map(([k,v]) => k + "=" + v)].join(" ");
}

function describe(condition) {
  const items = condition.all || condition.any;
  if (!items) return [describeOperand(condition.left), operators[condition.op], describeOperand(condition.right)].join(" ");
  if (items.length === 1) return describe(items[0]);
  return "(" + items.map(describe).join(condition.all ? " AND " : " OR ") + ")";
}

const requested = new URLSearchParams(location.search).get("user")?.trim();
const trader = requested && !/[/\\]|^\.{1,2}$/.test(requested) ? requested : "demo";
byID("user").value = byID("trader").textContent = trader;

async function request(path, options) {
  const response = await fetch("/users/" + encodeURIComponent(trader) + path, options);
  if (response.status === 204) return;
  const body = await response.json();
  if (!response.ok) throw new Error(body.error || response.statusText);
  return body;
}

let root = group();
byID("conditions").append(root.node);
byID("builder").oninput = () => { byID("result").textContent = ""; };
byID("builder").onsubmit = async event => {
  event.preventDefault();
  const result = byID("result");
  const draft = {
    symbols: byID("symbols").value.split(",").map(s => s.trim()),
    name: byID("name").value.trim(),
    condition: root.read()
  };
  byID("create").disabled = true;
  result.textContent = "Saving…";
  try {
    await request("/rules", {
      method: "POST", headers: {"Content-Type":"application/json"}, body: JSON.stringify(draft)
    });
    result.textContent = "Rule created.";
    byID("symbols").value = byID("name").value = "";
    root = group();
    byID("conditions").replaceChildren(root.node);
    await loadRules();
  } catch (error) {
    result.textContent = error.message;
  } finally {
    byID("create").disabled = false;
  }
};

function alertValues(alert) {
  return Object.entries(alert.values || {}).map(([k,v]) => k + " " + v).join(" · ");
}

function backtest(ruleID) {
  const days = input("Trading days", "30", "number");
  Object.assign(days, { min: 1, max: 1000, step: 1, value: 30 });
  const run = element("button", "", "Run backtest");
  const form = element("form", "window", element("label", "", "Trading days", days), run);
  const status = element("p");
  status.setAttribute("role", "status");
  const results = element("ol");
  form.onsubmit = async event => {
    event.preventDefault();
    const n = days.valueAsNumber;
    days.disabled = run.disabled = true;
    status.textContent = "Checking closed daily candles…";
    results.replaceChildren();
    try {
      const { alerts } = await request("/rules/" + encodeURIComponent(ruleID) + "/backtest?days=" + n);
      const count = alerts.length;
      status.textContent = (count || "No") + (count === 1 ? " trigger" : " triggers") +
        " in the last " + n + (n === 1 ? " trading day." : " trading days.");
      for (const alert of alerts) {
        results.append(element("li", "", element("b", "", alert.symbol),
          " · " + alert.triggered_at, element("p", "", alertValues(alert))));
      }
    } catch (error) {
      status.textContent = error.message;
    } finally {
      days.disabled = run.disabled = false;
    }
  };
  return element("details", "", element("summary", "", "Backtest"), form, status, results);
}

const names = new Map();
let revision = 0;
async function loadRules() {
  const current = ++revision;
  try {
    const { rules } = await request("/rules");
    if (current !== revision) return;
    byID("rulesError").textContent = "";
    byID("count").textContent = rules.length;
    const list = byID("rules");
    list.replaceChildren();
    if (!rules.length) list.append(element("p", "empty", "Create your first rule to start watching symbols."));
    for (const rule of rules) {
      const title = rule.name || rule.symbols.join(", ");
      names.set(rule.rule_id, title);
      const remove = button("Delete", async () => {
        if (!confirm("Delete rule “" + title + "”?")) return;
        try {
          await request("/rules/" + encodeURIComponent(rule.rule_id), { method: "DELETE" });
          byID("result").textContent = "";
          await loadRules();
        } catch (error) {
          byID("rulesError").textContent = error.message;
        }
      }, "remove");
      const entry = element("article", "", element("div", "row", element("b", "", title), remove));
      if (rule.name) entry.append(element("strong", "symbols", rule.symbols.join(", ")));
      entry.append(element("p", "", describe(rule.condition)), backtest(rule.rule_id));
      list.append(entry);
    }
    renderAlerts();
  } catch (error) {
    if (current === revision) byID("rulesError").textContent = error.message;
  }
}
byID("refresh").onclick = loadRules;

const alerts = new Map();
function renderAlerts() {
  const list = byID("alerts");
  list.replaceChildren();
  if (!alerts.size) list.append(element("p", "empty", "No alerts yet. New triggers will appear here."));
  for (const alert of Array.from(alerts.values()).reverse()) {
    list.append(element("article", "",
      element("div", "row", element("b", "symbols", alert.symbol),
        element("small", "", new Date(alert.triggered_at).toLocaleString())),
      names.get(alert.rule_id) || alert.rule_id, element("p", "", alertValues(alert))));
  }
}

let since = "";
async function poll() {
  const status = byID("status");
  try {
    const body = await request("/alerts?since=" + encodeURIComponent(since), {signal: AbortSignal.timeout(10000)});
    const previous = alerts.size;
    // The cursor is inclusive. Keep the server timestamp and deduplicate by ID.
    for (const alert of body.alerts) {
      alerts.set(alert.alert_id, alert);
      since = alert.detected_at;
    }
    if (!byID("alerts").childElementCount || alerts.size !== previous) renderAlerts();
    status.textContent = "● Live · 3s";
    status.className = "live";
  } catch (error) {
    status.textContent = "Retrying · " + error.message;
    status.className = "remove";
  }
  setTimeout(poll, 3000);
}

loadRules();
poll();
