// LLModelRouter admin UI — vanilla JS, no build step, no dependencies.
import { h, icon, brandMark, fmtInt, fmtShort, fmtMs, fmtUSD, fmtMoneyTick, fmtDay, addDays, dayRange, ago, fmtDuration, clock, hostOf, median } from "./dom.js";
import { stackedBars, hbars, sparkline, meter, splitBar, disposeCharts } from "./charts.js";

const SAVED = "__saved__";
// Saved backend keys come back as "__saved__:<fingerprint>"; send them back unchanged.
const isSavedKey = (v) => v === SAVED || (typeof v === "string" && v.startsWith(SAVED + ":"));
const POLL_MS = 5000;
const app = document.getElementById("app");

// ---------------------------------------------------------------- storage
const store = {
  get key() {
    try { return sessionStorage.getItem("mr.key") || localStorage.getItem("mr.key") || ""; } catch { return ""; }
  },
  setKey(k, remember) {
    try {
      sessionStorage.setItem("mr.key", k);
      if (remember) localStorage.setItem("mr.key", k);
      else localStorage.removeItem("mr.key");
    } catch {}
  },
  clearKey() {
    try { sessionStorage.removeItem("mr.key"); localStorage.removeItem("mr.key"); } catch {}
  },
  get(k, d) { try { return localStorage.getItem("mr." + k) ?? d; } catch { return d; } },
  set(k, v) { try { localStorage.setItem("mr." + k, v); } catch {} },
};

// -------------------------------------------------------------------- api
class AuthError extends Error {}

// Config changes carry the version of config.json they were made from
// (If-Match: the ETag of the config last loaded, or the one a form was opened
// with), so an edit from an older view can't undo another admin's: the
// router answers 412 and nothing changes.
const configWrites = new Set(["PUT /admin/config", "POST /admin/config/restore"]);

// setRole records whether this sign-in is the admin's or a viewer's
// (read-only: viewer_key). The body class hides every control that changes
// something (.admin-only); the server refuses them anyway.
function setRole(role) {
  S.role = role === "viewer" ? "viewer" : "admin";
  document.body.classList.toggle("viewer", S.role === "viewer");
}

async function api(method, path, body, ifMatch) {
  if (S.role === "viewer" && method !== "GET") throw new Error("This is a read-only sign-in: sign in with the admin key to change anything.");
  const headers = { Authorization: "Bearer " + store.key };
  if (body !== undefined) headers["Content-Type"] = "application/json";
  const write = configWrites.has(method + " " + path);
  const tag = ifMatch ?? S.configEtag;
  if (write && tag) headers["If-Match"] = tag;
  // Bounded: a request the network or a stuck server never answers fails
  // instead of holding up the refresh it belongs to (and polling with it).
  // Writes get longer (a config change can wait on a busy resource group).
  const limitMs = method === "GET" ? 30000 : 90000;
  let res;
  try {
    res = await fetch(path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body), signal: AbortSignal.timeout(limitMs) });
  } catch (e) {
    if (e && e.name === "TimeoutError") throw new Error(`The router didn't answer within ${limitMs / 1000} s.`);
    throw e;
  }
  let data = null;
  try { data = await res.json(); } catch {}
  const role = res.headers.get("X-LLModelRouter-Role");
  if (role && role !== S.role) setRole(role);
  if (res.status === 401) throw new AuthError(data?.error?.message || "Unauthorized");
  // A write answers with the new config: it and its ETag are published
  // together, and any refresh that started before it is stale (loadAll).
  if (write && res.ok && res.headers.get("ETag")) { S.configEtag = res.headers.get("ETag"); appliedSeq = ++loadSeq; }
  if (method === "GET" && path === "/admin/config" && res.ok) return { config: data, etag: res.headers.get("ETag") || "" };
  if (res.status === 412 && write) {
    refresh(true); // load the current config
    const e = new Error("The config changed since this view was loaded (another admin, or an edit to config.json). It has been reloaded: apply your change again.");
    e.conflict = true;
    throw e;
  }
  if (!res.ok) throw new Error(data?.error?.message || `Request failed (HTTP ${res.status})`);
  // Applied, but not yet safe from a power loss (the data directory couldn't
  // be synced): the change works now, and the server says what could undo it.
  if (data && data.durable === false) toast(data.warning || "Applied, but not yet safe from a power loss: the server couldn't sync its data directory (retried every 30 s).", "warn");
  return data;
}

// ------------------------------------------------------------------ state
const S = {
  status: null, usage: null, costs: null, keys: [], config: null, configEtag: "", metrics: { servers: [] }, history: [], online: true,
  range: Number(store.get("range", 30)) || 30,
  group: store.get("group", "user"),
  metric: store.get("metric", "tokens"),
  insights: [], snoozed: [], coverage: null, showSnoozed: false,
  req: { user: "", model: "", errors: false, live: true, open: null, snapshot: null, limit: 50, mode: "live" },
  hist: { from: "", to: "", user: "", model: "", status: "", q: "", results: [], more: false, next: "", loading: false, ran: false, error: "" },
  act: { entries: [], q: "", action: "", loading: false, ran: false, error: "" },
  exp: { list: [], loading: false, ran: false, error: "" },
  bat: { list: [], loading: false, ran: false, error: "" },
  rpl: { list: [], loading: false, ran: false, error: "", model: "", target: "", count: 100 },
  rep: { days: 30, resp: null, loading: false, ran: false, error: "", poll: null, seq: 0 },
  fb: null,
  colors: { user: new Map(), model: new Map(), person: new Map() },
};

// Refreshes can overlap (polling, a forced one after a save): each is
// numbered, and one that finishes after a newer one (or after a config
// write) is dropped, so the config shown and the ETag it is saved against
// always belong together.
let loadSeq = 0, appliedSeq = 0;

async function loadAll() {
  const seq = ++loadSeq;
  const days = Math.max(S.range, 30);
  const [status, usage, keys, config, metrics, history, insights, costs] = await Promise.all([
    api("GET", "/admin/status"),
    api("GET", "/admin/usage?days=" + days),
    api("GET", "/admin/keys"),
    api("GET", "/admin/config"),
    api("GET", "/admin/metrics"),
    api("GET", "/admin/config/history"),
    api("GET", "/admin/insights").catch(() => ({ insights: [], snoozed: [], coverage: null })),
    api("GET", "/admin/costs?days=" + S.range).catch(() => null),
  ]);
  if (seq < appliedSeq) return; // a newer refresh, or a save, got there first
  appliedSeq = seq;
  Object.assign(S, { status, usage, keys: keys.keys || [], config: config.config, configEtag: config.etag, metrics, costs, history: history.versions || [], insights: insights.insights || [], snoozed: insights.snoozed || [], coverage: insights.coverage || null });
  assignColors();
}

const uniq = (a) => [...new Set(a)];

// Colors follow the entity: the first 8 users (key order) and models (config
// order) get fixed palette slots for the whole session; the rest are "Other".
// orderedFallbacks is the fallback list to save: the saved ones still
// checked, in their saved order (the order failover tries them), then the
// newly checked ones in the order shown.
function orderedFallbacks(prev, checked) {
  const kept = (prev || []).filter((n) => checked.includes(n));
  return [...kept, ...checked.filter((n) => !kept.includes(n))];
}

// modelFromForm builds the model to save: the model the form was opened
// from (null for a new one) with the fields the form edits replaced by the
// form's values (form), a field the form left empty removed. Everything the
// form doesn't show (media_tokens, cap_field, stream_usage, request_tokens,
// settings added later) is kept as it was.
function modelFromForm(existing, form) {
  const edited = ["name", "backends", "fallbacks", "pricing", "reference_model", "reference_pricing", "defaults", "overrides", "max_output_tokens", "max_prompt_tokens", "canary", "shadow"];
  const out = { ...(existing || {}) };
  for (const k of edited) delete out[k];
  return { name: form.name, ...out, ...form };
}

// paidPricing: a per-token price that charges something (the server's paid()).
const paidPricing = (p) => !!p && (p.input > 0 || p.output > 0 || p.cached_input > 0);
const priceText = (p) => `$${p.input} in · $${p.output} out per 1M`;

// cloudPriceOf is the cloud price model m's traffic is compared with on the
// Costs page: its reference_model's pricing (the one price, kept on the
// model that charges it), or its own reference_pricing; null: none.
function cloudPriceOf(m) {
  if (!m.reference_model) return m.reference_pricing || null;
  const r = S.config.models.find((x) => x.name === m.reference_model);
  return r && paidPricing(r.pricing) ? r.pricing : null;
}

// retargetReferences updates the models compared with the priced model
// `name` (reference_model): to its new name `to`, or, when it is deleted or
// loses its price (to null), to a copy of its last price (reference_pricing),
// so their comparison carries on. Returns the models and the names that now
// keep their own copy.
function retargetReferences(models, name, to, price) {
  const copied = [];
  const out = models.map((m) => {
    if (m.reference_model !== name) return m;
    const c = { ...m };
    delete c.reference_model;
    if (to) c.reference_model = to;
    else if (price) { c.reference_pricing = { input: price.input, output: price.output }; copied.push(m.name); }
    return c;
  });
  return [out, copied];
}

// keptFields returns the settings of a backend that the model form doesn't
// show (config.json only), for saving it again: prev is the backend the form
// row was opened from (null for a new row). Settings tied to the server
// (metrics, resource group) are dropped when the row's URL changed.
function keptFields(prev, url) {
  if (!prev) return {};
  const same = prev.url === url;
  const out = {};
  if (same && prev.metrics) out.metrics = prev.metrics;
  if (same && prev.metrics_url) out.metrics_url = prev.metrics_url;
  if (same && prev.resource_group) out.resource_group = prev.resource_group;
  if (prev.cap_field) out.cap_field = prev.cap_field;
  if (prev.unsupported && prev.unsupported.length) out.unsupported = prev.unsupported;
  if (prev.endpoints && prev.endpoints.length) out.endpoints = prev.endpoints;
  if (prev.context_tokens) out.context_tokens = prev.context_tokens;
  if (prev.organization) out.organization = prev.organization;
  if (prev.project) out.project = prev.project;
  // The account its stored Responses state belongs to: dropping it would
  // make that state unknown to the ownership check (see state_domain).
  if (prev.state_domain) out.state_domain = prev.state_domain;
  if (prev.hosted_resources) out.hosted_resources = true;
  if (same && prev.provider_tools) out.provider_tools = true; // trust in that provider: not carried to another server
  if (same && prev.auth_probe) out.auth_probe = true; // tokens spent on that provider: not carried to another server
  if (same && prev.tokenizer) out.tokenizer = prev.tokenizer; // that server's engine: another may run something else
  if (same && prev.engine_fields && prev.engine_fields.length) out.engine_fields = prev.engine_fields; // trust in that engine: not carried to another server
  if (same && prev.lenient_finish) out.lenient_finish = true; // that server's engine leaves finish_reason out: another may not
  if (prev.weak_key_ok) out.weak_key_ok = true; // a short key, accepted on purpose
  if (prev.check_model !== undefined) out.check_model = prev.check_model; // false: its model list doesn't decide /ready
  return out;
}

function assignColors() {
  const users = [...S.keys.map((k) => k.name), ...uniq(S.usage.series.map((r) => r.user)).sort()];
  const models = [...S.config.models.map((m) => m.name), ...uniq(S.usage.series.map((r) => r.model)).sort()];
  for (const u of users) if (!S.colors.user.has(u)) S.colors.user.set(u, S.colors.user.size);
  for (const m of models) if (!S.colors.model.has(m)) S.colors.model.set(m, S.colors.model.size);
  const people = uniq(S.usage.series.map(personOf)).sort();
  for (const p of people) if (!S.colors.person.has(p)) S.colors.person.set(p, S.colors.person.size);
}

// personOf is who a usage row is for, behind a shared key:
// its end user, or the key's name when the client sent none.
const personOf = (r) => r.end_user || `${r.user} (no person sent)`;
// groupOf is the name a row is grouped under on the Usage page.
const groupOf = (kind, r) => (kind === "user" ? r.user : kind === "person" ? personOf(r) : r.model);
const anyPerson = () => S.usage.series.some((r) => r.end_user);
function colorCls(kind, name) {
  const i = S.colors[kind].get(name);
  return i == null || i >= 8 ? "c0" : "c" + (i + 1);
}

const rowsIn = (n) => {
  const since = addDays(S.usage.today, -(n - 1));
  return S.usage.series.filter((r) => r.day >= since);
};
const metricOf = (metric) => (r) => (metric === "requests" ? r.requests : metric === "cost" ? r.cost || 0 : r.total_tokens);
const anyCost = () => S.usage.series.some((r) => r.cost > 0) || S.config.models.some((m) => paidPricing(m.pricing));
const metricFmt = (metric) => (metric === "cost" ? fmtUSD : fmtInt);

function pivot(rows, days, kind, metric) {
  const val = metricOf(metric);
  const idx = new Map(days.map((d, i) => [d, i]));
  const by = new Map();
  for (const r of rows) {
    const i = idx.get(r.day);
    if (i == null) continue;
    const raw = groupOf(kind, r);
    const cls = colorCls(kind, raw);
    const name = cls === "c0" ? "Other" : raw;
    if (!by.has(name)) by.set(name, { name, cls, values: new Array(days.length).fill(0), order: cls === "c0" ? 99 : S.colors[kind].get(raw) });
    by.get(name).values[i] += val(r);
  }
  return [...by.values()].filter((x) => x.values.some((v) => v > 0)).sort((a, b) => a.order - b.order);
}

function sumRows(rows) {
  const t = { requests: 0, errors: 0, prompt: 0, completion: 0, total: 0, cost: 0, costPartial: 0 };
  for (const r of rows) {
    t.requests += r.requests; t.errors += r.errors;
    t.prompt += r.prompt_tokens; t.completion += r.completion_tokens; t.total += r.total_tokens; t.cost += r.cost || 0;
    t.costPartial += r.cost_partial || 0;
  }
  return t;
}

// costText shows a total cost, as a lower bound when some of its requests ran
// priced work that couldn't be priced (cost_partial).
const costText = (t) => (t.costPartial ? "≥ " : "") + fmtUSD(t.cost);
// boundText prefixes an amount that is a bound, not exact: some of the
// requests behind it have incomplete cost (cost_partial). Spend is then at
// least the amount ("≥ "), a saving at most ("≤ ").
const boundText = (sign, partial) => (partial > 0 ? sign : "");
const partialNote = (t) => `${fmtInt(t.costPartial)} request${t.costPartial === 1 ? "" : "s"} with unpriced work (failed attempts that may have run, or usage without a split): the real cost is higher`;

// ------------------------------------------------------------- utilities
function toast(msg, kind = "ok") {
  const cls = { error: "crit", warn: "warn" }[kind] || "";
  const el = h("div", { class: "toast " + cls }, icon(kind === "ok" ? "check" : "alertCircle"), msg);
  document.getElementById("toasts").append(el);
  setTimeout(() => el.remove(), { error: 6000, warn: 12000 }[kind] || 2800);
}

async function copy(text) {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
    } else {
      // Plain-HTTP LAN pages have no Clipboard API; fall back to a hidden textarea.
      const ta = h("textarea", { class: "sr", readonly: true });
      ta.value = text;
      ta.style.position = "fixed"; ta.style.opacity = "0"; ta.style.top = "0";
      document.body.append(ta);
      ta.select();
      const ok = document.execCommand("copy");
      ta.remove();
      if (!ok) throw new Error("copy failed");
    }
    toast("Copied to clipboard");
  } catch {
    toast("Couldn't copy — select the text and copy it manually", "error");
  }
}

function copyBtn(getText, label = "") {
  return h("button", { class: "btn sm copy" + (label ? "" : " icon-only"), type: "button", title: "Copy", "aria-label": "Copy", onclick: () => copy(typeof getText === "function" ? getText() : getText) }, icon("copy"), label);
}

function seg(options, value, onChange, label) {
  const el = h("div", { class: "seg", role: "group", "aria-label": label || "" });
  for (const o of options) {
    el.append(h("button", { type: "button", "aria-pressed": String(o.v === value), onclick: () => onChange(o.v) }, o.label));
  }
  return el;
}

// A destructive button that needs a second click within 3s.
function confirmBtn(label, armedLabel, onConfirm, cls = "btn sm danger", ic = "trash") {
  const b = h("button", { class: cls, type: "button" }, icon(ic), label);
  let timer = null;
  b.addEventListener("click", async () => {
    if (!b.classList.contains("armed")) {
      b.classList.add("armed");
      b.replaceChildren(icon("alert"), armedLabel);
      timer = setTimeout(() => { b.classList.remove("armed"); b.replaceChildren(icon(ic), label); }, 3000);
      return;
    }
    clearTimeout(timer);
    b.disabled = true;
    await onConfirm();
  });
  return b;
}

function pageHead(title, desc, ...actions) {
  return h("div", { class: "page-head" }, h("div", {}, h("h1", {}, title), desc ? h("p", {}, desc) : null), actions.length ? h("div", { class: "head-actions" }, actions) : null);
}

function card(title, sub, body, extra) {
  return h("section", { class: "card" },
    title ? h("div", { class: "card-head" }, h("div", {}, h("h2", {}, title), sub ? h("div", { class: "sub" }, sub) : null), extra || null) : null,
    h("div", { class: "card-body" }, body));
}

function tableCard(head, rows, emptyText) {
  const t = h("table", { class: "table" }, h("thead", {}, h("tr", {}, head)), h("tbody", {}, rows.length ? rows : h("tr", {}, h("td", { class: "muted", colspan: head.length }, emptyText))));
  return h("div", { class: "table-wrap" }, t);
}

const who = (kind, name) => h("span", { class: "who" }, h("i", { class: "dot " + colorCls(kind, name) }), h("span", {}, name));

function backendState(st) {
  if (!st) return { cls: "", icon: "circle", label: "Pending" };
  if (st.disabled) return { cls: "", icon: "pause", label: "Disabled" };
  if (st.auth_failed) return { cls: "crit", icon: "alertCircle", label: "Key refused" };
  if (st.health === "down") return { cls: "crit", icon: "alertCircle", label: "Down" };
  if (st.model_missing) return { cls: "warn", icon: "alert", label: "Model missing" };
  if (st.cooling_seconds > 0) return { cls: "warn", icon: "clock", label: `Cooling ${st.cooling_seconds}s` };
  if (st.consecutive_failures > 0) return { cls: "crit", icon: "alert", label: "Failing" };
  if (st.not_ready === "model_unverified") return { cls: "warn", icon: "alert", label: "Model unverified" };
  if (st.health === "up" || st.requests > 0) return { cls: "good", icon: "check", label: "Healthy" };
  return { cls: "", icon: "clock", label: "Checking" };
}
const serverState = (snap) => backendState({ health: snap.health });
const n1 = (v, d = 1) => (v == null ? "—" : v >= 100 ? Math.round(v).toLocaleString("en-US") : v.toFixed(d).replace(/\.0$/, ""));
const pct = (v) => (v == null ? "—" : Math.round(v * 100) + "%");
const engineName = (e) => ({ vllm: "vLLM", llamacpp: "llama.cpp", sglang: "SGLang", none: "No engine metrics" })[e] || "Detecting…";
// meteredEngine: an engine whose /metrics the router reads (load, KV cache, speed).
const meteredEngine = (e) => e === "vllm" || e === "llamacpp" || e === "sglang";
// latencyEngine: one that exports latency histograms (first token, between tokens).
const latencyEngine = (e) => e === "vllm" || e === "sglang";

// Short live summary for a backend row: queue, KV cache and throughput.
function liveLine(st, cfg) {
  const tier = [];
  if (cfg && cfg.priority) tier.push(`priority ${cfg.priority}`);
  if (cfg && cfg.max_load) tier.push(`spills over at ${cfg.max_load}`);
  if (cfg && cfg.max_concurrent) tier.push(`max ${cfg.max_concurrent} at once`);
  if (st && st.disabled) return [st.drained ? "drained — nothing in flight, safe to stop" : `draining — ${st.inflight} in flight, no new requests`, ...tier].join(" · ");
  if (st && st.model_missing && st.health !== "down") return ["The server is up but doesn't list this model (or said it doesn't have it): requests go elsewhere", ...tier].join(" · ");
  if (st && st.not_ready === "model_unverified") return ["The server is up, but listed no models, and nothing has shown this one since (a model list or a successful request): not counted by /ready, requests still go to it", ...tier].join(" · ");
  if (st && st.auth_failed && st.health !== "down") return ["The backend refused the router's api_key (HTTP 401): check it in the model's settings", ...tier].join(" · ");
  if (!st || st.health === "down") return [st && st.health_error ? `Health check: ${st.health_error}` : "", ...tier].filter(Boolean).join(" · ");
  const parts = [...tier];
  if (st.gen_tps != null) parts.push(`${n1(st.gen_tps)} tok/s`);
  if (st.waiting != null) parts.push(`${st.waiting} queued`);
  if (st.kv_cache != null) parts.push(`KV ${pct(st.kv_cache)}`);
  return parts.join(" · ");
}
const pill = (s) => h("span", { class: "pill " + s.cls }, icon(s.icon), s.label);

function statusPill(code) {
  if (code >= 200 && code < 300) return pill({ cls: "good", icon: "check", label: String(code) });
  if (code === 499) return pill({ cls: "", icon: "x", label: "Cancelled" });
  if (code === 429) return pill({ cls: "warn", icon: "clock", label: "429" });
  if (code >= 400 && code < 500) return pill({ cls: "warn", icon: "alert", label: String(code) });
  return pill({ cls: "crit", icon: "alertCircle", label: String(code || "ERR") });
}

function emptyState(ic, title, text, action) {
  return h("div", { class: "card empty" }, h("div", { class: "icon-wrap" }, icon(ic)), h("h3", {}, title), h("p", {}, text), action || null);
}

const baseURL = () => location.origin + "/v1";

// lit is a string as a quoted literal (JSON, which Python reads the same);
// sh is one single-quoted shell word. Model names may hold quotes or $:
// examples are built from them, never spliced in raw.
const lit = (s) => JSON.stringify(String(s));
const sh = (s) => "'" + String(s).replaceAll("'", "'\\''") + "'";

function snippets(key, model) {
  const base = baseURL();
  const payload = JSON.stringify({ model, messages: [{ role: "user", content: "Hello!" }] });
  return [
    { id: "python", label: "Python", code: `from openai import OpenAI\n\nclient = OpenAI(base_url=${lit(base)}, api_key=${lit(key)})\nresp = client.chat.completions.create(\n    model=${lit(model)},\n    messages=[{"role": "user", "content": "Hello!"}],\n)\nprint(resp.choices[0].message.content)` },
    { id: "curl", label: "curl", code: `curl ${sh(base + "/chat/completions")} \\\n  -H ${sh("Authorization: Bearer " + key)} \\\n  -H "Content-Type: application/json" \\\n  -d ${sh(payload)}` },
    { id: "env", label: "Environment", code: `export OPENAI_BASE_URL=${base}\nexport OPENAI_API_KEY=${key}` },
    { id: "owui", label: "Open WebUI", code: `Admin Panel → Settings → Connections → OpenAI API → +\n\nURL:  ${base}\nKey:  ${key}` },
    { id: "opencode", label: "OpenCode", code: `{\n  "$schema": "https://opencode.ai/config.json",\n  "provider": {\n    "llmodelrouter": {\n      "npm": "@ai-sdk/openai-compatible",\n      "name": "LLModelRouter",\n      "options": { "baseURL": "${base}", "apiKey": "${key}" },\n      "models": { ${lit(model)}: {} }\n    }\n  }\n}` },
  ];
}

function codeTabs(items) {
  let active = items[0].id;
  const tabs = h("div", { class: "tabs", role: "tablist" });
  const pre = h("pre");
  const wrap = h("div", {}, tabs, h("div", { class: "code" }, pre, copyBtn(() => items.find((i) => i.id === active).code)));
  const paint = () => {
    tabs.replaceChildren(...items.map((i) => h("button", { type: "button", role: "tab", "aria-selected": String(i.id === active), onclick: () => { active = i.id; paint(); } }, i.label)));
    pre.textContent = items.find((i) => i.id === active).code;
  };
  paint();
  return wrap;
}

// ------------------------------------------------------- drawer & modal
function openLayer(kind, { title, desc, body, foot, onClose, wide }) {
  const prevFocus = document.activeElement;
  const overlay = h("div", { class: "overlay" });
  const panel = h("div", { class: kind + (wide ? " wide" : ""), role: "dialog", "aria-modal": "true", "aria-label": title });
  const closeBtn = h("button", { class: "btn ghost sm icon-only", type: "button", "aria-label": "Close" }, icon("x"));
  panel.append(
    h("div", { class: kind + "-head" }, h("div", {}, h("h2", {}, title), desc ? h("p", {}, desc) : null), closeBtn),
    h("div", { class: kind + "-body" }, body),
    foot ? h("div", { class: kind + "-foot" }, foot) : null,
  );
  const close = () => {
    overlay.remove(); panel.remove();
    document.removeEventListener("keydown", onKey);
    onClose && onClose();
    prevFocus && prevFocus.focus && prevFocus.focus();
  };
  const onKey = (e) => { if (e.key === "Escape") close(); };
  overlay.addEventListener("click", close);
  closeBtn.addEventListener("click", close);
  document.addEventListener("keydown", onKey);
  document.body.append(overlay, panel);
  requestAnimationFrame(() => (panel.querySelector("input:not([type=hidden]), select, textarea, .secret .copy") || closeBtn).focus());
  return { close, panel };
}

function errorBanner() {
  const el = h("div", { class: "banner crit", hidden: true, role: "alert" });
  el.show = (msg) => { el.replaceChildren(icon("alertCircle"), h("div", {}, msg)); el.hidden = false; el.scrollIntoView({ block: "nearest" }); };
  el.clear = () => { el.hidden = true; };
  return el;
}

function field(label, control, hint, id) {
  if (id) control.id = id;
  return h("div", { class: "field" }, h("label", { for: id || null }, label), control, hint ? h("div", { class: "hint" }, hint) : null);
}

let uid = 0;
const nextId = (p) => `${p}-${++uid}`;

// ------------------------------------------------------------------ pages
const PAGES = {};

// ---- Overview
// accountingBanner says the usage history was found incomplete at a start
// (GET /admin/status accounting), and lets an admin
// acknowledge it once the files are repaired or the loss accepted.
function accountingBanner(acct) {
  const ack = confirmBtn("Acknowledge", "Confirm: quotas may undercount", async () => {
    try {
      await api("POST", "/admin/accounting/ack", {});
      toast("Acknowledged: priced models and quota keys are served again");
      refresh(true);
    } catch (e) { toast(e.message, "error"); refresh(true); }
  }, "btn sm admin-only", "check");
  return h("div", { class: "banner " + (acct.enforced ? "crit" : "warn") }, icon(acct.enforced ? "alertCircle" : "alert"), h("div", {},
    h("b", {}, "Usage history is incomplete. "),
    acct.enforced
      ? "With accounting: strict, priced models and keys with token quotas aren't served until this is acknowledged. "
      : "Token quotas may count less than was used (accounting: soft keeps serving). ",
    h("ul", { class: "hint" }, (acct.reasons || []).map((r) => h("li", { class: "mono" }, r))),
    h("div", { class: "row" }, ack, h("span", { class: "hint" }, "Repair or remove the unreadable rows first if you can; acknowledging accepts what was lost."))));
}

PAGES.overview = {
  title: "Overview",
  sig: () => JSON.stringify([S.status.accounting, S.insights, S.snoozed, S.showSnoozed, S.range, S.costs && S.costs.totals, S.usage.series, S.usage.recent.slice(0, 8), S.status.backends, S.status.inflight, S.keys.length, S.config.models.length, S.metrics.servers.map((x) => [x.snapshot, x.history.length])]),
  render() {
    const days = dayRange(S.usage.today, S.range);
    const rows = rowsIn(S.range);
    const t = sumRows(rows);
    const today = sumRows(S.usage.series.filter((r) => r.day === S.usage.today));
    const daily = (fn) => days.map((d) => rows.filter((r) => r.day === d).reduce((a, r) => a + fn(r), 0));
    const since = addDays(S.usage.today, -(S.range - 1));
    const streams = S.usage.recent.filter((r) => r.stream && r.ttft_ms > 0 && dayOfTs(r.ts) >= since);
    const ttft = median(streams.map((r) => r.ttft_ms));
    const uniqueBackends = uniqBackends();
    const healthy = uniqueBackends.filter((b) => b.health !== "down" && !(b.cooling_seconds > 0) && !(b.consecutive_failures > 0)).length;
    const engine = engineTotals();
    const errRate = t.requests ? (t.errors / t.requests) * 100 : 0;

    const rangeSeg = seg([{ v: 7, label: "7 days" }, { v: 30, label: "30 days" }, { v: 90, label: "90 days" }], S.range, setRange, "Date range");
    const out = h("div", { class: "page" },
      pageHead("Overview", `${S.config.models.length} model${S.config.models.length === 1 ? "" : "s"} · ${S.keys.length} key${S.keys.length === 1 ? "" : "s"} · all numbers for the last ${S.range} days`, rangeSeg));

    if (!S.config.models.length) {
      out.append(h("div", { class: "banner info" }, icon("zap"), h("div", {}, "No models yet. ", h("a", { href: "#/models" }, "Add your first model"), " to start routing requests.")));
    }
    const acct = S.status.accounting;
    if (acct && acct.degraded) out.append(accountingBanner(acct));

    const tile = (ic, label, value, unit, sub, spark) => h("div", { class: "card tile" },
      h("div", { class: "tile-label" }, icon(ic), label),
      h("div", { class: "tile-value" }, value, unit ? h("small", {}, unit) : null),
      h("div", { class: "tile-sub" }, sub),
      spark || null);

    out.append(h("div", { class: "grid g-tiles" },
      tile("activity", "Requests", fmtShort(t.requests), "", `${fmtInt(today.requests)} today`, sparkline(daily((r) => r.requests), "Requests per day")),
      tile("tokens", "Tokens", fmtShort(t.total), "", `${fmtShort(t.prompt)} in · ${fmtShort(t.completion)} out`, sparkline(daily((r) => r.total_tokens), "Tokens per day")),
      tile("alert", "Error rate", errRate.toFixed(errRate && errRate < 10 ? 1 : 0), "%", t.errors ? `${fmtInt(t.errors)} failed request${t.errors === 1 ? "" : "s"}` : "No failed requests"),
      tile("zap", "Generation", engine.metered ? n1(engine.gen) : "—", engine.metered ? "tok/s" : "", engine.metered ? `${n1(engine.prompt)} tok/s prompt · live from engines` : "No engine metrics yet", engine.metered ? sparkline(engine.hist, "Generated tokens per second, last hour") : null),
      tile("gauge", "In flight now", String(S.status.inflight), "", engine.metered ? `${engine.waiting} queued on engines · ${healthy}/${uniqueBackends.length} healthy` : uniqueBackends.length ? `${healthy} of ${uniqueBackends.length} backend${uniqueBackends.length === 1 ? "" : "s"} healthy` : "No backends configured"),
      S.costs && S.costs.totals.compared ? tile("trend", S.costs.totals.saved >= 0 ? "Saved" : "Over cloud price", boundText(S.costs.totals.saved >= 0 ? "≤ " : "≥ ", S.costs.totals.cost_partial) + money(Math.abs(S.costs.totals.saved)), "", h("span", {}, `vs cloud prices · `, h("a", { href: "#/costs" }, "Costs"))) : null,
      tile("timer", "First token", ttft == null ? "—" : fmtMs(ttft).split(" ")[0], ttft == null ? "" : fmtMs(ttft).split(" ")[1], streams.length ? `median of ${streams.length} recent stream${streams.length === 1 ? "" : "s"}` : "No streamed requests yet"),
    ));

    if (S.insights.length || S.snoozed.length) out.append(adviceCard(3));

    out.append(card("Tokens by user", `Daily, last ${S.range} days`, stackedBars({
      days, series: pivot(rows, days, "user", "tokens"), fmt: fmtShort, unit: "tokens", emptyText: "No token usage in this range yet",
    })));

    const byModel = new Map();
    for (const r of rows) byModel.set(r.model, (byModel.get(r.model) || 0) + r.total_tokens);
    const top = [...byModel.entries()].sort((a, b) => b[1] - a[1]).slice(0, 6).map(([name, value]) => ({ name, value }));

    const backendRows = uniqueBackends.map((b) => h("tr", {},
      h("td", {}, pill(backendState(b))),
      h("td", {}, h("span", { class: "mono" }, b.model)),
      h("td", { class: "muted" }, h("span", { class: "truncate mono" }, hostOf(b.url))),
      h("td", { class: "num" }, b.kv_cache == null ? h("span", { class: "muted" }, "—") : pct(b.kv_cache)),
      h("td", { class: "num" }, String(b.inflight))));
    out.append(h("div", { class: "grid g-2" },
      card("Top models", "Tokens, last " + S.range + " days", hbars(top, fmtShort, "No model usage yet")),
      h("section", { class: "card" },
        h("div", { class: "card-head" }, h("div", {}, h("h2", {}, "Backends"), h("div", { class: "sub" }, "Health checks every 5s")), h("a", { class: "btn ghost sm", href: "#/backends" }, "Details", icon("arrowRight"))),
        h("div", { class: "card-body" }, tableCard([h("th", {}, "State"), h("th", {}, "Model"), h("th", {}, "Host"), h("th", { class: "num" }, "KV cache"), h("th", { class: "num" }, "In flight")], backendRows, "No backends configured")))));

    out.append(h("section", { class: "card" },
      h("div", { class: "card-head" }, h("div", {}, h("h2", {}, "Recent requests")), h("a", { class: "btn ghost sm", href: "#/requests" }, "View all", icon("arrowRight"))),
      h("div", { class: "card-body" }, requestTable(S.usage.recent.slice(0, 8), false))));
    return out;
  },
};

// ---- Advice (GET /admin/insights): problems the router spotted in the last 24h
const ADVICE_SEV = {
  crit: { cls: "crit", icon: "alertCircle", label: "Act now" },
  warn: { cls: "warn", icon: "alert", label: "Worth fixing" },
  info: { cls: "", icon: "bulb", label: "Tip" },
};

// adviceCard is the 24-hour advice; with limit (the Overview), only the
// most urgent items and a link to the Advisor page for the rest.
function adviceCard(limit) {
  const shown = limit ? S.insights.slice(0, limit) : S.insights;
  const items = shown.map((ins) => adviceItem(ins, false));
  const snoozeToggle = !limit && S.snoozed.length ? h("button", { class: "btn ghost sm", type: "button", onclick: () => { S.showSnoozed = !S.showSnoozed; refresh(true); } },
    S.showSnoozed ? "Hide snoozed" : `${S.snoozed.length} snoozed`) : null;
  const more = limit ? h("a", { class: "btn ghost sm", href: "#/advisor" }, S.insights.length > limit ? `All ${S.insights.length} on the Advisor` : "Advisor", icon("arrowRight")) : null;
  const body = h("div", { class: "advice-list" },
    items.length ? items : h("p", { class: "muted" }, "Nothing needs attention right now."),
    !limit && S.showSnoozed ? S.snoozed.map((ins) => adviceItem(ins, true)) : null);
  return card("Advice", adviceSubtitle(S.coverage), body, h("div", { class: "row" }, snoozeToggle, more));
}

// adviceSubtitle names the span the advice read: 24 hours, or on a router
// busy enough to fill the Advisor's window (its newest requests only), what
// that window really covers.
function adviceSubtitle(cov) {
  if (!cov || !cov.truncated) return "What the router noticed in the last 24 hours, and how to fix it";
  const span = cov.hours < 1 ? `${Math.max(1, Math.floor(cov.hours * 60))} minutes` : `${cov.hours.toFixed(1)} hours`;
  return `What the router noticed in the last ${span} (its newest ${Number(cov.records).toLocaleString("en-US")} requests), and how to fix it`;
}

function adviceItem(ins, snoozed) {
  const sev = ADVICE_SEV[ins.severity] || ADVICE_SEV.info;
  const a = ins.action;
  const patchText = a ? Object.entries(a.patch).map(([k, v]) => `${k}: ${JSON.stringify(v)}`).join(", ") : "";
  const target = a && a.kind === "key" ? ` on key ${ins.user || a.key}` : a ? `${a.kind === "model" ? "" : a.kind === "overrides" ? " as an override" : " as a default"} on ${a.model}` : "";
  const apply = a && !snoozed ? confirmBtn(a.label, `Confirm: set ${patchText}${target}`,
    () => applyInsight(ins), "btn sm primary admin-only", "check") : null;
  const link = ins.link && !snoozed ? h("a", { class: "btn sm", href: ins.link }, "Open", icon("arrowRight")) : null;
  const snooze = h("button", { class: "btn ghost sm admin-only", type: "button", title: snoozed ? "Show this advice again" : "Hide this advice for 7 days",
    onclick: () => dismissInsight(ins, snoozed) }, snoozed ? "Restore" : "Snooze 7 days");
  return h("div", { class: "advice " + sev.cls + (snoozed ? " snoozed" : "") },
    h("div", { class: "advice-head" }, pill(sev), h("b", {}, ins.title),
      ins.model ? h("span", { class: "chip" }, ins.model) : null,
      ins.user && !ins.model ? h("span", { class: "chip" }, ins.user) : null),
    h("p", { class: "advice-detail" }, ins.detail),
    h("p", { class: "advice-sug" }, h("b", {}, "Fix: "), ins.suggestion),
    ins.evidence && ins.evidence.length ? h("div", { class: "chips" }, ins.evidence.map((e) => h("span", { class: "chip" }, e))) : null,
    h("div", { class: "row advice-actions" }, apply, link, snooze));
}

async function applyInsight(ins) {
  const a = ins.action;
  if (a.kind === "key") {
    // A key's limits: the keys API, which logs the change.
    try {
      await api("PATCH", `/admin/keys/${encodeURIComponent(a.key)}`, a.patch);
      toast(`${a.label} (saved; see Activity)`);
    } catch (e) { toast(e.message, "error"); }
    await refresh(true);
    if (S.rep.ran) loadReport();
    return;
  }
  const models = S.config.models.map((m) => (m.name !== a.model ? m : a.kind === "model" ? { ...m, ...a.patch } : { ...m, [a.kind]: { ...(m[a.kind] || {}), ...a.patch } }));
  try {
    await saveModels(models);
    toast(`${a.model}: ${a.label.toLowerCase()} (saved to config history)`);
  } catch (e) { toast(e.message, "error"); }
  refresh(true);
}

async function dismissInsight(ins, restore) {
  try {
    await api("POST", `/admin/insights/${encodeURIComponent(ins.id)}/dismiss`, restore ? { restore: true } : {});
    toast(restore ? "Advice restored" : "Snoozed for 7 days");
  } catch (e) { toast(e.message, "error"); }
  refresh(true);
  if (S.rep.ran) loadReport();
}

function dayOfTs(ts) {
  const d = new Date(ts);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
}

function uniqBackends() {
  const seen = new Map();
  for (const b of S.status.backends) {
    const k = b.url + "\x00" + (b.upstream_model || "");
    if (!seen.has(k)) seen.set(k, b);
  }
  return [...seen.values()];
}

// Sums live engine numbers across servers; history is aligned from the newest point.
function engineTotals() {
  const servers = S.metrics.servers.filter((x) => x.snapshot.health === "up" && meteredEngine(x.snapshot.engine));
  const t = { metered: servers.length > 0, gen: 0, prompt: 0, running: 0, waiting: 0, hist: [] };
  const len = Math.max(0, ...servers.map((x) => x.history.length));
  t.hist = new Array(len).fill(0);
  for (const x of servers) {
    t.gen += x.snapshot.gen_tps || 0;
    t.prompt += x.snapshot.prompt_tps || 0;
    t.running += x.snapshot.running || 0;
    t.waiting += x.snapshot.waiting || 0;
    const off = len - x.history.length;
    x.history.forEach((p, i) => { t.hist[off + i] += p.gen_tps || 0; });
  }
  return t;
}

function setRange(v) {
  S.range = v;
  store.set("range", v);
  refresh(true);
}

// ---- Models
PAGES.models = {
  title: "Models",
  sig: () => JSON.stringify([S.config.models, S.status.backends, rowsIn(30).length, S.insights.map((i) => i.id)]),
  render() {
    const add = h("button", { class: "btn primary admin-only", type: "button", onclick: () => openModelEditor(null) }, icon("plus"), "Add model");
    const out = h("div", { class: "page" }, pageHead("Models", "Public model names and the backends that serve them. Changes apply instantly.", add));
    if (!S.config.models.length) {
      out.append(emptyState("models", "No models yet", "Add a model name and point it at one or more OpenAI-compatible servers — vLLM, llama.cpp, Ollama, LM Studio or a cloud API.",
        h("button", { class: "btn primary admin-only", type: "button", onclick: () => openModelEditor(null) }, icon("plus"), "Add your first model")));
      return out;
    }
    const month = new Map();
    for (const r of rowsIn(30)) {
      const m = month.get(r.model) || { tokens: 0, requests: 0 };
      m.tokens += r.total_tokens; m.requests += r.requests;
      month.set(r.model, m);
    }
    for (const m of S.config.models) {
      const stats = month.get(m.name) || { tokens: 0, requests: 0 };
      if (m.name.endsWith("*")) {
        for (const [name, v] of month) if (name.startsWith(m.name.slice(0, -1)) && name !== m.name) { stats.tokens += v.tokens; stats.requests += v.requests; }
      }
      const head = h("div", { class: "model-head" },
        h("span", { class: "dot " + colorCls("model", m.name) }),
        h("span", { class: "model-name" }, m.name),
        m.name.endsWith("*") ? h("span", { class: "badge", title: "Matches any model starting with " + m.name.slice(0, -1) }, "prefix route") : null,
        adviceBadge(m.name),
        h("div", { class: "model-stats" },
          h("span", {}, h("b", {}, fmtShort(stats.requests)), stats.requests === 1 ? " request" : " requests"),
          h("span", {}, h("b", {}, fmtShort(stats.tokens)), " tokens · 30d")),
        h("div", { class: "row" },
          h("button", { class: "btn sm admin-only", type: "button", onclick: () => openModelEditor(m) }, icon("edit"), "Edit"),
          confirmBtn("Delete", "Confirm delete", () => deleteModel(m.name), "btn sm danger admin-only")));
      const d = flattenParams(m.defaults), o = flattenParams(m.overrides);
      const fbs = m.fallbacks || [];
      const disc = m.name.endsWith("*") ? ((S.config.discovered || {})[m.name] || []) : [];
      const price = paidPricing(m.pricing) ? priceText(m.pricing) : "";
      const cloud = m.reference_model ? `${m.reference_model}'s price` : m.reference_pricing ? priceText(m.reference_pricing) : "";
      const paramsLine = d.length || o.length || fbs.length || disc.length || price || cloud || m.max_output_tokens || m.max_prompt_tokens ? h("div", { class: "params-line" },
        m.max_prompt_tokens ? h("span", { title: "Larger prompts are rejected with context_length_exceeded" }, h("b", {}, "Prompt limit "), h("span", { class: "chip" }, fmtInt(m.max_prompt_tokens) + " tokens")) : null,
        m.max_output_tokens ? h("span", { title: "Answers are limited to this many tokens" }, h("b", {}, "Ceiling "), h("span", { class: "chip" }, fmtInt(m.max_output_tokens) + " tokens")) : null,
        price ? h("span", {}, h("b", {}, "Pricing "), h("span", { class: "chip" }, price)) : null,
        cloud ? h("span", { title: "The cloud price the Costs page compares this model's traffic with" }, h("b", {}, "Compared with "), h("span", { class: "chip" }, cloud)) : null,
        disc.length ? h("span", { title: "Listed in /v1/models for clients" }, h("b", {}, `Discovered ${disc.length} `), disc.slice(0, 12).map((x) => h("span", { class: "chip" }, m.name.slice(0, -1) + x)), disc.length > 12 ? h("span", { class: "muted" }, `+${disc.length - 12} more`) : null) : null,
        fbs.length ? h("span", {}, h("b", {}, "Falls back to "), fbs.map((x) => h("span", { class: "chip" }, x))) : null,
        d.length ? h("span", {}, h("b", {}, "Defaults "), d.map((x) => h("span", { class: "chip" }, x))) : null,
        o.length ? h("span", {}, h("b", {}, "Overrides "), o.map((x) => h("span", { class: "chip" }, x))) : null) : null;
      const cardEl = h("section", { class: "card model-card" }, head, paramsLine,
        h("div", { class: "backend-row headings" }, h("span", {}, "State"), h("span", {}, "Backend"), h("span", {}, "Upstream model"), h("span", { class: "num" }, "In flight"), h("span", { class: "num", title: "Since the router started" }, "Requests"), h("span", {})));
      m.backends.forEach((b, bi) => {
        const st = S.status.backends.find((x) => x.model === m.name && x.url === b.url && (x.upstream_model || "") === (b.model || ""));
        cardEl.append(h("div", { class: "backend-row" },
          h("span", {}, pill(backendState(st))),
          h("span", { class: "url", title: b.url }, b.url, liveLine(st, b) ? h("span", { class: "live-line" }, liveLine(st, b)) : null),
          h("span", { class: "up mono" }, b.model ? b.model : h("span", { class: "muted" }, "as requested")),
          h("span", { class: "num", "data-label": "In flight" }, st ? String(st.inflight) : "0"),
          h("span", { class: "num", "data-label": "Requests" }, st ? fmtInt(st.requests) : "0"),
          h("span", { class: "row-act" }, h("button", { class: "btn sm admin-only", type: "button", title: b.disabled ? "Send traffic to this backend again" : "Stop sending new requests here (in-flight ones finish)",
            onclick: () => toggleBackend(m.name, bi) }, icon(b.disabled ? "play" : "pause"), b.disabled ? "Enable" : "Disable")),
          st && st.last_error ? h("span", { class: "err" }, st.last_error) : null,
          m.name.endsWith("*") && (S.config.discovery_invalid || {})[b.url] ? h("span", { class: "err" }, `Model list not usable (${S.config.discovery_invalid[b.url]}): its previous list is kept`) : null));
      });
      out.append(cardEl);
    }
    return out;
  },
};

function adviceBadge(model) {
  const n = S.insights.filter((i) => i.model === model).length;
  if (!n) return null;
  const worst = S.insights.filter((i) => i.model === model).some((i) => i.severity === "crit") ? "crit" : "warn";
  return h("a", { class: "badge advice-badge " + worst, href: "#/advisor", title: "See the advice on the Advisor page" }, icon("bulb"), `${n} advice`);
}

// "a.b=value" pairs for a compact one-line summary of a params object.
function flattenParams(obj, prefix = "") {
  const out = [];
  for (const [k, v] of Object.entries(obj || {})) {
    const key = prefix ? `${prefix}.${k}` : k;
    if (v && typeof v === "object" && !Array.isArray(v)) out.push(...flattenParams(v, key));
    else out.push(`${key}=${JSON.stringify(v)}`);
  }
  return out;
}

const RESERVED_PARAMS = ["model", "stream", "stream_options"];

// Parses a params textarea: empty means none; otherwise a JSON object.
function parseParamsField(text, label) {
  const t = text.trim();
  if (!t) return {};
  let v;
  try { v = JSON.parse(t); } catch (e) { throw new Error(`${label}: not valid JSON (${e.message})`); }
  if (!v || typeof v !== "object" || Array.isArray(v)) throw new Error(`${label}: must be a JSON object like {"max_tokens": 8192}`);
  const bad = Object.keys(v).find((k) => RESERVED_PARAMS.includes(k));
  if (bad) throw new Error(`${label}: "${bad}" is managed by the router and can't be set here`);
  return v;
}

function deepMerge(a, b) {
  const out = { ...a };
  for (const [k, v] of Object.entries(b)) {
    out[k] = v && typeof v === "object" && !Array.isArray(v) && out[k] && typeof out[k] === "object" && !Array.isArray(out[k]) ? deepMerge(out[k], v) : v;
  }
  return out;
}

// importModels creates one exact model per discovered upstream name.
// backend is the editor's backend (what the form holds) plus kept: the
// settings the form doesn't show (scope, health checks, endpoints…). Each new
// model gets them all, so it lands under the same limits and account
// (require_limits refuses a backend without max_concurrent).
async function importModels(names, backend, btn) {
  btn.disabled = true;
  const b = backend;
  const added = names.map((n) => ({ name: n, backends: [{ url: b.url, ...(b.api_key ? { api_key: b.api_key } : {}), model: n,
    ...(b.priority ? { priority: b.priority } : {}), ...(b.max_load ? { max_load: b.max_load } : {}),
    ...(b.max_concurrent ? { max_concurrent: b.max_concurrent } : {}), ...(b.kept || {}) }] }));
  try {
    await saveModels([...S.config.models, ...added]);
    toast(`Imported ${added.length} model${added.length === 1 ? "" : "s"}`);
    btn.replaceChildren(icon("check"), "Imported");
    refresh(true);
  } catch (e) {
    toast(e.message, "error");
    btn.disabled = false;
  }
}

async function saveModels(models, ifMatch) {
  const cfg = await api("PUT", "/admin/config", { models }, ifMatch);
  S.config = cfg;
}

async function toggleBackend(modelName, index) {
  const models = S.config.models.map((m) => (m.name !== modelName ? m : {
    ...m, backends: m.backends.map((b, i) => (i !== index ? b : (() => { const c = { ...b }; if (c.disabled) delete c.disabled; else c.disabled = true; return c; })())),
  }));
  const target = models.find((m) => m.name === modelName).backends[index];
  try {
    await saveModels(models);
    toast(target.disabled ? `Draining ${hostOf(target.url)} — no new requests for ${modelName}; it shows "drained" once nothing is in flight` : `Enabled ${hostOf(target.url)} for ${modelName}`);
  } catch (e) {
    toast(e.message, "error");
  }
  refresh(true);
}

async function deleteModel(name) {
  try {
    const gone = S.config.models.find((m) => m.name === name);
    const [models, copied] = retargetReferences(S.config.models.filter((m) => m.name !== name).map((m) => {
      if (!m.fallbacks || !m.fallbacks.includes(name)) return m;
      const fallbacks = m.fallbacks.filter((f) => f !== name);
      const c = { ...m, fallbacks };
      if (!fallbacks.length) delete c.fallbacks;
      return c;
    }), name, null, gone && gone.pricing);
    await saveModels(models);
    toast(`Deleted ${name}` + (copied.length ? ` — ${copied.join(", ")} keep${copied.length === 1 ? "s" : ""} its price to compare with` : ""));
    refresh(true);
  } catch (e) {
    toast(e.message, "error");
    refresh(true);
  }
}

// openModelEditor opens the model form; focus "cost" opens it at Cost
// tracking (the Costs page's "Set cloud price").
function openModelEditor(existing, focus) {
  const openedAt = S.configEtag; // saved against the config this form showed
  const err = errorBanner();
  const name = h("input", { class: "input mono", value: existing ? existing.name : "", placeholder: "qwen3-coder", autocomplete: "off", spellcheck: "false" });
  const list = h("div");
  const editors = [];

  const addBackend = (b = { url: "", api_key: "", model: "" }, orig = null) => {
    const prio = h("input", { class: "input", type: "number", min: "0", max: "99", step: "1", value: String(b.priority || 0) });
    const maxLoad = h("input", { class: "input", type: "number", min: "0", step: "1", value: String(b.max_load || 0) });
    const maxConc = h("input", { class: "input", type: "number", min: "0", step: "1", value: String(b.max_concurrent || 0) });
    const disabled = h("input", { type: "checkbox", checked: !!b.disabled });
    const saved = isSavedKey(b.api_key);
    const url = h("input", { class: "input mono", value: b.url, placeholder: "http://192.0.2.10:8000/v1", autocomplete: "off", spellcheck: "false" });
    const key = h("input", { class: "input mono", type: saved || !b.api_key.startsWith("env:") ? "password" : "text", value: saved ? "" : b.api_key, autocomplete: "new-password", spellcheck: "false",
      placeholder: saved ? "Saved — leave empty to keep" : "Optional — or env:OPENAI_API_KEY" });
    const dl = h("datalist", { id: nextId("dl") });
    const up = h("input", { class: "input mono grow", value: b.model || "", placeholder: "Same as the requested name", autocomplete: "off", spellcheck: "false", list: dl.id });
    const probeOut = h("div", { class: "probe", hidden: true });
    const detected = h("div", { class: "detected" });
    const test = h("button", { class: "btn", type: "button" }, icon("plug"), "Test & detect");
    const rm = h("button", { class: "btn ghost sm", type: "button" }, icon("x"), "Remove");
    const title = h("span");
    const box = h("div", { class: "backend-edit" },
      h("div", { class: "be-head" }, title, rm),
      field("URL", url, "OpenAI-compatible base URL, including /v1", nextId("u")),
      field("API key", key, saved ? "A key is saved for this backend. Type a new one to replace it." : "Sent upstream as a Bearer token. Use env:NAME to read it from the server's environment.", nextId("k")),
      h("div", { class: "field" }, h("label", {}, "Upstream model"), h("div", { class: "row" }, up, test), dl, probeOut, detected,
        h("div", { class: "hint" }, "The model name this backend expects. Leave empty to forward the requested name.")),
      h("div", { class: "two-col" },
        field("Priority tier", prio, "0 is tried first. Higher tiers only get traffic when lower ones are down or full.", nextId("p")),
        field("Spill over at", maxLoad, "In-flight + queued requests before overflow goes to other backends. 0 = no limit.", nextId("ml"))),
      field("Max concurrent (hard)", maxConc, "Never send this server more requests at once; extra ones wait (up to the queue time in Settings), then get 503. Protects engines with few slots. 0 = no limit.", nextId("mc")),
      h("div", { class: "field" }, h("label", { class: "check" }, disabled, "Disabled — drain this backend (in-flight requests finish)")));
    const ed = { box, saved, url, orig, get: () => ({
      url: url.value.trim(), api_key: key.value.trim() === "" && saved ? b.api_key : key.value.trim(), model: up.value.trim(),
      priority: Math.max(0, Math.min(99, parseInt(prio.value, 10) || 0)), max_load: Math.max(0, parseInt(maxLoad.value, 10) || 0),
      max_concurrent: Math.max(0, parseInt(maxConc.value, 10) || 0), disabled: disabled.checked,
    }) };
    rm.addEventListener("click", () => { editors.splice(editors.indexOf(ed), 1); box.remove(); renumber(); });
    test.addEventListener("click", async () => {
      const v = ed.get();
      if (!v.url) { url.setAttribute("aria-invalid", "true"); url.focus(); return; }
      url.removeAttribute("aria-invalid");
      test.disabled = true;
      probeOut.hidden = false;
      probeOut.className = "probe";
      probeOut.replaceChildren(icon("clock"), "Connecting…");
      try {
        // The account scope a saved backend has (config.json only; the form
        // doesn't edit it), so the probe sees what inference sees.
        const scope = orig || {};
        const r = await api("POST", "/admin/backends/probe", { url: v.url, api_key: v.api_key, model: existing ? existing.name : name.value.trim(), organization: scope.organization, project: scope.project });
        if (r.ok) {
          probeOut.className = "probe ok";
          probeOut.replaceChildren(icon("check"), `Connected · ${r.latency_ms} ms · ${r.models.length} model${r.models.length === 1 ? "" : "s"} available`);
          dl.replaceChildren(...r.models.map((m) => h("option", { value: m })));
          const importable = r.models.filter((m) => !/\s/.test(m) && !S.config.models.some((x) => x.name === m));
          detected.replaceChildren(...r.models.slice(0, 12).map((m) => h("button", { class: "chip btn-chip", type: "button", title: "Use " + m, onclick: () => { up.value = m; } }, m)),
            importable.length ? h("button", { class: "btn sm", type: "button", title: "Create one model per discovered name, each served by this backend",
              onclick: (ev) => importModels(importable, { ...v, kept: keptFields(orig, v.url) }, ev.currentTarget) }, icon("download"), `Import ${importable.length === r.models.length ? "all " : ""}${importable.length} as models`) : null);
          if (!up.value && r.models.length === 1) up.value = r.models[0];
        } else {
          probeOut.className = "probe bad";
          probeOut.replaceChildren(icon("alertCircle"), r.error || "Connection failed");
          detected.replaceChildren();
        }
      } catch (e) {
        probeOut.className = "probe bad";
        probeOut.replaceChildren(icon("alertCircle"), e.message);
      } finally {
        test.disabled = false;
      }
    });
    editors.push(ed);
    list.append(box);
    renumber();
  };
  const renumber = () => editors.forEach((e, i) => {
    e.box.querySelector(".be-head span").textContent = `Backend ${i + 1}`;
    e.box.querySelector(".be-head button").hidden = editors.length === 1;
  });

  // Each row remembers the backend it was opened from, so the settings the
  // form doesn't show are kept for that backend (not another one at the same URL).
  (existing ? existing.backends : [{ url: "", api_key: "", model: "" }]).forEach((b) => addBackend({ ...b, api_key: b.api_key || "" }, existing ? b : null));

  const priceIn = h("input", { class: "input", type: "number", min: "0", step: "0.01", placeholder: "0", value: existing && existing.pricing ? String(existing.pricing.input) : "" });
  const priceOut = h("input", { class: "input", type: "number", min: "0", step: "0.01", placeholder: "0", value: existing && existing.pricing ? String(existing.pricing.output) : "" });
  const priceCached = h("input", { class: "input", type: "number", min: "0", step: "0.01", placeholder: "Same as input", value: existing && existing.pricing && existing.pricing.cached_input != null ? String(existing.pricing.cached_input) : "" });
  // The cloud price to compare with: a priced model's pricing by name (one
  // price, kept on that model), or a price of its own for a cloud model
  // that isn't configured here.
  const refChoices = S.config.models.filter((m) => paidPricing(m.pricing) && (!existing || m.name !== existing.name));
  const ownRef = existing && !existing.reference_model ? existing.reference_pricing : null;
  const refSel = h("select", { class: "input" },
    h("option", { value: "" }, "Don't compare"),
    ...refChoices.map((m) => h("option", { value: "model:" + m.name }, `${m.name} (${priceText(m.pricing)})`)),
    h("option", { value: "custom" }, "A price of its own…"));
  refSel.value = existing && existing.reference_model && refChoices.some((m) => m.name === existing.reference_model) ? "model:" + existing.reference_model : ownRef ? "custom" : "";
  const refIn = h("input", { class: "input", type: "number", min: "0", max: "10000", step: "any", value: ownRef ? String(ownRef.input) : "" });
  const refOut = h("input", { class: "input", type: "number", min: "0", max: "10000", step: "any", value: ownRef ? String(ownRef.output) : "" });
  const refCustom = h("div", { class: "two-col" }, field("Cloud input — $ per 1M tokens", refIn, null, nextId("ri")), field("Cloud output — $ per 1M tokens", refOut, null, nextId("ro")));
  const syncRef = () => { refCustom.hidden = refSel.value !== "custom"; };
  refSel.addEventListener("change", syncRef);
  syncRef();
  const pricingSection = h("div", {},
    h("div", { class: "section-title" }, "Cost tracking (optional)"),
    h("p", { class: "hint" }, "A paid cloud model: what it charges per token. A self-hosted model: leave its price empty (usage is tracked in tokens, its machine's cost on the Costs page) and choose a cloud price to compare it with."),
    h("div", { class: "two-col" }, field("Input — $ per 1M tokens", priceIn, null, nextId("pi")), field("Output — $ per 1M tokens", priceOut, null, nextId("po"))),
    field("Cached input — $ per 1M tokens", priceCached, "Prompt tokens the provider served from its cache, when it reports them (usage.prompt_tokens_details.cached_tokens).", nextId("pc")),
    field("Compare with a cloud price", refSel, refChoices.length
      ? "The Costs page shows what this model's traffic would have cost there. Choosing a model uses its price above, so a change to it applies here too."
      : "The Costs page shows what this model's traffic would have cost there. Give a cloud model you use a price, and it can be chosen here.", nextId("rs")),
    refCustom);
  const ceiling = h("input", { class: "input", type: "number", min: "0", step: "1", placeholder: "No ceiling", value: existing && existing.max_output_tokens ? String(existing.max_output_tokens) : "" });
  const ceilingField = field("Output ceiling (tokens)", ceiling,
    "Longest answer allowed. Client max_tokens above it are lowered to it, and requests without one get it. Stops runaway answers whatever the client sends; 8192 suits most chat and agent use.", nextId("mc"));
  const promptMax = h("input", { class: "input", type: "number", min: "0", step: "1", placeholder: "No limit", value: existing && existing.max_prompt_tokens ? String(existing.max_prompt_tokens) : "" });
  const promptMaxField = field("Prompt limit (tokens)", promptMax,
    "Largest prompt allowed, estimated from the request. Bigger requests get a context_length_exceeded error (agents usually compact their history on it) instead of reaching a backend that can't take them.", nextId("mp"));
  const pretty = (o) => (o && Object.keys(o).length ? JSON.stringify(o, null, 2) : "");
  const defaultsTA = h("textarea", { class: "input code-area", spellcheck: "false", placeholder: '{\n  "max_tokens": 8192\n}' });
  const overridesTA = h("textarea", { class: "input code-area", spellcheck: "false", placeholder: '{\n  "top_p": null\n}' });
  const fit = (ta) => { ta.rows = Math.min(14, Math.max(4, ta.value.split("\n").length + 1)); };
  defaultsTA.value = pretty(existing && existing.defaults);
  overridesTA.value = pretty(existing && existing.overrides);
  fit(defaultsTA); fit(overridesTA);
  defaultsTA.addEventListener("input", () => fit(defaultsTA));
  overridesTA.addEventListener("input", () => fit(overridesTA));
  const addPreset = (ta, label, obj) => h("button", { class: "chip btn-chip", type: "button", title: "Add " + JSON.stringify(obj), onclick: () => {
    let cur = {};
    try { cur = parseParamsField(ta.value, label); } catch (e) { err.show(e.message); return; }
    ta.value = pretty(deepMerge(cur, obj));
    fit(ta);
    err.clear();
  } }, icon("plus"), label);
  const paramsSection = h("div", {},
    h("div", { class: "section-title" }, "Request parameters"),
    h("p", { class: "hint" }, "Applied to chat, completion and responses requests for this model (not embeddings). Nested objects like chat_template_kwargs are merged."),
    h("div", { class: "two-col" }, ceilingField, promptMaxField),
    h("div", { class: "field" }, h("label", {}, "Defaults"),
      h("div", { class: "presets" },
        addPreset(defaultsTA, "Thinking off", { chat_template_kwargs: { enable_thinking: false } }),
        addPreset(defaultsTA, "max_tokens 8192", { max_tokens: 8192 }),
        addPreset(defaultsTA, "temperature 0.7", { temperature: 0.7 }),
        addPreset(defaultsTA, "top_p 0.8", { top_p: 0.8 })),
      defaultsTA,
      h("div", { class: "hint" }, "Used only when the client doesn't send the field — clients can still choose their own values.")),
    h("div", { class: "field" }, h("label", {}, "Overrides"),
      h("div", { class: "presets" },
        addPreset(overridesTA, "Force thinking off", { chat_template_kwargs: { enable_thinking: false } }),
        addPreset(overridesTA, "Cap max_tokens 16384", { max_tokens: 16384 })),
      overridesTA,
      h("div", { class: "hint" }, "Always applied, replacing whatever the client sent. Set a field to null to strip it from requests.")));

  const fbChoices = S.config.models.filter((m) => !m.name.endsWith("*") && (!existing || m.name !== existing.name)).map((m) => m.name);
  const fbBoxes = fbChoices.map((n) => h("input", { type: "checkbox", value: n, checked: !!(existing && (existing.fallbacks || []).includes(n)) }));
  const fallbackSection = h("div", {},
    h("div", { class: "section-title" }, "Fallbacks"),
    h("p", { class: "hint" }, "If every backend above fails or is disabled, try these models instead — each with its own backends and request parameters. Keys only fall back to models they're allowed to use."),
    fbChoices.length ? h("div", { class: "model-picks" }, fbChoices.map((n, i) => h("label", { class: "check" }, fbBoxes[i], h("span", { class: "mono" }, n))))
      : h("p", { class: "hint" }, "Add another model to use it as a fallback."));

  // Canary and shadow: a share of chat and completions
  // requests served by, or copied to, another model. Not for prefix routes;
  // the target can't have its own (they don't chain).
  const varChoices = S.config.models.filter((m) => !m.name.endsWith("*") && (!existing || m.name !== existing.name) && !m.canary && !m.shadow).map((m) => m.name);
  const variantRow = (kind, cur) => {
    const target = h("select", { class: "select" }, h("option", { value: "" }, "Off"), varChoices.map((n) => h("option", { value: n }, n)));
    target.value = cur && varChoices.includes(cur.model) ? cur.model : "";
    const percent = h("input", { class: "input", type: "number", min: "0.01", max: "100", step: "any", value: cur ? String(cur.percent) : "10" });
    const keys = h("input", { class: "input", placeholder: "all keys", value: cur && cur.keys ? cur.keys.join(", ") : "" });
    const sync = () => { percent.disabled = keys.disabled = !target.value; };
    target.addEventListener("change", sync);
    sync();
    return { target, percent, keys, read: () => target.value ? { model: target.value, percent: Number(percent.value), ...(keys.value.trim() ? { keys: keys.value.split(",").map((k) => k.trim()).filter(Boolean) } : {}) } : null };
  };
  const canaryRow = variantRow("canary", existing && existing.canary);
  const shadowRow = variantRow("shadow", existing && existing.shadow);
  const variantSection = h("div", {},
    h("div", { class: "section-title" }, "Canary and shadow (optional)"),
    h("p", { class: "hint" }, "Try another model on real chat and completions traffic. A canary serves its share of requests (this model takes over if it fails). A shadow gets a copy of its share after this model has answered, and its answer is thrown away. A session (X-Session-ID, prompt_cache_key or user) always lands on the same side. Compare them on the Experiments page."),
    h("div", { class: "two-col" }, field("Canary model", canaryRow.target, "Serves under this model's name, with its own backends and parameters.", nextId("cv")),
      field("Canary share (%)", canaryRow.percent, "Of this model's requests.", nextId("cp"))),
    field("Canary only for keys", canaryRow.keys, "Key names, separated by commas. Empty: every key.", nextId("ck")),
    h("div", { class: "two-col" }, field("Shadow model", shadowRow.target, "Gets a copy; its usage shows as “(shadow)”, and a paid one costs money.", nextId("sv")),
      field("Shadow share (%)", shadowRow.percent, "At most shadow_max_inflight copies at once; more are skipped.", nextId("sp"))),
    field("Shadow only for keys", shadowRow.keys, "Key names, separated by commas. Empty: every key.", nextId("sk")));

  const body = h("div", {}, err,
    field("Model name", name, "What clients send as \"model\". End it with /* to route a whole family: local/* sends local/qwen3 upstream as qwen3.", nextId("n")),
    h("div", { class: "section-title" }, "Backends"),
    h("p", { class: "hint" }, "Requests go to the least busy healthy backend. A backend that errors cools down and traffic fails over to the next one."),
    list,
    h("button", { class: "btn ghost", type: "button", onclick: () => addBackend() }, icon("plus"), "Add backend"),
    fallbackSection,
    (existing && existing.name.endsWith("*")) ? null : variantSection,
    paramsSection,
    pricingSection);

  const save = h("button", { class: "btn primary", type: "button" }, existing ? "Save changes" : "Add model");
  const layer = openLayer("drawer", {
    title: existing ? `Edit ${existing.name}` : "Add model",
    desc: existing ? "Changes apply immediately to new requests." : "Route a model name to one or more backends.",
    body, foot: [h("button", { class: "btn", type: "button", onclick: () => layer.close() }, "Cancel"), save],
  });
  if (focus === "cost") requestAnimationFrame(() => requestAnimationFrame(() => { pricingSection.scrollIntoView({ block: "start" }); refSel.focus({ preventScroll: true }); }));

  save.addEventListener("click", async () => {
    err.clear();
    const n = name.value.trim();
    if (!n) { name.setAttribute("aria-invalid", "true"); err.show("Give the model a name."); return; }
    if (/\s/.test(n) || n === "*") { name.setAttribute("aria-invalid", "true"); err.show("Model names can't contain spaces or be just *."); return; }
    if (S.config.models.some((m) => m.name === n && (!existing || m.name !== existing.name))) { err.show(`A model named ${n} already exists.`); return; }
    name.removeAttribute("aria-invalid");
    const backends = editors.map((e) => ({ ...e.get(), orig: e.orig }));
    const bad = editors.find((e) => !/^https?:\/\/[^\s/]+/.test(e.get().url));
    if (!backends.length) { err.show("Add at least one backend."); return; }
    if (bad) { bad.url.setAttribute("aria-invalid", "true"); bad.url.focus(); err.show("Each backend needs a URL like http://host:8000/v1."); return; }
    let defaults, overrides;
    try {
      defaults = parseParamsField(defaultsTA.value, "Defaults");
      overrides = parseParamsField(overridesTA.value, "Overrides");
    } catch (e) { err.show(e.message); return; }
    let refPricing = null;
    if (refSel.value === "custom") {
      refPricing = { input: Number(refIn.value), output: Number(refOut.value) };
      if (refIn.value === "" || refOut.value === "" || !(refPricing.input >= 0) || !(refPricing.output >= 0)) { err.show("Enter both cloud prices (0 or more), or choose a model to compare with."); return; }
    }
    const model = modelFromForm(existing, {
      name: n,
      backends: backends.map((b) => ({ url: b.url, ...(b.api_key ? { api_key: b.api_key } : {}), ...(b.model ? { model: b.model } : {}),
        ...(b.priority ? { priority: b.priority } : {}), ...(b.max_load ? { max_load: b.max_load } : {}),
        ...(b.max_concurrent ? { max_concurrent: b.max_concurrent } : {}), ...(b.disabled ? { disabled: true } : {}), ...keptFields(b.orig, b.url) })),
      ...(fbBoxes.some((x) => x.checked) ? { fallbacks: orderedFallbacks(existing && existing.fallbacks, fbBoxes.filter((x) => x.checked).map((x) => x.value)) } : {}),
      ...(refSel.value.startsWith("model:") ? { reference_model: refSel.value.slice(6) } : {}),
      ...(refPricing ? { reference_pricing: refPricing } : {}),
      ...(Number(priceIn.value) > 0 || Number(priceOut.value) > 0 ? { pricing: { input: Math.max(0, Number(priceIn.value) || 0), output: Math.max(0, Number(priceOut.value) || 0), ...(priceCached.value.trim() !== "" && Number(priceCached.value) >= 0 ? { cached_input: Number(priceCached.value) } : {}) } } : {}),
      ...(Object.keys(defaults).length ? { defaults } : {}),
      ...(Object.keys(overrides).length ? { overrides } : {}),
      ...(Math.floor(Number(ceiling.value)) > 0 ? { max_output_tokens: Math.floor(Number(ceiling.value)) } : {}),
      ...(Math.floor(Number(promptMax.value)) > 0 ? { max_prompt_tokens: Math.floor(Number(promptMax.value)) } : {}),
      ...(!n.endsWith("*") && canaryRow.read() ? { canary: canaryRow.read() } : {}),
      ...(!n.endsWith("*") && shadowRow.read() ? { shadow: shadowRow.read() } : {}),
    });
    let models = existing ? S.config.models.map((m) => (m.name === existing.name ? model : m)) : [...S.config.models, model];
    if (existing && existing.name !== n) {
      models = models.map((m) => (m.fallbacks ? { ...m, fallbacks: m.fallbacks.map((f) => (f === existing.name ? n : f)) } : m));
      const follow = (v) => (v && v.model === existing.name ? { ...v, model: n } : v);
      models = models.map((m) => (m.canary || m.shadow ? { ...m, ...(m.canary ? { canary: follow(m.canary) } : {}), ...(m.shadow ? { shadow: follow(m.shadow) } : {}) } : m));
    }
    // Models compared with this one follow its new name, and keep its last
    // price as their own when it stops charging one.
    let copied = [];
    if (existing && paidPricing(existing.pricing)) [models, copied] = retargetReferences(models, existing.name, paidPricing(model.pricing) ? n : null, existing.pricing);
    save.disabled = true;
    try {
      await saveModels(models, openedAt);
      layer.close();
      toast((existing ? `Saved ${n} — live now` : `Added ${n} — live now`) + (copied.length ? ` · ${copied.join(", ")} keep${copied.length === 1 ? "s" : ""} its old price to compare with` : ""));
      refresh(true);
    } catch (e) {
      err.show(e.conflict ? "This model changed since you opened it (another admin, or an edit to config.json). Nothing was saved: close this form, reopen the model and apply your change again." : e.message);
    } finally {
      save.disabled = false;
    }
  });
}


// ---- Backends (engine metrics)
PAGES.backends = {
  title: "Backends",
  sig: () => JSON.stringify(S.metrics),
  render() {
    const servers = S.metrics.servers;
    const out = h("div", { class: "page" }, pageHead("Backends", `Live engine metrics from each inference server, scraped every ${S.metrics.scrape_seconds || 5}s (15s while idle). The same scrape is the health check routing uses.`));
    if (!servers.length) {
      out.append(emptyState("server", "No backends yet", "Add a model on the Models page. Each backend's server is then health-checked and, for vLLM and llama.cpp, its engine metrics appear here.",
        h("a", { class: "btn primary admin-only", href: "#/models" }, icon("plus"), "Add a model")));
      return out;
    }
    const t = engineTotals();
    const up = servers.filter((x) => x.snapshot.health === "up").length;
    const tile = (ic, label, value, unit, sub) => h("div", { class: "card tile" }, h("div", { class: "tile-label" }, icon(ic), label), h("div", { class: "tile-value" }, value, unit ? h("small", {}, unit) : null), h("div", { class: "tile-sub" }, sub));
    out.append(h("div", { class: "grid g-tiles" },
      tile("zap", "Generation", t.metered ? n1(t.gen) : "—", t.metered ? "tok/s" : "", "all servers, right now"),
      tile("tokens", "Prompt processing", t.metered ? n1(t.prompt) : "—", t.metered ? "tok/s" : "", "prefill throughput"),
      tile("activity", "Running", t.metered ? String(Math.round(t.running)) : "—", "", t.metered ? `${Math.round(t.waiting)} waiting in engine queues` : "no engine metrics"),
      tile("server", "Healthy", `${up}/${servers.length}`, "", up === servers.length ? "all servers answering" : `${servers.length - up} not answering`)));
    for (const x of servers) out.append(serverCard(x));
    return out;
  },
};

function serverCard(x) {
  const s = x.snapshot;
  const metered = meteredEngine(s.engine);
  const hist = (k) => x.history.map((p) => p[k]);
  const head = h("div", { class: "card-head" },
    h("div", { class: "server-title" },
      h("span", { class: "host" }, hostOf(x.url)),
      h("span", { class: "engine " + (s.engine || "") }, s.health === "down" && !s.engine ? "Engine unknown" : engineName(s.engine)),
      pill(serverState(s)),
      h("div", { class: "chips" }, x.routes.map((r) => h("span", { class: "chip" }, r)))),
    h("span", { class: "sub" }, s.scraped && new Date(s.scraped).getTime() > 86400000 ? `checked ${ago(s.scraped)}` : "not checked yet"));
  const body = h("div", { class: "card-body" });
  if (s.health === "down") {
    body.append(h("div", { class: "banner crit" }, icon("alertCircle"), h("div", {}, h("b", {}, "Not answering: "), s.error || "unknown error",
      h("div", { class: "hint" }, "Routing skips this server until it answers again. Requests fail over to other backends or fallback models; with nothing else left they get an immediate 503."))));
  }
  if (s.health === "up" && s.error) {
    body.append(h("div", { class: "banner warn" }, icon("alert"), h("div", {}, h("b", {}, "Metrics unavailable: "), s.error,
      h("div", { class: "hint" }, "Engine numbers are missing until the metrics endpoint answers again. Check metrics_url if this persists."))));
  }
  if (!metered && s.health !== "down") {
    body.append(h("div", { class: "banner info" }, icon("server"), h("div", {},
      x.mode === "off" ? "Metrics are turned off for this backend. " : "This server doesn't expose vLLM, SGLang or llama.cpp metrics at ",
      x.mode === "off" ? null : h("code", {}, x.metrics_url), x.mode === "off" ? null : ". ",
      "Health is checked with GET /models every 15s.",
      h("div", { class: "hint" }, "Running llama.cpp? Start llama-server with --metrics. SGLang needs --enable-metrics. vLLM exposes /metrics by default; cloud APIs don't."))));
  }
  if (metered) {
    const kvLevel = s.kv_cache >= 0.95 ? { cls: "crit", icon: "alertCircle", text: "Nearly full" } : s.kv_cache >= 0.8 ? { cls: "warn", icon: "alert", text: "High" } : null;
    const mtile = (label, value, unit, sub, extra) => h("div", { class: "mtile" }, h("div", { class: "tile-label" }, label), h("div", { class: "tile-value" }, value, unit ? h("small", {}, unit) : null), h("div", { class: "tile-sub" }, sub), extra || null);
    const tiles = h("div", { class: "mtiles" },
      mtile("Generation", n1(s.gen_tps), s.gen_tps == null ? "" : "tok/s", s.prompt_tps == null ? "measuring…" : `${n1(s.prompt_tps)} tok/s prompt`, sparkline(hist("gen_tps"), "Generated tokens per second, last hour")),
      mtile("Requests", s.running == null ? "—" : String(Math.round(s.running)), "running", s.waiting == null ? "" : `${Math.round(s.waiting)} waiting · ${x.router_inflight} via router`, sparkline(hist("waiting"), "Queued requests, last hour")),
      s.kv_cache == null ? null : mtile(h("span", {}, "KV cache", kvLevel ? h("span", { class: "mstate " + kvLevel.cls }, icon(kvLevel.icon), kvLevel.text) : null), pct(s.kv_cache), "", "GPU memory for active context", h("div", {}, meter(s.kv_cache), sparkline(hist("kv_cache"), "KV cache usage, last hour", 1))),
      latencyEngine(s.engine)
        ? mtile("First token", s.ttft_p50_ms == null ? "—" : n1(s.ttft_p50_ms, 0), s.ttft_p50_ms == null ? "" : "ms p50", s.ttft_p95_ms == null ? "no requests in the last 5 min" : `p95 ${n1(s.ttft_p95_ms, 0)} ms · last 5 min`)
        : mtile("Decode speed", n1(s.slot_tps), s.slot_tps == null ? "" : "tok/s", "average per request"),
      s.prefix_hit != null || latencyEngine(s.engine) ? mtile("Prefix cache", pct(s.prefix_hit), "", "hit rate on prompt tokens") : null,
      latencyEngine(s.engine) && (s.itl_p50_ms != null || s.queue_p50_ms != null) ? mtile("Between tokens", n1(s.itl_p50_ms, 0), s.itl_p50_ms == null ? "" : "ms p50", s.queue_p50_ms == null ? "" : `queue wait p50 ${n1(s.queue_p50_ms, 0)} ms`) : null,
      s.engine === "llamacpp" && s.slots != null ? mtile("Slots", s.running == null ? "—" : String(Math.round(s.running)), `of ${Math.round(s.slots)} busy`, s.busy_slots == null ? "" : `${n1(s.busy_slots)} active per decode step`, meter(s.running == null ? 0 : s.running / s.slots))
        : s.engine === "llamacpp" && s.busy_slots != null ? mtile("Busy slots", n1(s.busy_slots), "", "per decode step") : null);
    body.append(tiles);

    const f = s.finished || {};
    const fTotal = Object.values(f).reduce((a, v) => a + v, 0);
    if (s.engine === "vllm" && fTotal > 0) {
      const known = { stop: ["Completed", "c1"], length: ["Hit token limit", "c2"], abort: ["Aborted", "c0"], error: ["Error", "c8"], repetition: ["Repetition stop", "c7"] };
      const order = ["stop", "length", "repetition", "error", "abort"];
      const reasons = [...order.filter((r) => r in f), ...Object.keys(f).filter((r) => !order.includes(r)).sort()];
      const parts = reasons.filter((r) => f[r] > 0 || r === "stop" || r === "length")
        .map((r, i) => ({ name: known[r] ? known[r][0] : r, value: f[r] || 0, cls: known[r] ? known[r][1] : "c" + (3 + (i % 3)) }));
      const lengthShare = (f.length || 0) / fTotal;
      body.append(h("div", { class: "sub-section" }, h("h3", {}, "How requests finished ", h("span", { class: "muted" }, "· since the engine started")),
        splitBar(parts),
        lengthShare >= 0.1 ? h("div", { class: "banner warn sub-section" }, icon("alert"), h("div", {}, `${Math.round(lengthShare * 100)}% of requests stopped at their token limit. Reasoning models often need a higher max_tokens or thinking turned off.`)) : null));
    }
    body.append(h("div", { class: "server-foot" },
      h("span", {}, "Metrics ", h("code", {}, x.metrics_url)),
      s.prompt_tokens_total != null ? h("span", {}, "Since engine start: ", h("b", {}, fmtShort(s.prompt_tokens_total)), " prompt · ", h("b", {}, fmtShort(s.generation_tokens_total)), " generated tokens") : null,
      s.engine_models && s.engine_models.length ? h("span", {}, "Serving ", h("b", {}, s.engine_models.join(", "))) : null));
  }
  return h("section", { class: "card server-card" }, head, body);
}

// ---- Keys
PAGES.keys = {
  title: "Keys",
  sig: () => JSON.stringify([S.keys, S.config.models.map((m) => m.name)]),
  render() {
    const create = h("button", { class: "btn primary admin-only", type: "button", onclick: () => openKeyEditor(null) }, icon("plus"), "Create key");
    const out = h("div", { class: "page" }, pageHead("API keys", "One key per person or app. Usage is tracked per key.", create));
    if (!S.keys.length) {
      out.append(emptyState("keys", "No keys yet", "Create a key for each person or app that should use the router. Keys are shown once and stored hashed.",
        h("button", { class: "btn primary admin-only", type: "button", onclick: () => openKeyEditor(null) }, icon("plus"), "Create your first key")));
      return out;
    }
    const rows = S.keys.map((k) => h("tr", {},
      h("td", {}, who("user", k.name), k.log_bodies ? h("span", { class: "badge log-badge", title: "Request and response bodies are being logged" }, "logging") : null),
      h("td", {}, h("span", { class: "chip" }, k.prefix + "…")),
      h("td", {}, k.models.length ? h("div", { class: "chips" }, k.models.map((m) => h("span", { class: "chip" }, m))) : h("span", { class: "muted" }, "All models")),
      h("td", {}, keyLimits(k)),
      h("td", { class: "num" }, String(k.inflight)),
      h("td", { class: "num" }, fmtShort(k.tokens_30d),
        k.uncounted_tokens_30d ? h("div", { class: "muted", title: "Charged to the key's quotas for failed attempts that may have run (not in the token total)" }, "+" + fmtShort(k.uncounted_tokens_30d) + " uncertain") : null,
        k.cost_30d ? h("div", { class: "muted" }, fmtUSD(k.cost_30d)) : null),
      h("td", { class: "muted" }, ago(k.last_used)),
      h("td", { class: "muted" }, new Date(k.created).toLocaleDateString()),
      h("td", { class: "actions" },
        h("button", { class: "btn sm admin-only", type: "button", onclick: () => openKeyEditor(k) }, icon("edit"), "Edit"),
        h("button", { class: "btn sm admin-only", type: "button", title: "Give the key a new token", onclick: () => openRotate(k) }, icon("zap"), "Rotate"),
        confirmBtn("Revoke", "Confirm revoke", () => revokeKey(k), "btn sm danger admin-only"))));
    out.append(h("section", { class: "card" }, tableCard([
      h("th", {}, "Name"), h("th", {}, "Key"), h("th", {}, "Access"), h("th", {}, "Limits"),
      h("th", { class: "num" }, "In flight"), h("th", { class: "num" }, "Tokens · 30d"), h("th", {}, "Last used"), h("th", {}, "Created"), h("th", {}, ""),
    ], rows, "")));
    return out;
  },
};

function quotaBar(used, limit, label) {
  const frac = limit ? used / limit : 0;
  return h("div", { class: "quota", title: `${fmtInt(used)} of ${fmtInt(limit)} tokens ${label}` },
    h("div", { class: "quota-text" }, h("b", {}, fmtShort(used)), ` / ${fmtShort(limit)} ${label}`,
      frac >= 1 ? h("span", { class: "mstate crit" }, icon("alertCircle"), "Reached") : frac >= 0.9 ? h("span", { class: "mstate warn" }, icon("alert"), "Almost") : null),
    meter(frac, 0.9, 1));
}

// expiryText says when a key expires, relative to now: "in 5 days", "on Dec 31".
function expiryText(iso) {
  const ms = new Date(iso).getTime() - Date.now();
  const days = Math.round(ms / 86400000);
  if (ms <= 0) return "now";
  if (ms < 86400000) return `in ${Math.max(1, Math.round(ms / 3600000))} h`;
  if (days <= 30) return `in ${days} day${days === 1 ? "" : "s"}`;
  return "on " + new Date(iso).toLocaleDateString(undefined, { year: "numeric", month: "short", day: "numeric" });
}

// expiryDate is the date input's value for an expiry: the last day the key
// works (an expiry at midnight ends the day before).
function expiryDate(iso) {
  const d = new Date(new Date(iso).getTime() - 1000);
  return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
}

function keyLimits(k) {
  const bits = [];
  if (k.expired) bits.push(h("div", {}, h("span", { class: "pill crit", title: `Expired ${new Date(k.expires).toLocaleString()}` }, icon("clock"), "Expired")));
  if (k.daily_tokens) bits.push(quotaBar(k.tokens_today, k.daily_tokens, "today"));
  if (k.monthly_tokens) bits.push(quotaBar(k.tokens_month, k.monthly_tokens, "this month"));
  const small = [];
  if (k.rpm) small.push(`${k.requests_last_minute}/${k.rpm} per min`);
  if (k.max_concurrent) small.push(`${k.max_concurrent} at once`);
  if (k.priority === "batch") small.push("batch priority");
  if (k.batches) small.push("Batch API");
  if (k.expires && !k.expired) small.push(`expires ${expiryText(k.expires)}`);
  if (k.allowed_ips && k.allowed_ips.length) small.push(`from ${k.allowed_ips.length === 1 ? k.allowed_ips[0] : k.allowed_ips.length + " addresses"}`);
  if (small.length) bits.push(h("div", { class: "muted", title: (k.allowed_ips || []).join(", ") }, small.join(" · ")));
  if (k.prev_until) {
    bits.push(h("div", {}, h("span", { class: "pill warn", title: `Old token ${k.prev_prefix}… works until ${new Date(k.prev_until).toLocaleString()}` }, icon("clock"),
      `old token ${expiryText(k.prev_until) === "now" ? "ending" : "works " + expiryText(k.prev_until)}`),
      h("div", { class: "muted" }, k.prev_last_used ? `old token last used ${ago(k.prev_last_used)}` : "old token not used since the router started")));
  }
  return bits.length ? h("div", { class: "limits" }, bits) : h("span", { class: "muted" }, "None");
}

async function revokeKey(k) {
  try {
    await api("DELETE", "/admin/keys/" + encodeURIComponent(k.id));
    toast(`Revoked ${k.name}`);
  } catch (e) {
    toast(e.message, "error");
  }
  refresh(true);
}

function openKeyEditor(existing) {
  const err = errorBanner();
  const name = h("input", { class: "input", value: existing ? existing.name : "", placeholder: "e.g. alice or ocr-pipeline", autocomplete: "off" });
  const limited = existing ? existing.models.length > 0 : false;
  const group = nextId("access");
  const all = h("input", { type: "radio", name: group, checked: !limited });
  const some = h("input", { type: "radio", name: group, checked: limited });
  const picks = h("div", { class: "model-picks", hidden: !limited });
  const choices = uniq([...S.config.models.map((m) => m.name), ...(existing ? existing.models : [])]);
  const boxes = choices.map((m) => {
    const cb = h("input", { type: "checkbox", value: m, checked: existing ? existing.models.includes(m) : false });
    picks.append(h("label", { class: "check" }, cb, h("span", { class: "mono" }, m)));
    return cb;
  });
  if (!choices.length) picks.append(h("span", { class: "hint" }, "No models configured yet."));
  const sync = () => { picks.hidden = !some.checked; };
  all.addEventListener("change", sync);
  some.addEventListener("change", sync);
  const maxc = h("input", { class: "input", type: "number", min: "0", step: "1", value: existing ? String(existing.max_concurrent || 0) : "0" });
  const numIn = (v) => h("input", { class: "input", type: "number", min: "0", step: "1", value: String(v || 0) });
  const daily = numIn(existing && existing.daily_tokens);
  const monthly = numIn(existing && existing.monthly_tokens);
  const rpm = numIn(existing && existing.rpm);
  const logBodies = h("input", { type: "checkbox", checked: !!(existing && existing.log_bodies) });
  const batchesBox = h("input", { type: "checkbox", checked: !!(existing && existing.batches) });
  const expires = h("input", { class: "input", type: "date", value: existing && existing.expires ? expiryDate(existing.expires) : "" });
  const expiresWas = expires.value;
  const prioGroup = nextId("prio");
  const isBatch = !!(existing && existing.priority === "batch");
  const ips = h("textarea", { class: "input mono", rows: "2", placeholder: "e.g. 203.0.113.7, 10.0.0.0/8", spellcheck: "false" }, existing && existing.allowed_ips ? existing.allowed_ips.join(", ") : "");
  const interactive = h("input", { type: "radio", name: prioGroup, checked: !isBatch });
  const batch = h("input", { type: "radio", name: prioGroup, checked: isBatch });

  const body = h("div", {}, err,
    field("Name", name, "Shown on the dashboard and in usage reports.", nextId("kn")),
    h("div", { class: "field" }, h("span", { class: "label" }, "Model access"),
      h("div", { class: "radio-cards" },
        h("label", { class: "radio-card" }, all, h("div", {}, h("b", {}, "All models"), h("span", {}, "Including models added later"))),
        h("label", { class: "radio-card" }, some, h("div", {}, h("b", {}, "Selected models"), h("span", {}, "Only the models you pick")))),
      picks),
    h("div", { class: "section-title" }, "Limits"),
    h("p", { class: "hint" }, "Useful for automation agents that could loop. 0 means unlimited. Over a limit, requests get HTTP 429 with a Retry-After header."),
    h("div", { class: "two-col" },
      field("Daily token limit", daily, "Resets at midnight (server time).", nextId("kd")),
      field("Monthly token limit", monthly, "Resets on the 1st.", nextId("km"))),
    h("div", { class: "two-col" },
      field("Requests per minute", rpm, "Sliding one-minute window.", nextId("kr")),
      field("Max concurrent requests", maxc, "Stops one key from hogging the GPUs.", nextId("kc"))),
    field("Expires", expires, "Last day the key works (server time). Empty: never.", nextId("ke")),
    field("Allowed addresses", ips, "IP addresses or ranges (CIDR) the key works from, separated by commas. Empty: anywhere. Behind a proxy, trusted_proxies must list it.", nextId("ki")),
    h("div", { class: "field" }, h("span", { class: "label" }, "Priority when a server is busy"),
      h("div", { class: "radio-cards" },
        h("label", { class: "radio-card" }, interactive, h("div", {}, h("b", {}, "Interactive"), h("span", {}, "People waiting on an answer: served first"))),
        h("label", { class: "radio-card" }, batch, h("div", {}, h("b", {}, "Batch"), h("span", {}, "Pipelines and agents: waits behind interactive work, but always gets at least 1 slot in 5"))))),
    h("div", { class: "section-title" }, "Batch API"),
    h("label", { class: "check" }, batchesBox, "Allow the Batch API (/v1/files, /v1/batches)"),
    h("p", { class: "hint" }, `Lets the key upload files of requests that run in the background at batch priority, with results kept for ${(S.config.batches && S.config.batches.retention_days) || 7} days on the router's disk. Each request counts against the key's own limits and quotas.`),
    h("div", { class: "section-title" }, "Debugging"),
    h("label", { class: "check" }, logBodies, "Log request and response bodies"),
    h("p", { class: "hint" }, `Keeps full prompts and replies for this key for ${S.config.request_log_days || 7} days, viewable from the request details. Turn it on only while debugging — prompts can contain private data.`));

  const save = h("button", { class: "btn primary", type: "button" }, existing ? "Save changes" : "Create key");
  const layer = openLayer("drawer", {
    title: existing ? `Edit ${existing.name}` : "Create API key",
    desc: existing ? "The key itself doesn't change." : "The key is shown once after creation.",
    body, foot: [h("button", { class: "btn", type: "button", onclick: () => layer.close() }, "Cancel"), save],
  });

  save.addEventListener("click", async () => {
    err.clear();
    const payload = {
      name: name.value.trim(),
      models: some.checked ? boxes.filter((b) => b.checked).map((b) => b.value) : [],
      max_concurrent: Math.max(0, parseInt(maxc.value, 10) || 0),
      daily_tokens: Math.max(0, parseInt(daily.value, 10) || 0),
      monthly_tokens: Math.max(0, parseInt(monthly.value, 10) || 0),
      rpm: Math.max(0, parseInt(rpm.value, 10) || 0),
      log_bodies: logBodies.checked,
      priority: batch.checked ? "batch" : "interactive",
      allowed_ips: ips.value.split(/[\s,]+/).map((v) => v.trim()).filter(Boolean),
      batches: batchesBox.checked,
    };
    // Sent only when changed: an expiry set as a duration isn't moved to the
    // end of its day by saving other fields.
    if (!existing || expires.value !== expiresWas) payload.expires = expires.value || "never";
    if (!payload.name) { name.setAttribute("aria-invalid", "true"); err.show("Give the key a name."); return; }
    if (some.checked && !payload.models.length) { err.show("Pick at least one model, or choose All models."); return; }
    save.disabled = true;
    try {
      if (existing) {
        await api("PATCH", "/admin/keys/" + encodeURIComponent(existing.id), payload);
        layer.close();
        toast(`Saved ${payload.name}`);
      } else {
        const res = await api("POST", "/admin/keys", payload);
        layer.close();
        showNewKey(res);
      }
      refresh(true);
    } catch (e) {
      err.show(e.message);
    } finally {
      save.disabled = false;
    }
  });
}

// openRotate gives a key a new token: the old one keeps
// working for the grace period chosen, so its clients can be switched.
function openRotate(k) {
  const err = errorBanner();
  const grace = h("select", { class: "select" },
    h("option", { value: "0" }, "Stop working now"),
    h("option", { value: "1h" }, "1 hour"),
    h("option", { value: "24h", selected: true }, "24 hours"),
    h("option", { value: "7d" }, "7 days"));
  const go = h("button", { class: "btn primary", type: "button" }, icon("zap"), "Rotate");
  const m = openLayer("modal", {
    title: `Rotate ${k.name}`, desc: "A new token replaces the current one. Limits, access and usage stay with the key.",
    body: h("div", {}, err, field("The current token keeps working for", grace, "Time to switch its clients over. Each use of the old token is marked in the request log.", nextId("kg"))),
    foot: [h("button", { class: "btn", type: "button", onclick: () => m.close() }, "Cancel"), go],
  });
  go.addEventListener("click", async () => {
    err.clear();
    go.disabled = true;
    try {
      const res = await api("POST", "/admin/keys/" + encodeURIComponent(k.id) + "/rotate", { grace: grace.value });
      m.close();
      showNewKey({ ...res, models: k.models }, `New token for ${res.name}`);
      refresh(true);
    } catch (e) {
      err.show(e.message);
    } finally {
      go.disabled = false;
    }
  });
}

function showNewKey(res, title) {
  const model = (res.models && res.models[0]) || (S.config.models.find((m) => !m.name.endsWith("*")) || { name: "MODEL" }).name;
  const body = h("div", {},
    h("div", { class: "banner warn" }, icon("alert"), h("div", {}, "Copy this key now. For security it's stored hashed and can't be shown again.")),
    h("div", { class: "secret" }, h("code", {}, res.key), copyBtn(res.key, "Copy")),
    h("div", { class: "section-title" }, "Connect a client"),
    codeTabs(snippets(res.key, model)));
  const m = openLayer("modal", { title: title || `Key created for ${res.name}`, desc: `Base URL ${baseURL()}`, body,
    foot: [h("button", { class: "btn primary", type: "button", onclick: () => m.close() }, "Done")] });
}

// ---- Usage
PAGES.usage = {
  title: "Usage",
  sig: () => JSON.stringify([S.range, S.group, S.metric, S.usage.series]),
  render() {
    const days = dayRange(S.usage.today, S.range);
    const rows = rowsIn(S.range);
    const kind = S.group === "person" && !anyPerson() ? "user" : S.group;
    if (S.metric === "cost" && !anyCost()) S.metric = "tokens";
    const metricName = { tokens: "Tokens", requests: "Requests", cost: "Cost" }[S.metric];
    const set = (k, v) => { S[k] = v; store.set(k, v); refresh(true); };
    const out = h("div", { class: "page" }, pageHead("Usage", "Token and request volume by key, person and model."));
    out.append(h("div", { class: "filters" },
      seg([{ v: 7, label: "7 days" }, { v: 30, label: "30 days" }, { v: 90, label: "90 days" }], S.range, setRange, "Date range"),
      seg([{ v: "user", label: "By key" }, ...(anyPerson() ? [{ v: "person", label: "By person" }] : []), { v: "model", label: "By model" }], kind, (v) => set("group", v), "Group by"),
      seg([{ v: "tokens", label: "Tokens" }, { v: "requests", label: "Requests" }, ...(anyCost() ? [{ v: "cost", label: "Cost" }] : [])], S.metric, (v) => set("metric", v), "Metric"),
      h("span", { class: "spacer" }),
      h("button", { class: "btn", type: "button", onclick: () => exportCSV(rows) }, icon("download"), "Export CSV")));

    out.append(card(`${metricName} by ${kind === "user" ? "key" : kind}`, `Daily, last ${S.range} days`, stackedBars({
      days, series: pivot(rows, days, kind, S.metric), fmt: S.metric === "cost" ? fmtMoneyTick : fmtShort, fmtFull: metricFmt(S.metric), unit: S.metric === "cost" ? "" : S.metric, emptyText: "No usage in this range yet",
    })));

    const groups = new Map();
    for (const r of rows) {
      const k = groupOf(kind, r);
      const g = groups.get(k) || [];
      g.push(r);
      groups.set(k, g);
    }
    const sortKey = (t) => (S.metric === "cost" ? t.cost : S.metric === "requests" ? t.requests : t.total);
    const totals = [...groups.entries()].map(([name, rs]) => ({ name, ...sumRows(rs) })).sort((a, b) => sortKey(b) - sortKey(a) || b.total - a.total);
    const pick = (t) => (S.metric === "tokens" ? t.total : S.metric === "cost" ? t.cost : t.requests);
    const withCost = anyCost();
    const grand = totals.reduce((a, t) => a + pick(t), 0) || 1;
    const trows = totals.map((t) => {
      const share = (pick(t) / grand) * 100;
      const fill = h("i", { class: "fill" });
      fill.style.width = share + "%";
      return h("tr", {},
        h("td", {}, who(kind, t.name)),
        h("td", { class: "num" }, fmtInt(t.requests)),
        h("td", { class: "num" }, fmtInt(t.prompt)),
        h("td", { class: "num" }, fmtInt(t.completion)),
        h("td", { class: "num" }, fmtInt(t.total)),
        withCost ? h("td", { class: "num", title: t.costPartial ? partialNote(t) : null }, t.cost || t.costPartial ? costText(t) : h("span", { class: "muted" }, "—")) : null,
        h("td", { class: "num" }, t.errors ? h("span", {}, fmtInt(t.errors), h("span", { class: "muted" }, ` · ${((t.errors / t.requests) * 100).toFixed(1)}%`)) : h("span", { class: "muted" }, "0")),
        h("td", {}, h("span", { class: "share " + colorCls(kind, t.name) }, h("span", { class: "track" }, fill), h("span", { class: "muted" }, share.toFixed(share < 10 ? 1 : 0) + "%"))));
    });
    out.append(h("section", { class: "card" },
      h("div", { class: "card-head" }, h("div", {}, h("h2", {}, `Totals by ${kind === "user" ? "key" : kind}`), h("div", { class: "sub" }, `Last ${S.range} days`))),
      h("div", { class: "card-body" }, tableCard([h("th", {}, kind === "user" ? "Key" : kind === "person" ? "Person" : "Model"), h("th", { class: "num" }, "Requests"), h("th", { class: "num" }, "Prompt"), h("th", { class: "num" }, "Completion"), h("th", { class: "num" }, "Total tokens"), withCost ? h("th", { class: "num" }, "Cost") : null, h("th", { class: "num" }, "Errors"), h("th", {}, "Share of " + S.metric)].filter(Boolean), trows, "No usage in this range yet"))));

    const users = uniq(rows.map((r) => r.user)).sort((a, b) => (S.colors.user.get(a) ?? 99) - (S.colors.user.get(b) ?? 99));
    const models = uniq(rows.map((r) => r.model)).sort((a, b) => (S.colors.model.get(a) ?? 99) - (S.colors.model.get(b) ?? 99));
    if (users.length && models.length) {
      const val = metricOf(S.metric);
      const cell = new Map();
      for (const r of rows) cell.set(r.user + "\x00" + r.model, (cell.get(r.user + "\x00" + r.model) || 0) + val(r));
      const max = Math.max(...cell.values(), 1);
      const mrows = users.map((u) => h("tr", {}, h("td", {}, who("user", u)), ...models.map((m) => {
        const v = cell.get(u + "\x00" + m) || 0;
        const lvl = v ? Math.min(5, 1 + Math.floor((v / max) * 4.999)) : 0;
        return h("td", { class: "heat" + (lvl ? " h" + lvl : " muted"), title: `${u} · ${m}: ${metricFmt(S.metric)(v)} ${S.metric === "cost" ? "" : S.metric}` }, v ? (S.metric === "cost" ? fmtUSD(v) : fmtShort(v)) : "·");
      })));
      out.append(h("section", { class: "card" },
        h("div", { class: "card-head" }, h("div", {}, h("h2", {}, "Keys × models"), h("div", { class: "sub" }, `${metricName}, last ${S.range} days · darker = more`))),
        h("div", { class: "card-body" }, tableCard([h("th", {}, "Key"), ...models.map((m) => h("th", { class: "num mono" }, m))], mrows, ""))));
    }
    return out;
  },
};

// ---- Costs (GET /admin/costs): machines, cloud equivalent, savings
// money shows a signed dollar amount (a saving can be negative).
const money = (v) => (v < 0 ? "−" + fmtUSD(-v) : fmtUSD(v));
const perM = (v) => (v == null ? "—" : money(v) + " / 1M");
// busyPct shows a small share with a decimal: a team's machines are often
// busy a few percent of the time.
const busyPct = (v) => (v == null ? "—" : v > 0 && v < 0.001 ? "<0.1%" : (v * 100).toFixed(v < 0.1 ? 1 : 0) + "%");

// MACHINE_CLASSES colors machines in the Costs chart and table, in config order.
const MACHINE_CLASSES = ["c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8"];

// saveMachines saves the machine list against ifMatch: the config the
// editor showed, so a change made meanwhile isn't overwritten.
async function saveMachines(machines, ifMatch) {
  S.config = await api("PUT", "/admin/config", { machines }, ifMatch);
}

const MACHINE_CONFLICT = "The machines changed since you opened this (another admin, or an edit to config.json). Nothing was saved: close this form, reopen the machine and apply your change again.";

// backendHost is a backend URL's hostname as machines list it: lowercase,
// an IPv6 address without brackets ("" if the URL can't be read).
function backendHost(url) {
  try { return new URL(url).hostname.replace(/^\[|\]$/g, ""); } catch { return ""; }
}

// selfHostedHosts lists the hosts of backends serving a model with no
// per-token price: the ones a machine's cost can cover.
function selfHostedHosts() {
  const out = new Set();
  for (const m of S.config.models) {
    if (paidPricing(m.pricing)) continue;
    for (const b of m.backends) { const hn = backendHost(b.url); if (hn) out.add(hn); }
  }
  return [...out].sort();
}

function openMachineEditor(existing, presetHost) {
  const openedAt = S.configEtag; // saved against the config this form showed
  const err = errorBanner();
  const machines = S.config.machines || [];
  const name = h("input", { class: "input", value: existing ? existing.name : "", placeholder: "e.g. gpu-one or gpu-two", autocomplete: "off" });
  // Hosts are picked from the backends' URLs, which already name them; only
  // a host no backend uses now (past traffic, a server being set up) is typed.
  const mine = new Set(existing ? existing.hosts : presetHost ? [presetHost] : []);
  const ownerOf = new Map(machines.filter((m) => !existing || m.name !== existing.name).flatMap((m) => m.hosts.map((x) => [x, m.name])));
  const known = selfHostedHosts();
  const hostBoxes = known.map((x) => h("input", { type: "checkbox", value: x, checked: mine.has(x), disabled: ownerOf.has(x) && !mine.has(x) }));
  const hostPicks = known.length ? h("div", { class: "model-picks" }, known.map((x, i) => h("label", { class: "check", title: ownerOf.has(x) ? `On ${ownerOf.get(x)}` : "" }, hostBoxes[i],
    h("span", { class: "mono" }, x), ownerOf.has(x) ? h("span", { class: "muted" }, ` · ${ownerOf.get(x)}`) : null))) : null;
  const hosts = h("input", { class: "input mono", value: [...mine].filter((x) => !known.includes(x)).join(", "), placeholder: known.length ? "Other hosts, if any" : "192.0.2.10, gpu1.lan" });
  const hourly = h("input", { class: "input", type: "number", min: "0", max: "1000", step: "0.01", value: existing ? String(existing.hourly_cost) : "" });
  const since = h("input", { class: "input", type: "date", value: existing && existing.since ? existing.since : "" });
  const numIn = (ph) => h("input", { class: "input", type: "number", min: "0", step: "any", placeholder: ph });
  const price = numIn("4000"), years = numIn("3"), watts = numIn("200"), kwh = numIn("0.30");
  // One electricity rate usually covers every machine: this browser keeps
  // the last one entered, so it isn't typed for each (the calculator's
  // inputs aren't saved with the machine; only hourly_cost is).
  kwh.value = store.get("kwh", "");
  const calcOut = h("div", { class: "hint" }, "Fill in what you know; the hourly cost updates.");
  const calc = () => {
    const p = Number(price.value) || 0, y = Number(years.value) || 0, w = Number(watts.value) || 0, k = Number(kwh.value) || 0;
    const dep = p > 0 && y > 0 ? p / (y * 8760) : 0;
    const power = (w / 1000) * k;
    if (!dep && !power) return;
    const v = dep + power;
    hourly.value = v.toFixed(4);
    calcOut.textContent = `${fmtUSD(dep)}/h hardware + ${fmtUSD(power)}/h power = ${fmtUSD(v)}/h · about ${fmtUSD(v * 730)} a month`;
  };
  for (const i of [price, years, watts, kwh]) i.addEventListener("input", calc);
  kwh.addEventListener("change", () => { if (Number(kwh.value) > 0) store.set("kwh", kwh.value); });
  const body = h("div", {}, err,
    field("Name", name, "Shown on the Costs page.", nextId("mn")),
    hostPicks ? h("div", { class: "field" }, h("label", {}, "Hosts"), hostPicks) : null,
    field(hostPicks ? "Other hosts" : "Hosts", hosts, (hostPicks ? "The hosts above come from your backends' URLs. Add any other hostname or IP here, comma-separated. " : "Hostnames or IPs of its backends' URLs, comma-separated. ") + "Every port on a host counts (vLLM on :8000 and llama.cpp on :9000 are one machine).", nextId("mh")),
    field("Cost per hour (USD)", hourly, "Charged around the clock, busy or idle: hardware wear plus power.", nextId("mc")),
    field("In service since", since, "Optional. It costs nothing before this day.", nextId("ms")),
    h("div", { class: "section-title" }, "Work it out"),
    h("div", { class: "two-col" },
      field("Purchase price (USD)", price, null, nextId("mp")),
      field("Years of use", years, null, nextId("my"))),
    h("div", { class: "two-col" },
      field("Average watts", watts, "At the wall, typical load.", nextId("mw")),
      field("Electricity (USD per kWh)", kwh, null, nextId("mk"))),
    calcOut);
  const save = h("button", { class: "btn primary", type: "button" }, existing ? "Save changes" : "Add machine");
  const remove = existing ? confirmBtn("Remove", "Remove machine?", async () => {
    try {
      await saveMachines(machines.filter((m) => m.name !== existing.name), openedAt);
      layer.close();
      toast(`Removed ${existing.name}`);
      refresh(true);
    } catch (e) { err.show(e.conflict ? MACHINE_CONFLICT : e.message); }
  }) : null;
  const layer = openLayer("drawer", {
    title: existing ? `Edit ${existing.name}` : "Add machine",
    desc: "A computer your self-hosted backends run on, and what it costs to keep running.",
    body, foot: [remove, h("span", { class: "spacer" }), h("button", { class: "btn", type: "button", onclick: () => layer.close() }, "Cancel"), save].filter(Boolean),
  });
  save.addEventListener("click", async () => {
    err.clear();
    const typed = hosts.value.split(/[\s,]+/).map((s) => s.trim().toLowerCase().replace(/^\[|\]$/g, "")).filter(Boolean); // as the server keeps them
    const m = { name: name.value.trim(), hosts: [...new Set([...hostBoxes.filter((b) => b.checked).map((b) => b.value), ...typed])], hourly_cost: Number(hourly.value) };
    if (since.value) m.since = since.value;
    if (!m.name) { err.show("Give the machine a name."); return; }
    if (!m.hosts.length) { err.show("List at least one host."); return; }
    if (hourly.value === "" || !(m.hourly_cost >= 0)) { err.show("Enter the cost per hour (0 or more), or work it out below."); return; }
    const next = existing ? machines.map((x) => (x.name === existing.name ? m : x)) : [...machines, m];
    save.disabled = true;
    try {
      await saveMachines(next, openedAt);
      layer.close();
      toast(existing ? `Saved ${m.name}` : `Added ${m.name}`);
      refresh(true);
    } catch (e) {
      err.show(e.conflict ? MACHINE_CONFLICT : e.message);
    } finally {
      save.disabled = false;
    }
  });
}

// editModelCost opens a model's form at Cost tracking: a model's prices
// (what it charges, the cloud price it is compared with) are edited in one
// place.
function editModelCost(modelName) {
  const model = S.config.models.find((m) => m.name === modelName);
  if (!model) { toast(`${modelName} isn't a configured model any more`, "error"); return; }
  openModelEditor(model, "cost");
}

function exportCostsCSV(c) {
  const lines = ["model,requests,tokens,paid_usd,machine_usd,cloud_equivalent_usd,saved_usd,cost_partial_requests"];
  for (const m of c.models) lines.push([m.model, m.requests, m.tokens, m.paid_cost.toFixed(6), m.machine_cost.toFixed(6), m.reference_cost == null ? "" : m.reference_cost.toFixed(6), m.saved == null ? "" : m.saved.toFixed(6), m.cost_partial || 0].map(csvCell).join(","));
  lines.push("", "machine,hourly_usd,hours,cost_usd,requests,tokens,usd_per_1m_tokens,utilization");
  for (const m of c.machines) lines.push([m.name, m.hourly_cost, m.hours.toFixed(2), m.cost.toFixed(6), m.requests, m.tokens, m.per_million == null ? "" : m.per_million.toFixed(6), m.utilization == null ? "" : m.utilization.toFixed(4)].map(csvCell).join(","));
  const url = URL.createObjectURL(new Blob([lines.join("\n") + "\n"], { type: "text/csv" }));
  const a = h("a", { href: url, download: `llmodelrouter-costs-${c.today}-${c.days}d.csv` });
  document.body.append(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

PAGES.costs = {
  title: "Costs",
  sig: () => JSON.stringify([S.range, S.costs, S.config.machines, S.config.models.map((m) => [m.name, m.reference_model, m.reference_pricing, m.pricing, m.backends.map((b) => b.url)])]),
  render() {
    const c = S.costs;
    const rangeSeg = seg([{ v: 7, label: "7 days" }, { v: 30, label: "30 days" }, { v: 90, label: "90 days" }], S.range, setRange, "Date range");
    const addBtn = h("button", { class: "btn admin-only", type: "button", onclick: () => openMachineEditor(null) }, icon("plus"), "Add machine");
    const out = h("div", { class: "page" }, pageHead("Costs", "What your machines cost per token, how busy they are, and what the same traffic would cost on a cloud API.", rangeSeg));
    if (!c) {
      out.append(emptyState("dollar", "Costs aren't available", "This router didn't answer GET /admin/costs. Check the router logs and your connection."));
      return out;
    }
    const machines = S.config.machines || [];
    const compared = S.config.models.some((m) => cloudPriceOf(m));
    if (!machines.length && !compared) {
      out.append(emptyState("dollar", "Set up cost tracking",
        "Add the machines your models run on, with what each costs an hour, and choose a cloud price to compare your local models with (Set cloud price below, or Cost tracking when you edit a model). The page then shows your real cost per token, how busy each machine is, and what you saved. History is included: it works from the usage you already have.",
        h("div", { class: "row" }, h("button", { class: "btn primary admin-only", type: "button", onclick: () => openMachineEditor(null, c.unassigned[0] && c.unassigned[0].host) }, icon("plus"), "Add machine"))));
    }

    for (const u of c.unassigned) {
      out.append(h("div", { class: "banner info" }, icon("server"), h("div", {},
        h("span", { class: "mono", title: (u.origins || []).join("\n") }, u.host), (u.origins || []).length > 1 ? ` (${u.origins.length} servers)` : "",
        ` served ${fmtShort(u.tokens)} tokens (${fmtInt(u.requests)} requests) but isn't on a machine, so its cost isn't counted. `,
        h("button", { class: "btn sm admin-only", type: "button", onclick: () => openMachineEditor(null, u.host) }, "Add machine"))));
    }

    const t = c.totals;
    const tile = (ic, label, value, sub) => h("div", { class: "card tile" }, h("div", { class: "tile-label" }, icon(ic), label), h("div", { class: "tile-value" }, value), h("div", { class: "tile-sub" }, sub));
    const pctSaved = t.cloud_equivalent > 0 ? Math.round((t.saved / t.cloud_equivalent) * 100) : null;
    out.append(h("div", { class: "grid g-tiles" },
      tile("dollar", "Spent", boundText("≥ ", t.cost_partial) + money(t.spent), `${money(t.machines)} machines · ${boundText("≥ ", t.cost_partial)}${money(t.paid)} paid APIs` + (t.cost_partial > 0 ? ` · ${fmtInt(t.cost_partial)} request${t.cost_partial === 1 ? "" : "s"} with incomplete cost` : "")),
      t.compared ? tile("cloud", "Cloud equivalent", money(t.cloud_equivalent), "The compared models' tokens at their cloud prices") : null,
      t.compared ? (t.saved >= 0
        ? tile("trend", "Saved", boundText("≤ ", t.cost_partial) + money(t.saved), (pctSaved == null ? "" : `${pctSaved}% of the cloud price`) + (t.idle_cost > 0 ? ` · after ${money(t.idle_cost)} of idle machines` : ""))
        : tile("trend", "Over the cloud price", boundText("≥ ", t.cost_partial) + money(-t.saved), (pctSaved == null ? "" : `${-pctSaved}% more than the cloud would charge`) + (t.idle_cost > 0 ? ` · ${money(t.idle_cost)} of it idle machines` : ""))) : null,
      t.not_compared_tokens > 0 ? tile("tokens", "Not compared", fmtShort(t.not_compared_tokens), "Tokens of models with no cloud price set") : null,
    ));

    // Daily spend: each machine, plus paid APIs.
    const days = c.by_day.map((d) => d.day);
    const series = c.machines.map((m, i) => ({ name: m.name, cls: MACHINE_CLASSES[i % 8], values: m.days.map((d) => d.cost) }));
    if (c.by_day.some((d) => d.paid > 0)) series.push({ name: "Paid APIs", cls: "c0", values: c.by_day.map((d) => d.paid) });
    out.append(card("Spending", `Daily, last ${c.days} days${t.compared ? ` · cloud equivalent ${money(t.cloud_equivalent)}` : ""}`, stackedBars({
      days, series: series.filter((s) => s.values.some((v) => v > 0)), fmt: fmtMoneyTick, fmtFull: money, emptyText: "No costs in this range: add a machine, or price a cloud model",
    })));

    const mrows = c.machines.map((m, i) => h("tr", {},
      h("td", {}, h("span", { class: "who" }, h("i", { class: "dot " + MACHINE_CLASSES[i % 8] }), h("span", {}, m.name)), h("div", { class: "muted mono" }, m.hosts.join(", "))),
      h("td", { class: "num" }, fmtUSD(m.hourly_cost) + "/h"),
      h("td", { class: "num", title: `${m.hours.toFixed(1)} hours in service in this range` }, money(m.cost)),
      h("td", { class: "num" }, fmtShort(m.tokens)),
      h("td", { class: "num" }, perM(m.per_million)),
      h("td", {}, m.utilization == null
        ? h("span", { class: "muted", title: "Set max_concurrent on its backends to see this" }, "—")
        : h("div", { class: "row busy", title: `Busy slot time over ${m.slots} slot${m.slots === 1 ? "" : "s"}` }, meter(m.utilization, 0.8, 0.95), h("span", { class: "muted" }, busyPct(m.utilization)))),
      h("td", { class: "row-act" }, h("button", { class: "btn ghost sm admin-only", type: "button", onclick: () => openMachineEditor(machines.find((x) => x.name === m.name)) }, icon("edit"), "Edit"))));
    out.append(h("section", { class: "card" },
      h("div", { class: "card-head" }, h("div", {}, h("h2", {}, "Machines"), h("div", { class: "sub" }, "Busy is the share of their request slots in use")), addBtn),
      h("div", { class: "card-body" }, tableCard([h("th", {}, "Machine"), h("th", { class: "num" }, "Rate"), h("th", { class: "num" }, "Cost"), h("th", { class: "num" }, "Tokens"), h("th", { class: "num" }, "Per 1M tokens"), h("th", {}, "Busy"), h("th", {})], mrows, "No machines yet"))));

    const configured = new Set(S.config.models.map((m) => m.name));
    const modelRows = c.models.map((m) => h("tr", {},
      h("td", {}, who("model", m.model)),
      h("td", { class: "num" }, fmtShort(m.tokens)),
      h("td", { class: "num", title: `${money(m.machine_cost)} machines · ${money(m.paid_cost)} paid` + (m.cost_partial > 0 ? ` · ${partialNote({ costPartial: m.cost_partial })}` : "") }, boundText("≥ ", m.cost_partial) + money(m.machine_cost + m.paid_cost)),
      h("td", { class: "num", title: m.reference_cost == null ? "" : m.reference_model ? `At ${m.reference_model}'s price` : "At its own cloud price" }, m.reference_cost == null ? h("span", { class: "muted" }, "—") : money(m.reference_cost)),
      h("td", { class: "num" }, m.saved == null ? h("span", { class: "muted" }, "—") : h("span", { class: m.saved < 0 ? "amt-bad" : "amt-good" }, boundText("≤ ", m.cost_partial) + money(m.saved))),
      h("td", { class: "row-act" }, configured.has(m.model) ? h("button", { class: "btn ghost sm admin-only", type: "button", onclick: () => editModelCost(m.model) }, icon("edit"), m.reference_cost == null ? "Set cloud price" : "Cloud price") : null)));
    out.append(h("section", { class: "card" },
      h("div", { class: "card-head" }, h("div", {}, h("h2", {}, "Models"), h("div", { class: "sub" }, `Last ${c.days} days · a machine's cost is shared between its models by the time each kept it busy`)),
        h("button", { class: "btn ghost sm", type: "button", onclick: () => exportCostsCSV(c) }, icon("download"), "Export CSV")),
      h("div", { class: "card-body" }, tableCard([h("th", {}, "Model"), h("th", { class: "num" }, "Tokens"), h("th", { class: "num" }, "Spent"), h("th", { class: "num" }, "Cloud equivalent"), h("th", { class: "num" }, "Saved"), h("th", {})], modelRows, "No traffic in this range yet"))));
    out.append(h("p", { class: "hint" }, "Cloud prices apply to past traffic too, and don't count prompt caching. Machine costs run around the clock from their start date. Busy counts the time backends spent answering, not GPU load."));
    return out;
  },
};

// csvCell encodes one CSV cell. Text that a spreadsheet would read as a
// formula (=, +, -, @, tab, CR first: an upstream error message can say
// "=HYPERLINK(...)") gets a leading ' so it stays text; numbers stay numbers.
function csvCell(v) {
  if (typeof v === "number") return String(v);
  let s = String(v);
  if (/^[=+\-@\t\r]/.test(s)) s = "'" + s;
  return /[",\n\r]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
}

function exportCSV(rows) {
  const esc = csvCell;
  const lines = ["day,user,end_user,model,requests,errors,prompt_tokens,completion_tokens,total_tokens,cost_usd,cost_partial_requests"];
  for (const r of rows) lines.push([r.day, r.user, r.end_user || "", r.model, r.requests, r.errors, r.prompt_tokens, r.completion_tokens, r.total_tokens, (r.cost || 0).toFixed(6), r.cost_partial || 0].map(esc).join(","));
  const url = URL.createObjectURL(new Blob([lines.join("\n") + "\n"], { type: "text/csv" }));
  const a = h("a", { href: url, download: `llmodelrouter-usage-${S.usage.today}-${S.range}d.csv` });
  document.body.append(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// ---- Requests
const shortEndpoint = (e) => ({ "/chat/completions": "chat", "/completions": "completion", "/embeddings": "embeddings", "/responses": "responses" })[e] || e;
const recId = (r) => `${r.ts}|${r.key_id}|${r.latency_ms}|${r.model}`;

async function viewBody(id) {
  try {
    const e = await api("GET", "/admin/bodies/" + encodeURIComponent(id));
    const reqText = e.request ? JSON.stringify(e.request, null, 2) : e.request_text || "";
    const block = (title, text) => h("div", { class: "body-block" }, h("div", { class: "section-title" }, title), h("div", { class: "code" }, h("pre", { class: "config-pre" }, text || "(empty)"), copyBtn(text || "")));
    const m = openLayer("modal", {
      title: `${e.user} → ${e.model}`, desc: `${new Date(e.ts).toLocaleString()} · ${e.endpoint} · HTTP ${e.status}${e.truncated ? " · truncated at 256 KB" : ""}`,
      body: h("div", {}, block("Request", reqText), e.reasoning ? block("Reasoning", e.reasoning) : null, block("Response", e.response)),
      foot: [h("button", { class: "btn primary", type: "button", onclick: () => m.close() }, "Close")],
    });
  } catch (err) {
    toast(err.message, "error");
  }
}

// timingText: a request's timings under their own names. The first event
// (first_byte_ms) may be a role-only chunk; the first token (ttft_ms) waits
// for prefill, so a slow start shows as the gap between them. ttft_ms is
// when the client got it; when the credential guard held the backend's
// first output back (upstream_ttft_ms earlier), how long is said too. All
// count from arrival; attempt_ttft_ms counts from when the serving attempt
// was sent (the backend's own time, without queueing or earlier attempts),
// shown when that differs.
function timingText(r) {
  const parts = [];
  if (r.first_byte_ms) parts.push(`first event ${fmtMs(r.first_byte_ms)}`);
  if (r.ttft_ms) parts.push(`first token ${fmtMs(r.ttft_ms)}`);
  if (r.attempt_ttft_ms && r.upstream_ttft_ms && r.attempt_ttft_ms < r.upstream_ttft_ms) {
    parts.push(`${fmtMs(r.attempt_ttft_ms)} after the backend got it`);
  }
  if (r.ttft_ms && r.upstream_ttft_ms && r.ttft_ms > r.upstream_ttft_ms) {
    parts.push(`held back ${fmtMs(r.ttft_ms - r.upstream_ttft_ms)} by the credential guard`);
  }
  parts.push(`total ${fmtMs(r.latency_ms)}`);
  if (r.queue_ms) parts.push(`queued ${fmtMs(r.queue_ms)}`);
  return parts.join(" · ");
}

function requestTable(records, expandable) {
  const full = expandable;
  const head = [h("th", {}, "Time"), h("th", {}, "User"), h("th", {}, "Model"), full ? h("th", {}, "Endpoint") : null, h("th", {}, "Status"),
    h("th", { class: "num" }, "Tokens in → out"), h("th", { class: "num" }, "First token"), h("th", { class: "num" }, "Duration"), full ? h("th", {}, "Backend") : null].filter(Boolean);
  const rows = [];
  for (const r of records) {
    const id = recId(r);
    const open = expandable && S.req.open === id;
    const tr = h("tr", { class: expandable ? "clickable" : "", title: new Date(r.ts).toLocaleString() },
      h("td", { class: "num" }, clock(r.ts)),
      h("td", {}, who("user", r.user)),
      h("td", {}, h("span", { class: "mono" }, r.model), r.served_by ? h("span", { class: "muted", title: r.variant === "canary" ? "Served by the model's canary" : "Served by fallback model" }, " → " + r.served_by) : null,
        r.variant ? h("span", { class: "chip", title: r.variant === "shadow" ? `A copy of a ${r.shadow_for} request, sent to its shadow` : "Sent to the model's canary first" }, r.variant === "shadow" ? "shadow of " + r.shadow_for : "canary") : null,
        r.batch_id ? h("span", { class: "chip", title: `Request ${r.custom_id} of batch ${r.batch_id}` }, "batch") : null),
      full ? h("td", { title: r.endpoint }, h("span", { class: "muted" }, shortEndpoint(r.endpoint)), r.stream ? h("span", { class: "muted" }, " · stream") : null) : null,
      h("td", {}, r.status < 400 && r.fail === "partial" ? pill({ cls: "warn", icon: "alert", label: "Partial" }) : r.error && r.status < 400 ? pill({ cls: "warn", icon: "alert", label: r.error === "client disconnected" ? "Client left" : "Incomplete" }) : statusPill(r.status)),
      h("td", { class: "num", title: r.estimated ? "Estimated: the stream ended before the server reported usage" : null }, r.tokens_unknown ? h("span", { class: "muted", title: "The backend generated an answer, but the router gave up before any usage came back" }, "unknown") : r.total_tokens ? [`${r.estimated ? "~" : ""}${fmtInt(r.prompt_tokens)} → ${fmtInt(r.completion_tokens)}`, r.finish === "length" ? h("span", { class: "cutoff", title: "Stopped at the token limit (finish_reason length)" }, " · limit") : null, r.uncounted_tokens ? h("span", { class: "muted", title: "Charged to the key's quota for failed attempts that may have run; not in these tokens" }, ` · +${fmtInt(r.uncounted_tokens)} quota`) : null] : h("span", { class: "muted" }, "—")),
      h("td", { class: "num" }, r.ttft_ms ? fmtMs(r.ttft_ms) : h("span", { class: "muted" }, "—")),
      h("td", { class: "num" }, fmtMs(r.latency_ms)),
      full ? h("td", { class: "muted" }, r.backend ? h("span", { class: "truncate mono" }, hostOf(r.backend)) : "—") : null);
    if (expandable) {
      tr.addEventListener("click", () => { S.req.open = open ? null : id; rerender(); });
    }
    rows.push(tr);
    if (open) {
      rows.push(h("tr", { class: "detail" }, h("td", { colspan: head.length },
        h("dl", { class: "kv" },
          h("dt", {}, "Time"), h("dd", {}, new Date(r.ts).toLocaleString()),
          h("dt", {}, "Key"), h("dd", {}, `${r.user} (id ${r.key_id || "—"})`),
          r.end_user ? [h("dt", {}, "Person"), h("dd", {}, r.end_user)] : null,
          h("dt", {}, "Endpoint"), h("dd", { class: "mono" }, "/v1" + r.endpoint),
          h("dt", {}, "Backend"), h("dd", { class: "mono" }, r.backend || "none — failed before routing"),
          h("dt", {}, "Streaming"), h("dd", {}, r.stream ? "yes" : "no"),
          r.batch_id ? [h("dt", {}, "Batch"), h("dd", { class: "mono" }, `${r.batch_id} · ${r.custom_id}`)] : null,
          r.variant === "canary" ? [h("dt", {}, "Canary"), h("dd", {}, r.served_by ? `In ${r.model}'s canary share: answered by ${r.served_by}` : `In ${r.model}'s canary share; the canary failed, and ${r.model} answered`)] : null,
          r.variant === "shadow" ? [h("dt", {}, "Shadow"), h("dd", {}, `A copy of a ${r.shadow_for} request (rid ${r.shadow_of}), sent to its shadow; the answer was thrown away`)] : null,
          r.served_by && r.variant !== "canary" ? [h("dt", {}, "Fallback"), h("dd", {}, `Every ${r.model} backend failed; answered by ${r.served_by}`)] : null,
          r.missing_choices ? [h("dt", {}, "Choices"), h("dd", {}, `${r.missing_choices} fewer than asked for (n): the backend may ignore n`)] : null,
          r.null_finish ? [h("dt", {}, "Finish"), h("dd", {}, "null: the backend didn't say the answer was complete")] : null,
          r.missing_finish ? [h("dt", {}, "Finish"), h("dd", {}, "missing: the backend didn't say the answer was complete (set lenient_finish on a backend whose engine never sends one)")] : null,
          r.applied ? [h("dt", {}, "Parameters"), h("dd", {}, r.applied)] : null,
          r.picked ? [h("dt", {}, "Why this backend"), h("dd", {}, r.picked)] : null,
          r.attempt_log && r.attempt_log.length > 1
            ? [h("dt", {}, "Attempts"), h("dd", {}, h("ol", { class: "attempts" }, ...r.attempt_log.map((a) =>
                h("li", {}, h("span", { class: "mono" }, a.backend), ` — ${a.outcome}${a.status ? " (HTTP " + a.status + ")" : ""} after ${fmtMs(a.ms)}${a.error ? ": " + a.error : ""}`))))]
            : r.attempts > 1 ? [h("dt", {}, "Attempts"), h("dd", {}, `${r.attempts}` + (r.failed_attempt_ms ? ` (${fmtMs(r.failed_attempt_ms)} spent on the failed ones)` : "") + (r.attempt_errors && r.attempt_errors.length ? ` — earlier: ${r.attempt_errors.join("; ")}` : ""))] : null,
          r.id ? [h("dt", {}, "Request ID"), h("dd", { class: "mono" }, r.id)] : null,
          r.trace_id ? [h("dt", {}, "Trace ID"), h("dd", { class: "mono" }, r.trace_id)] : null,
          h("dt", {}, "Tokens"), h("dd", {}, `${fmtInt(r.prompt_tokens)} prompt + ${fmtInt(r.completion_tokens)} completion = ${fmtInt(r.total_tokens)}${r.estimated ? " (estimated: the backend didn't report usage)" : ""}${r.usage_unreadable ? " (the backend's usage had fields of the wrong type, left out)" : ""}`),
          r.cached_tokens != null && r.prompt_tokens ? [h("dt", {}, "Prompt cache"), h("dd", {}, `${fmtInt(r.cached_tokens)} of ${fmtInt(r.prompt_tokens)} prompt tokens reused (${Math.round(100 * r.cached_tokens / r.prompt_tokens)}%)`)] : null,
          r.reasoning_tokens ? [h("dt", {}, "Reasoning"), h("dd", {}, r.completion_tokens >= r.reasoning_tokens ? `${fmtInt(r.reasoning_tokens)} of ${fmtInt(r.completion_tokens)} completion tokens` : `${fmtInt(r.reasoning_tokens)} tokens`)] : null,
          r.no_content || r.tool_text ? [h("dt", {}, "Answer"), h("dd", {}, r.no_content ? "empty: no text and no tool call" : "contains tool-call markup as text (the server didn't parse the tool call)")] : null,
          r.tools || r.greedy ? [h("dt", {}, "Request"), h("dd", {}, [r.tools ? (r.tool_required ? "tools offered, call required" : "tools offered") : "", r.greedy ? "temperature 0" : ""].filter(Boolean).join(" · "))] : null,
          r.tokens_unknown ? [h("dt", {}, "Usage"), h("dd", {}, "Unknown: the backend kept generating, but the router gave up before usage came back. The tokens above are not the real cost.")] : null,
          r.uncounted_tokens ? [h("dt", {}, "Quota charge"), h("dd", {}, `${fmtInt(r.uncounted_tokens)} more tokens counted against the key's quota: ${r.uncounted_attempts === 1 ? "a failed attempt" : `${fmtInt(r.uncounted_attempts)} failed attempts`} may have run at the backend without reporting usage. Not in the tokens or cost above.`)] : null,
          r.finish ? [h("dt", {}, "Finished"), h("dd", {}, r.finish === "length" ? "length: cut off at the token limit" : r.finish)] : null,
          h("dt", {}, "Output cap"), h("dd", {}, r.max_tokens ? `${fmtInt(r.max_tokens)} tokens (max_tokens)` : "none set"),
          h("dt", {}, "Timing"), h("dd", {}, timingText(r)),
          r.cost || r.cost_partial ? [h("dt", {}, "Cost"), h("dd", {}, r.cost_partial ? `at least ${fmtUSD(r.cost || 0)} (partial: work without a usage split, or failed attempts that may have run, isn't priced)` : fmtUSD(r.cost))] : null,
          r.error ? [h("dt", {}, "Error"), h("dd", { class: "mono" }, r.error)] : null,
          r.body_id ? [h("dt", {}, "Logged body"), h("dd", {}, h("button", { class: "btn sm admin-only", type: "button", onclick: (ev) => { ev.stopPropagation(); viewBody(r.body_id); } }, icon("file"), "View request & response"),
            (r.endpoint === "/chat/completions" || r.endpoint === "/completions") && r.status < 400 ? h("button", { class: "btn sm admin-only", type: "button", onclick: (ev) => { ev.stopPropagation(); openReplay(r); } }, icon("play"), "Replay against…") : null)] : null))));
    }
  }
  return tableCard(head, rows, "No requests yet — send one with any OpenAI client.");
}

PAGES.requests = {
  title: "Requests",
  sig: () => JSON.stringify(S.req.mode === "history" ? ["h", S.hist, S.req.open] : [S.req.live ? S.usage.recent : S.req.snapshot, S.req.user, S.req.model, S.req.errors, S.req.live, S.req.open, S.req.limit]),
  render() {
    if (S.req.mode === "history") return renderHistory();
    const source = S.req.live ? S.usage.recent : S.req.snapshot || S.usage.recent;
    const users = uniq(source.map((r) => r.user)).sort();
    const models = uniq(source.map((r) => r.model)).sort();
    const recs = source.filter((r) => (!S.req.user || r.user === S.req.user) && (!S.req.model || r.model === S.req.model) && (!S.req.errors || r.status >= 400 || r.error || r.fail === "partial"));
    const sel = (value, all, opts, on) => {
      const s = h("select", { class: "select inline" }, h("option", { value: "" }, all), ...opts.map((o) => h("option", { value: o }, o)));
      s.value = value;
      s.addEventListener("change", () => on(s.value));
      return s;
    };
    const liveBtn = h("button", { class: "btn", type: "button", onclick: () => {
      S.req.live = !S.req.live;
      S.req.snapshot = S.req.live ? null : S.usage.recent;
      rerender();
    } }, S.req.live ? [h("span", { class: "pulse" }), "Live"] : [icon("play"), "Resume"]);
    const out = h("div", { class: "page" }, pageHead("Requests", `The latest ${S.usage.recent.length} requests through the router. Click a row for details.`, modeSeg()));
    out.append(h("div", { class: "filters" },
      sel(S.req.user, "All users", users, (v) => { S.req.user = v; rerender(); }),
      sel(S.req.model, "All models", models, (v) => { S.req.model = v; rerender(); }),
      seg([{ v: false, label: "All" }, { v: true, label: "Errors only" }], S.req.errors, (v) => { S.req.errors = v; rerender(); }, "Status"),
      h("span", { class: "spacer" }),
      h("span", { class: "muted" }, `${Math.min(recs.length, S.req.limit)} of ${recs.length}`),
      liveBtn));
    out.append(h("section", { class: "card" }, requestTable(recs.slice(0, S.req.limit), true)));
    if (recs.length > S.req.limit) {
      out.append(h("div", { class: "row" }, h("span", { class: "grow" }),
        h("button", { class: "btn", type: "button", onclick: () => { S.req.limit += 50; rerender(); } }, `Show ${Math.min(50, recs.length - S.req.limit)} more`),
        h("span", { class: "grow" })));
    }
    return out;
  },
};


// ---- Experiments: a model's own requests next to its
// canary's and its shadow's, over the last 24 hours.
async function loadExperiments() {
  const E = S.exp;
  E.loading = true; E.error = "";
  rerender();
  try {
    E.list = (await api("GET", "/admin/experiments")).experiments || [];
    S.fb = await api("GET", "/admin/feedback?days=7");
  } catch (e) {
    E.error = e.message;
  }
  E.loading = false; E.ran = true;
  rerender();
}

PAGES.experiments = {
  title: "Experiments",
  sig: () => JSON.stringify([S.exp.list, S.exp.loading, S.exp.error, S.fb]),
  render() {
    const E = S.exp;
    if (!E.ran && !E.loading) setTimeout(loadExperiments, 0);
    const out = h("div", { class: "page" }, pageHead("Experiments", "A model's own requests next to its canary's and its shadow's, over the last 24 hours. Set a canary or shadow in a model's settings.",
      h("button", { class: "btn", type: "button", onclick: () => loadExperiments() }, icon("play"), "Refresh")));
    if (E.error) out.append(h("div", { class: "banner crit" }, icon("alertCircle"), h("div", {}, E.error)));
    if (E.ran && !E.list.length) {
      out.append(emptyState("zap", "No experiments", "Give a model a canary (a share of its requests served by another model) or a shadow (a copy sent to another model, answer discarded) in its settings, then compare them here."));
    }
    const pctTxt = (x) => (x * 100).toFixed(x > 0 && x < 0.01 ? 2 : 1) + "%";
    const ms = (x) => (x ? fmtMs(x) : "—");
    for (const e of E.list) {
      const sides = [["primary", e.model, null], ["canary", e.canary ? e.canary.model : "canary", e.canary], ["shadow", e.shadow ? e.shadow.model : "shadow", e.shadow]];
      const rows = sides.filter(([k, , cfg]) => cfg || (e.sides && e.sides[k])).map(([k, name, cfg]) => {
        const st = (e.sides && e.sides[k]) || { requests: 0 };
        return h("tr", {},
          h("td", {}, h("span", { class: "mono" }, name), " ", h("span", { class: "chip" }, k === "primary" ? "model" : k),
            cfg ? h("div", { class: "muted" }, `${cfg.percent}%${cfg.keys && cfg.keys.length ? " of " + cfg.keys.join(", ") : ""}`) : null),
          h("td", { class: "num" }, fmtInt(st.requests)),
          h("td", { class: "num" }, st.requests ? pctTxt(st.error_rate || 0) : "—"),
          h("td", { class: "num" }, ms(st.latency_p50_ms), h("span", { class: "muted" }, " / " + ms(st.latency_p95_ms))),
          h("td", { class: "num" }, ms(st.ttft_p50_ms), h("span", { class: "muted" }, " / " + ms(st.ttft_p95_ms))),
          h("td", { class: "num" }, st.requests ? (st.mean_completion_tokens || 0).toFixed(0) : "—"),
          h("td", { class: "num" }, st.requests ? pctTxt(st.finish_length_rate || 0) : "—"),
          h("td", { class: "num" }, st.requests ? pctTxt(st.no_content_rate || 0) : "—"),
          h("td", { class: "num" }, st.requests ? pctTxt(st.tool_text_rate || 0) : "—"),
          h("td", { class: "num", title: "Ratings of its answers in the last 7 days (POST /v1/feedback)" }, k === "shadow" ? "—" : feedbackText((e.feedback || {})[k])));
      });
      const served = Object.entries(e.canary_served_by || {});
      out.append(h("section", { class: "card" },
        h("div", { class: "card-head" }, h("div", {}, h("h2", {}, e.model),
          h("div", { class: "sub" }, served.length ? "Canary requests answered by " + served.map(([m, n]) => `${m}: ${fmtInt(n)}`).join(", ") + ". " : "", "Errors and output: failed requests are counted as errors, the rest as output."))),
        tableCard([h("th", {}, "Model"), h("th", { class: "num" }, "Requests"), h("th", { class: "num" }, "Errors"), h("th", { class: "num" }, "Latency p50 / p95"),
          h("th", { class: "num" }, "First token p50 / p95"), h("th", { class: "num" }, "Output tokens"), h("th", { class: "num" }, "Cut off"), h("th", { class: "num" }, "Empty"), h("th", { class: "num" }, "Tool markup in text"), h("th", { class: "num" }, "Feedback")], rows, "No requests yet")));
    }
    out.append(feedbackCard());
    return out;
  },
};

// feedbackText is a side's ratings: "👍 12 · 👎 3 (80%)".
function feedbackText(c) {
  if (!c || !(c.up + c.down)) return "—";
  return `👍 ${c.up} · 👎 ${c.down} (${Math.round((100 * c.up) / (c.up + c.down))}%)`;
}

// feedbackCard is the last 7 days of ratings (POST /v1/feedback): per model, and the latest with comments.
function feedbackCard() {
  const fb = S.fb;
  if (!fb) return h("div", {});
  const sums = (fb.summary || []).map((f) => h("tr", {},
    h("td", {}, h("span", { class: "mono" }, f.model), f.served_by ? h("span", { class: "muted" }, " → " + f.served_by) : null, f.variant ? [" ", h("span", { class: "chip" }, f.variant)] : null),
    h("td", { class: "num" }, feedbackText(f))));
  const recent = (fb.recent || []).filter((e) => e.comment).slice(0, 30).map((e) => h("tr", {},
    h("td", { class: "muted" }, ago(e.ts)), h("td", {}, e.rating > 0 ? "👍" : "👎"), h("td", {}, who("user", e.user)), h("td", { class: "mono" }, e.model),
    h("td", { class: "wrap" }, e.comment)));
  return h("section", { class: "card" },
    h("div", { class: "card-head" }, h("div", {}, h("h2", {}, "Feedback"), h("div", { class: "sub" }, "Ratings apps sent for answers in the last 7 days (POST /v1/feedback with the answer's X-Request-Id)."))),
    tableCard([h("th", {}, "Model"), h("th", { class: "num" }, "Ratings")], sums, "No ratings yet."),
    recent.length ? tableCard([h("th", {}, "When"), h("th", {}, ""), h("th", {}, "Key"), h("th", {}, "Model"), h("th", {}, "Comment")], recent, "") : null);
}

// ---- Replays: logged requests run again on another model,
// next to their original answers.

// wordDiff marks the words of a and b that the other lacks (longest common
// subsequence of words; plain text past 1500 words a side).
function wordDiff(a, b) {
  const wa = (a || "").split(/(\s+)/), wb = (b || "").split(/(\s+)/);
  if (wa.length > 3000 || wb.length > 3000) return [document.createTextNode(a || ""), document.createTextNode(b || "")];
  const n = wa.length, m = wb.length, L = Array.from({ length: n + 1 }, () => new Uint16Array(m + 1));
  for (let i = n - 1; i >= 0; i--) for (let j = m - 1; j >= 0; j--) L[i][j] = wa[i] === wb[j] ? L[i + 1][j + 1] + 1 : Math.max(L[i + 1][j], L[i][j + 1]);
  const outA = h("span", {}), outB = h("span", {});
  let i = 0, j = 0;
  while (i < n || j < m) {
    if (i < n && j < m && wa[i] === wb[j]) { outA.append(wa[i]); outB.append(wb[j]); i++; j++; }
    else if (j < m && (i >= n || L[i][j + 1] >= L[i + 1][j])) { outB.append(/^\s+$/.test(wb[j]) ? wb[j] : h("ins", {}, wb[j])); j++; }
    else { outA.append(/^\s+$/.test(wa[i]) ? wa[i] : h("del", {}, wa[i])); i++; }
  }
  return [outA, outB];
}

function sideFacts(sd) {
  const bits = [];
  if (sd.error) return h("div", { class: "pill crit" }, sd.error);
  if (sd.latency_ms) bits.push(fmtMs(sd.latency_ms));
  if (sd.completion_tokens) bits.push(`${fmtInt(sd.completion_tokens)} tokens out`);
  if (sd.finish) bits.push(sd.finish === "length" ? "cut off (length)" : sd.finish);
  if (sd.served_by) bits.push("served by " + sd.served_by);
  return h("div", { class: "muted" }, bits.join(" · ") || "—");
}

function replayPair(orig, rep) {
  const [da, db] = wordDiff(orig.text, rep.text);
  return h("div", { class: "replay-pair" },
    h("div", {}, h("div", { class: "replay-head" }, h("b", { class: "mono" }, orig.model), " · original"), sideFacts(orig), h("div", { class: "replay-text" }, da)),
    h("div", {}, h("div", { class: "replay-head" }, h("b", { class: "mono" }, rep.model), " · replay"), sideFacts(rep), h("div", { class: "replay-text" }, db)));
}

function openReplay(r) {
  const err = errorBanner();
  const models = S.config.models.filter((m) => !m.name.endsWith("*")).map((m) => m.name);
  const target = h("select", { class: "select" }, models.map((n) => h("option", { value: n }, n)));
  target.value = models.find((n) => n !== r.model) || models[0];
  const out = h("div", {});
  const go = h("button", { class: "btn primary", type: "button" }, icon("play"), "Replay");
  const m = openLayer("modal", {
    wide: true, title: "Replay a request", desc: `The logged ${r.model} request sent again to another model, not streamed, as “(replay)”. No key's quota is used.`,
    body: h("div", {}, err, field("Model", target, "Its own backends and parameters apply.", nextId("rt")), out),
    foot: [h("button", { class: "btn", type: "button", onclick: () => m.close() }, "Close"), go],
  });
  go.addEventListener("click", async () => {
    err.clear(); go.disabled = true;
    out.replaceChildren(h("p", { class: "muted" }, "Running…"));
    try {
      const res = await api("POST", "/admin/replay", { body_id: r.body_id, model: target.value });
      out.replaceChildren(
        h("div", { class: "section-title" }, "Prompt"), h("div", { class: "replay-text" }, res.prompt || "—"),
        h("div", { class: "section-title" }, `Answers · ${res.identical ? "identical" : Math.round(res.similarity * 100) + "% of words shared"}`),
        replayPair(res.original, res.replay));
    } catch (e) {
      out.replaceChildren();
      err.show(e.message);
    } finally { go.disabled = false; }
  });
}

async function loadReplays() {
  const R = S.rpl;
  R.loading = true; R.error = "";
  rerender();
  try { R.list = (await api("GET", "/admin/replays")).replays || []; } catch (e) { R.error = e.message; }
  R.loading = false; R.ran = true;
  rerender();
  if (R.list.some((j) => j.status === "running")) setTimeout(() => { if (pageName() === "replays") loadReplays(); }, 3000);
}

async function openReplayJob(id) {
  let j;
  try { j = await api("GET", "/admin/replays/" + encodeURIComponent(id)); } catch (e) { toast(e.message, "error"); return; }
  const st = (k) => (j.summary && j.summary[k]) || {};
  const pc = (x) => ((x || 0) * 100).toFixed(1) + "%";
  const row = (label, k) => h("tr", {}, h("td", {}, label), ...["requests", "errors"].map((f) => h("td", { class: "num" }, fmtInt(st(k)[f] || 0))),
    h("td", { class: "num" }, `${st(k).latency_p50_ms ? fmtMs(st(k).latency_p50_ms) : "—"} / ${st(k).latency_p95_ms ? fmtMs(st(k).latency_p95_ms) : "—"}`),
    h("td", { class: "num" }, (st(k).mean_completion_tokens || 0).toFixed(0)), h("td", { class: "num" }, pc(st(k).finish_length_rate)), h("td", { class: "num" }, pc(st(k).no_content_rate)));
  const items = h("div", {}, (j.items || []).filter((it) => it.done).map((it) => h("details", { class: "replay-item" },
    h("summary", {}, h("span", { class: "muted" }, new Date(it.ts).toLocaleString() + " · " + it.user + " · "), it.skipped ? "skipped (expired first)" : it.identical ? "identical" : Math.round(it.similarity * 100) + "% shared", " — ", h("span", { class: "truncate" }, it.prompt || "")),
    replayPair(it.original, it.replay))));
  const m = openLayer("modal", {
    wide: true, title: `${j.model} → ${j.target}`, desc: `${j.done - (j.skipped || 0)} of ${j.total} replayed${j.skipped ? ` · ${j.skipped} skipped (expired first)` : ""}${j.unreadable ? ` · ${j.unreadable} logged request(s) couldn't be read and were left out` : ""} · ${pc(j.identical_rate)} identical · ${pc(j.mean_similarity)} of words shared on average`,
    body: h("div", {}, tableCard([h("th", {}, ""), h("th", { class: "num" }, "Requests"), h("th", { class: "num" }, "Errors"), h("th", { class: "num" }, "Latency p50 / p95"), h("th", { class: "num" }, "Output tokens"), h("th", { class: "num" }, "Cut off"), h("th", { class: "num" }, "Empty")],
      [row("Original · " + j.model, "original"), row("Replay · " + j.target, "replay")], ""), h("div", { class: "section-title" }, "Requests"), items),
    foot: [h("button", { class: "btn primary", type: "button", onclick: () => m.close() }, "Done")],
  });
}

PAGES.replays = {
  title: "Replays",
  sig: () => JSON.stringify([S.rpl.list, S.rpl.loading, S.rpl.error, S.config.models.length]),
  render() {
    const R = S.rpl;
    if (!R.ran && !R.loading) setTimeout(loadReplays, 0);
    const models = S.config.models.filter((m) => !m.name.endsWith("*")).map((m) => m.name);
    const sel = (v, on) => { const s = h("select", { class: "select inline" }, models.map((n) => h("option", { value: n }, n))); s.value = v || models[0] || ""; s.addEventListener("change", () => on(s.value)); return s; };
    const src = sel(R.model, (v) => { R.model = v; }), dst = sel(R.target || models[1], (v) => { R.target = v; });
    const count = h("input", { class: "input narrow", type: "number", min: "1", max: "500", value: String(R.count) });
    const start = h("button", { class: "btn primary", type: "button" }, icon("play"), "Replay");
    start.addEventListener("click", async () => {
      start.disabled = true;
      try {
        const j = await api("POST", "/admin/replays", { model: src.value, target: dst.value, count: Math.max(1, parseInt(count.value, 10) || 100) });
        toast(`Replaying ${j.total} ${j.model} requests on ${j.target}`);
        loadReplays();
      } catch (e) { toast(e.message, "error"); } finally { start.disabled = false; }
    });
    const out = h("div", { class: "page" }, pageHead("Replays", "Run logged requests again on another model and compare the answers with the originals. Requests are logged for keys with request logging on, and replay results are deleted with them (request_log_days)."));
    out.append(h("section", { class: "card" }, h("div", { class: "card-body" }, h("div", { class: "filters" },
      h("span", {}, "The last"), count, h("span", {}, "logged requests of"), src, h("span", {}, "on"), dst, start))));
    if (R.error) out.append(h("div", { class: "banner crit" }, icon("alertCircle"), h("div", {}, R.error)));
    const pc = (x) => ((x || 0) * 100).toFixed(0) + "%";
    const rows = R.list.map((j) => h("tr", { class: "clickable", onclick: () => openReplayJob(j.id) },
      h("td", { class: "muted" }, new Date(j.created).toLocaleString()),
      h("td", {}, h("span", { class: "mono" }, j.model), " → ", h("span", { class: "mono" }, j.target)),
      h("td", {}, h("span", { class: "pill " + (j.status === "done" ? "good" : j.status === "running" ? "" : "warn") }, j.status)),
      h("td", {}, h("div", { class: "muted" }, `${j.done} of ${j.total}${j.skipped ? ` · ${j.skipped} skipped` : ""}${j.unreadable ? ` · ${j.unreadable} unreadable left out` : ""}`), meter(j.total ? j.done / j.total : 0, 2, 2)),
      h("td", { class: "num" }, pc(j.identical_rate)), h("td", { class: "num" }, pc(j.mean_similarity)),
      h("td", { class: "num" }, `${j.summary && j.summary.original && j.summary.original.latency_p50_ms ? fmtMs(j.summary.original.latency_p50_ms) : "—"} → ${j.summary && j.summary.replay && j.summary.replay.latency_p50_ms ? fmtMs(j.summary.replay.latency_p50_ms) : "—"}`),
      h("td", { class: "actions" }, j.status === "running"
        ? h("button", { class: "btn sm", type: "button", onclick: async (ev) => { ev.stopPropagation(); await api("POST", "/admin/replays/" + j.id + "/cancel", {}).catch((e) => toast(e.message, "error")); loadReplays(); } }, "Cancel")
        : confirmBtn("Delete", "Confirm delete", async () => { await api("DELETE", "/admin/replays/" + j.id).catch((e) => toast(e.message, "error")); loadReplays(); }, "btn sm danger"))));
    out.append(h("section", { class: "card" }, tableCard([h("th", {}, "Started"), h("th", {}, "Models"), h("th", {}, "Status"), h("th", {}, "Progress"),
      h("th", { class: "num" }, "Identical"), h("th", { class: "num" }, "Words shared"), h("th", { class: "num" }, "Latency p50"), h("th", {}, "")], rows, R.ran ? "No replays yet. Pick a model above, or replay one request from its details on the Requests page." : "Loading…")));
    return out;
  },
};

// ---- Advisor: the 24-hour advice, and the usage report over
// 1, 7 or 30 days (GET/POST /admin/reports/usage), built on demand.
const REPORT_CATS = {
  capacity: ["Slots full", "oc-capacity"], backend_down: ["Backend down", "oc-down"], cooling: ["Cooling down", "oc-down"],
  disabled: ["Model disabled", "oc-disabled"], client_gone: ["Client gave up", "oc-gone"], limits: ["Key limits", "oc-other"],
  prompt_limit: ["Prompt too long", "oc-other"], timeout: ["Timed out", "oc-other"], upstream: ["Backend error", "oc-other"],
  refused: ["Bad request", "oc-other"], other: ["Other", "oc-other"],
};
const catName = (c) => (REPORT_CATS[c] || [c])[0];

async function loadReport() {
  const R = S.rep;
  clearTimeout(R.poll);
  // Each load is numbered: an answer that comes after a newer load started
  // (another range picked, a new run, the next poll) is dropped, so the page
  // never shows one range's report under another's label.
  const seq = R.seq = (R.seq || 0) + 1, days = R.days;
  R.loading = true;
  let resp = null, error = "";
  try {
    resp = await api("GET", `/admin/reports/usage?days=${days}`);
    error = resp.error || "";
  } catch (e) { error = e.message; }
  if (seq !== R.seq || days !== R.days) return;
  if (resp) R.resp = resp;
  R.error = error;
  R.loading = false; R.ran = true;
  // While one is being built, check again every 2 s (on this page only).
  if (R.resp && R.resp.running) R.poll = setTimeout(() => { if (pageName() === "advisor") loadReport(); }, 2000);
  rerender(false);
}

async function runReport() {
  try {
    await api("POST", "/admin/reports/usage", { days: S.rep.days });
    toast(`Building the ${S.rep.days}-day report`);
  } catch (e) { toast(e.message, "error"); }
  loadReport();
}

function reportFindings(rep, snoozed) {
  const items = (rep.findings || []).map((f) => adviceItem(f, snoozed.has(f.id)));
  const open = items.filter((_, i) => !snoozed.has(rep.findings[i].id));
  const held = items.filter((_, i) => snoozed.has(rep.findings[i].id));
  return card("Findings", `What the last ${rep.days} day${rep.days === 1 ? "" : "s"} show, and what to change`,
    h("div", { class: "advice-list" }, open.length ? open : h("p", { class: "muted" }, "Nothing in this report needs attention."), held));
}

function reportSections(rep, snoozed) {
  const out = [];
  const s = rep.summary;
  const pc = (v) => (v == null ? "—" : (v >= 0.1 || v === 0 ? Math.round(v * 100) : (v * 100).toFixed(1)) + "%");
  const tile = (ic, label, value, sub) => h("div", { class: "card tile" }, h("div", { class: "tile-label" }, icon(ic), label), h("div", { class: "tile-value" }, value), h("div", { class: "tile-sub" }, sub));
  const failed = s.requests - s.ok;
  out.push(h("div", { class: "grid g-tiles" },
    tile("activity", "Requests", fmtShort(s.requests), `${fmtInt(Math.round(s.per_day))} a day · ${s.active_days} active day${s.active_days === 1 ? "" : "s"}`),
    tile("check", "Succeeded", pc(s.success_rate), failed ? `${fmtInt(failed)} failed` : "No failed requests"),
    tile("trend", "Busiest day", s.busiest_day ? fmtDay(s.busiest_day) : "—", s.busiest_day ? `${fmtInt(s.busiest_requests)} requests` : ""),
    tile("tokens", "Tokens", fmtShort(s.tokens), `${fmtShort(Math.round(s.tokens_per_day))} a day`),
    tile("keys", "Keys", String(s.keys), s.end_users ? `${s.end_users} end user${s.end_users === 1 ? "" : "s"}` : "no end users reported"),
    tile("gauge", "Peak in flight", String(rep.concurrency.peak), `p95 ${rep.concurrency.p95_busy} while busy · busy ${pc(rep.concurrency.busy_share)} of the time`)));
  out.push("advice"); // the 24-hour advice goes here, between the numbers and the findings
  out.push(reportFindings(rep, snoozed));

  // What's failing.
  const cats = rep.categories || [];
  const parts = [{ name: "Succeeded", value: s.ok, cls: "oc-ok" }, ...cats.map((c) => ({ name: catName(c.category), value: c.count, cls: (REPORT_CATS[c.category] || [, "oc-other"])[1] }))];
  const catRows = cats.map((c) => h("tr", {},
    h("td", {}, h("i", { class: "sw-inline " + (REPORT_CATS[c.category] || [, "oc-other"])[1] }), catName(c.category)),
    h("td", { class: "num" }, fmtInt(c.count)), h("td", { class: "num" }, pc(c.share)),
    h("td", {}, c.top_model ? h("span", { class: "mono" }, c.top_model) : "—"), h("td", {}, c.top_key || "—"),
    h("td", { class: "muted small" }, c.example || "")));
  out.push(card("What's failing", failed ? `${fmtInt(failed)} of ${fmtInt(s.requests)} requests didn't get a whole answer` : "Every request got its answer",
    h("div", {}, splitBar(parts), cats.length ? tableCard([h("th", {}, "Why"), h("th", { class: "num" }, "Requests"), h("th", { class: "num" }, "Share"), h("th", {}, "Most on model"), h("th", {}, "Most from key"), h("th", {}, "Message")], catRows, "") : null)));

  // Day by day.
  const daily = rep.daily || [];
  const f = (d, keys) => keys.reduce((a, k) => a + ((d.failed || {})[k] || 0), 0);
  const known = ["capacity", "backend_down", "cooling", "disabled", "client_gone"];
  out.push(card("Day by day", "Requests, by what happened to them", stackedBars({
    days: daily.map((d) => d.day), fmt: fmtShort, fmtFull: fmtInt, unit: "requests",
    series: [
      { name: "Succeeded", cls: "oc-ok", values: daily.map((d) => d.ok) },
      { name: "Slots full", cls: "oc-capacity", values: daily.map((d) => f(d, ["capacity"])) },
      { name: "Backend down", cls: "oc-down", values: daily.map((d) => f(d, ["backend_down", "cooling"])) },
      { name: "Model disabled", cls: "oc-disabled", values: daily.map((d) => f(d, ["disabled"])) },
      { name: "Client gave up", cls: "oc-gone", values: daily.map((d) => f(d, ["client_gone"])) },
      { name: "Other failures", cls: "oc-other", values: daily.map((d) => d.requests - d.ok - f(d, known)) },
    ],
  })));

  // Keys.
  const limits = (k) => {
    if (!k.live) return h("span", { class: "pill" }, "revoked");
    const l = k.limits || {};
    const chips = [l.max_concurrent ? `${l.max_concurrent} at a time` : null, l.daily_tokens ? `${fmtShort(l.daily_tokens)}/day` : null,
      l.monthly_tokens ? `${fmtShort(l.monthly_tokens)}/month` : null, l.rpm ? `${l.rpm} rpm` : null, l.priority === "batch" ? "batch" : null].filter(Boolean);
    return chips.length ? h("div", { class: "chips" }, chips.map((c) => h("span", { class: "chip" }, c))) : h("span", { class: "pill warn" }, "no limits");
  };
  const keyRows = (rep.keys || []).map((k) => h("tr", {},
    h("td", {}, who("user", k.name)), h("td", { class: "num" }, fmtInt(k.requests)), h("td", { class: "num" }, pc(k.share)),
    h("td", { class: "num" }, fmtShort(k.tokens)), h("td", { class: "num" }, pc(k.token_share)), h("td", { class: "num" }, pc(k.success_rate)),
    h("td", { class: "num" }, k.latency_p50_ms ? fmtMs(k.latency_p50_ms) : "—"), h("td", { class: "num" }, k.client_gone ? fmtInt(k.client_gone) : "—"),
    h("td", {}, limits(k)), h("td", { class: "muted small" }, (k.models || []).join(", "))));
  out.push(card("Keys", "Who sends the traffic, and the limits each key has now", tableCard([h("th", {}, "Key"), h("th", { class: "num" }, "Requests"), h("th", { class: "num" }, "Share"),
    h("th", { class: "num" }, "Tokens"), h("th", { class: "num" }, "Token share"), h("th", { class: "num" }, "Succeeded"), h("th", { class: "num" }, "Latency p50"),
    h("th", { class: "num" }, "Gave up"), h("th", {}, "Limits"), h("th", {}, "Models")], keyRows, "No requests")));
  if ((rep.end_users || []).length) {
    out.push(card("End users", "People behind shared keys (X-User or Open WebUI headers)", tableCard([h("th", {}, "Person"), h("th", {}, "Key"), h("th", { class: "num" }, "Requests"), h("th", { class: "num" }, "Tokens")],
      rep.end_users.slice(0, 50).map((u) => h("tr", {}, h("td", {}, u.name), h("td", {}, u.key), h("td", { class: "num" }, fmtInt(u.requests)), h("td", { class: "num" }, fmtShort(u.tokens)))), "")));
  }

  // Models.
  const ms = (v) => (v ? fmtMs(v) : "—");
  const modelRows = (rep.models || []).map((m) => h("tr", {},
    h("td", {}, h("span", { class: "mono" }, m.name), m.all_disabled ? h("span", { class: "pill" }, "disabled") : !m.configured ? h("span", { class: "pill warn" }, "not configured") : null),
    h("td", { class: "num" }, fmtInt(m.requests)), h("td", { class: "num" }, pc(m.success_rate)), h("td", { class: "num" }, m.slots || "—"),
    h("td", { class: "num" }, `${ms(m.latency_p50_ms)} / ${ms(m.latency_p95_ms)}`), h("td", { class: "num" }, `${ms(m.ttft_p50_ms)} / ${ms(m.ttft_p95_ms)}`),
    h("td", { class: "num" }, ms(m.engine_ttft_p95_ms)), h("td", { class: "num" }, ms(m.queue_p95_ms)), h("td", { class: "num" }, fmtShort(m.tokens))));
  out.push(card("Models", "Speed is of answers that succeeded; first token as the client saw it, and the engine's own", tableCard([h("th", {}, "Model"), h("th", { class: "num" }, "Requests"),
    h("th", { class: "num" }, "Succeeded"), h("th", { class: "num" }, "Slots"), h("th", { class: "num" }, "Latency p50 / p95"), h("th", { class: "num" }, "First token p50 / p95"),
    h("th", { class: "num" }, "Engine first token p95"), h("th", { class: "num" }, "Queue p95"), h("th", { class: "num" }, "Tokens")], modelRows, "No requests")));

  // Capacity.
  const stale = (b) => !b.disabled && b.configured && (!b.last_ok || Date.parse(rep.to) - Date.parse(b.last_ok) > 24 * 3600e3);
  const beRows = (rep.backends || []).map((b) => h("tr", {},
    h("td", {}, h("div", { class: "mono" }, hostOf(b.url)), h("div", { class: "muted small" }, (b.models || []).join(", "))),
    h("td", {}, b.disabled ? h("span", { class: "pill" }, "disabled") : stale(b) ? h("span", { class: "pill crit" }, icon("alertCircle"), "not answering") : h("span", { class: "pill good" }, "answering")),
    h("td", { class: "num" }, b.max_concurrent || "—"), h("td", { class: "num" }, fmtInt(b.requests)),
    // Past the report's 12 concurrency series: counts only.
    b.concurrency_unavailable ? h("td", { class: "num muted", title: "Not measured: the report keeps in-flight figures for 12 backends" }, "—") : h("td", { class: "num" }, `${b.concurrency.peak} / ${b.concurrency.p95_busy}`),
    b.concurrency_unavailable ? h("td", { class: "muted" }, "—") : h("td", {}, h("div", { class: "muted small" }, pc(b.concurrency.busy_share)), meter(b.concurrency.busy_share, 0.5, 0.8)),
    h("td", {}, b.max_concurrent && !b.concurrency_unavailable ? [h("div", { class: "muted small" }, `${pc(b.concurrency.at_limit)} · ${fmtDuration(b.concurrency.at_limit_min * 60)}`), meter(b.concurrency.at_limit, 0.1, 0.3)] : "—"),
    h("td", { class: "num" }, b.down_failures ? fmtInt(b.down_failures) : "—"),
    h("td", { class: stale(b) ? "crit-text" : "muted" }, b.last_ok ? ago(Date.parse(b.last_ok)) : "never")));
  out.push(card("Capacity", "How full each backend's slots were. In flight counts waiting requests too", tableCard([h("th", {}, "Backend"), h("th", {}, "State"), h("th", { class: "num" }, "Slots"),
    h("th", { class: "num" }, "Requests"), h("th", { class: "num" }, "Peak / p95 in flight"), h("th", {}, "Busy"), h("th", {}, "At the slot limit"), h("th", { class: "num" }, "Refused while down"),
    h("th", {}, "Last success")], beRows, "No backends")));

  out.push(h("ul", { class: "notes muted small" }, (rep.notes || []).map((n) => h("li", {}, n))));
  return out;
}

PAGES.advisor = {
  title: "Advisor",
  sig: () => JSON.stringify([S.rep.days, S.rep.resp, S.rep.error, S.insights, S.snoozed, S.showSnoozed, S.keys.map((k) => [k.id, k.max_concurrent, k.priority])]),
  render() {
    const R = S.rep;
    if (!R.ran && !R.loading) setTimeout(loadReport, 0);
    const resp = R.resp || {};
    const running = !!resp.running;
    const range = seg([{ v: 1, label: "1 day" }, { v: 7, label: "7 days" }, { v: 30, label: "30 days" }], R.days, (v) => { R.days = v; R.resp = null; loadReport(); }, "Report range");
    const run = h("button", { class: "btn primary admin-only", type: "button", disabled: running, onclick: runReport }, icon(running ? "clock" : "play"), running ? "Building…" : "Run report");
    const out = h("div", { class: "page" }, pageHead("Advisor", "What the router noticed and how to fix it: advice from the last 24 hours, and a usage report you run over 1, 7 or 30 days.", range, run));
    if (running) out.append(h("div", { class: "banner info" }, icon("clock"), h("div", {}, `Building the ${resp.running_days}-day report: ${fmtInt(resp.progress_rows || 0)} rows read in ${resp.running_seconds || 0}s…`)));
    if (R.error) out.append(h("div", { class: "banner crit" }, icon("alertCircle"), h("div", {}, `The last report failed: ${R.error}`)));
    if (resp.saved_error) out.append(h("div", { class: "banner crit" }, icon("alertCircle"), h("div", {}, resp.saved_error)));
    const rep = resp.report;
    if (!rep) {
      out.append(adviceCard());
      out.append(card("Usage report", `Last ${R.days} day${R.days === 1 ? "" : "s"}`, R.ran ? emptyState("bulb", "No report yet",
        "Run a report to see who uses the router, what fails and why, and how full each backend's slots were. It reads the usage files on disk and takes a few seconds.",
        S.role === "viewer" ? null : h("button", { class: "btn primary", type: "button", disabled: running, onclick: runReport }, icon("play"), "Run report")) : h("p", { class: "muted" }, "Loading…")));
      return out;
    }
    // The router checks a saved report before sending it; if
    // one still can't be drawn, say so and keep the advice and Run button.
    let parts;
    try {
      parts = [h("p", { class: "muted report-meta" }, `Report generated ${ago(Date.parse(rep.generated_at))} · ${new Date(rep.from).toLocaleString()} to ${new Date(rep.to).toLocaleString()} · ${fmtInt(rep.scan.rows)} rows read in ${rep.scan.seconds}s`),
        ...reportSections(rep, new Set(resp.snoozed || []))];
    } catch (e) {
      console.error("usage report:", e);
      out.append(h("div", { class: "banner crit" }, icon("alertCircle"), h("div", {}, "This saved report can't be shown. Run the report again to replace it.")));
      out.append(adviceCard());
      if (S.role !== "viewer") out.append(h("p", {}, h("button", { class: "btn primary", type: "button", disabled: running, onclick: runReport }, icon("play"), "Run report")));
      return out;
    }
    for (const sec of parts) out.append(sec === "advice" ? adviceCard() : sec);
    return out;
  },
};

// ---- Batches: every key's Batch API jobs.
async function loadBatches() {
  const B = S.bat;
  B.loading = true; B.error = "";
  rerender();
  try {
    B.list = (await api("GET", "/admin/batches")).batches || [];
  } catch (e) {
    B.error = e.message;
  }
  B.loading = false; B.ran = true;
  rerender();
}

const BATCH_STATES = {
  validating: ["", "Validating"], in_progress: ["", "Running"], finalizing: ["", "Finishing"], cancelling: ["warn", "Cancelling"],
  completed: ["good", "Completed"], failed: ["crit", "Failed"], expired: ["warn", "Expired"], cancelled: ["", "Cancelled"],
};

PAGES.batches = {
  title: "Batches",
  sig: () => JSON.stringify([S.bat.list, S.bat.loading, S.bat.error]),
  render() {
    const B = S.bat;
    if (!B.ran && !B.loading) setTimeout(loadBatches, 0);
    const out = h("div", { class: "page" }, pageHead("Batches", "Jobs keys submitted through the Batch API. Their requests run at batch priority, behind interactive work; results are kept for the retention period.",
      h("button", { class: "btn", type: "button", onclick: () => loadBatches() }, icon("play"), "Refresh")));
    if (B.error) out.append(h("div", { class: "banner crit" }, icon("alertCircle"), h("div", {}, B.error)));
    if (B.ran && !B.list.length) {
      out.append(emptyState("file", "No batches", "Turn on the Batch API for a key in its settings. Its clients can then upload a JSONL file of requests and create a batch with the OpenAI SDK (client.batches.create)."));
      return out;
    }
    const when = (t) => (t ? new Date(t * 1000).toLocaleString() : "—");
    const rows = B.list.map((b) => {
      const c = b.request_counts || { total: 0, completed: 0, failed: 0 };
      const [cls, label] = BATCH_STATES[b.status] || ["", b.status];
      const frac = c.total ? (c.completed + c.failed) / c.total : 0;
      const paused = b.paused_until && b.paused_until * 1000 > Date.now();
      const live = !["completed", "failed", "expired", "cancelled", "cancelling"].includes(b.status);
      return h("tr", {},
        h("td", {}, h("span", { class: "mono" }, b.id), b.metadata && Object.keys(b.metadata).length ? h("div", { class: "muted" }, Object.entries(b.metadata).map(([k, v]) => `${k}=${v}`).join(" ")) : null),
        h("td", {}, who("user", b.key_name || b.key_id)),
        h("td", { class: "muted" }, shortEndpoint((b.endpoint || "").replace(/^\/v1/, ""))),
        h("td", {}, h("span", { class: "pill " + cls }, label), paused ? h("div", { class: "muted", title: "Over the key's token quota" }, "paused until " + new Date(b.paused_until * 1000).toLocaleTimeString()) : null,
          b.errors && b.errors.data && b.errors.data.length ? h("div", { class: "muted", title: b.errors.data.map((e) => e.message).join("\n") }, b.errors.data[0].code) : null),
        h("td", {}, h("div", { class: "muted" }, `${fmtInt(c.completed)} done · ${fmtInt(c.failed)} failed · ${fmtInt(c.total)} total`), meter(frac, 2, 2)),
        h("td", { class: "muted" }, when(b.created_at)),
        h("td", { class: "muted" }, live ? when(b.expires_at) : when(b.completed_at || b.failed_at || b.expired_at || b.cancelled_at)),
        h("td", { class: "actions" }, live ? confirmBtn("Cancel", "Confirm cancel", async () => {
          try { await api("POST", "/admin/batches/" + encodeURIComponent(b.id) + "/cancel", {}); toast("Cancelling " + b.id); } catch (e) { toast(e.message, "error"); }
          loadBatches();
        }, "btn sm danger admin-only") : null));
    });
    out.append(h("section", { class: "card" }, tableCard([
      h("th", {}, "Batch"), h("th", {}, "Key"), h("th", {}, "Endpoint"), h("th", {}, "Status"), h("th", {}, "Progress"),
      h("th", {}, "Created"), h("th", {}, "Expires / ended"), h("th", {}, ""),
    ], rows, "Loading…")));
    return out;
  },
};

// ---- Activity: the admin action log, newest first.
async function loadActivity() {
  const A = S.act;
  const qs = new URLSearchParams({ limit: "300" });
  if (A.q) qs.set("q", A.q);
  if (A.action) qs.set("action", A.action);
  const seq = (A.seq = (A.seq || 0) + 1);
  A.loading = true; A.error = "";
  rerender();
  try {
    const r = await api("GET", "/admin/actions?" + qs.toString());
    if (seq !== A.seq) return;
    A.entries = r.actions || [];
  } catch (e) {
    if (seq !== A.seq) return;
    A.error = e.message;
  }
  A.loading = false; A.ran = true;
  rerender();
}

const ACTION_LABELS = {
  "key.create": "Key created", "key.update": "Key changed", "key.revoke": "Key revoked", "key.rotate": "Key rotated",
  "keys.file_changed": "keys.json changed", "config.save": "Config saved", "config.restore": "Config restored", "config.reload": "Config reloaded",
  "accounting.ack": "Accounting acknowledged", "sessions.revoke_all": "All sessions signed out", "insight.dismiss": "Advice dismissed",
  "alerts.test": "Alert test", "playground": "Playground request", "signin": "Signed in", "signin.failed": "Sign-in failed",
  "batch.cancel": "Batch cancelled", "file.delete": "File deleted",
  "replay": "Request replayed", "replay.job": "Replay started", "replay.cancel": "Replay cancelled", "replay.delete": "Replay deleted",
};

function actionDetail(d) {
  if (!d) return h("span", { class: "muted" }, "—");
  const parts = Object.entries(d).map(([k, v]) => {
    let text;
    if (v && typeof v === "object" && !Array.isArray(v) && "from" in v) text = `${JSON.stringify(v.from)} → ${JSON.stringify(v.to)}`;
    else text = Array.isArray(v) ? v.join(", ") : typeof v === "string" ? v : JSON.stringify(v);
    return h("div", {}, h("span", { class: "muted" }, k.replace(/_/g, " ") + ": "), h("span", { class: "mono" }, text));
  });
  return h("div", { class: "detail-list" }, parts);
}

PAGES.activity = {
  title: "Activity",
  sig: () => JSON.stringify([S.act.entries, S.act.loading, S.act.error]),
  render() {
    const A = S.act;
    if (!A.ran && !A.loading) setTimeout(loadActivity, 0);
    const q = h("input", { class: "input inline", type: "search", placeholder: "Search who, address, key, model…", value: A.q });
    q.addEventListener("change", () => { A.q = q.value.trim(); loadActivity(); });
    const kinds = [["", "All actions"], ["key", "Keys"], ["config", "Config"], ["signin", "Sign-ins"], ["accounting", "Accounting"], ["playground", "Playground"]];
    const kind = h("select", { class: "select inline" }, kinds.map(([v, l]) => h("option", { value: v }, l)));
    kind.value = A.action;
    kind.addEventListener("change", () => { A.action = kind.value; loadActivity(); });
    const out = h("div", { class: "page" }, pageHead("Activity", "Every change made through the dashboard, the admin API or the CLI, and sign-ins: who, from where, and what changed. Secrets are never recorded.",
      h("button", { class: "btn", type: "button", onclick: () => loadActivity() }, icon("play"), "Refresh")));
    out.append(h("div", { class: "filters" }, kind, q, h("span", { class: "spacer" }),
      h("span", { class: "muted" }, A.loading ? "Loading…" : `${A.entries.length} entries`)));
    if (A.error) out.append(h("div", { class: "banner crit" }, icon("alertCircle"), h("div", {}, A.error)));
    const rows = A.entries.map((e) => h("tr", { class: e.ok ? null : "row-err" },
      h("td", { class: "muted", title: new Date(e.time).toLocaleString() }, ago(e.time)),
      h("td", {}, e.actor, e.role === "viewer" ? h("span", { class: "chip" }, "viewer") : null),
      h("td", { class: "mono muted" }, e.ip || "—"),
      h("td", {}, ACTION_LABELS[e.action] || e.action, e.ok ? null : h("span", { class: "pill crit", title: e.error || "" }, `failed${e.status ? " " + e.status : ""}`)),
      h("td", { class: "mono" }, e.target || ""),
      h("td", {}, actionDetail(e.detail))));
    out.append(h("section", { class: "card" }, tableCard([
      h("th", {}, "When"), h("th", {}, "Who"), h("th", {}, "From"), h("th", {}, "Action"), h("th", {}, "Target"), h("th", {}, "Details"),
    ], rows, A.ran ? "Nothing recorded yet." : "Loading…")));
    return out;
  },
};

// ---- Playground
const PG = {
  messages: [], // {role, content, reasoning?, stats?, error?}
  model: "", system: "", temperature: "", maxTokens: "", stream: true,
  runAs: "admin", key: "", busy: false, controller: null, showSettings: true,
};

function playgroundModels() {
  const names = S.config.models.filter((m) => !m.name.endsWith("*")).map((m) => m.name);
  for (const [route, ids] of Object.entries(S.config.discovered || {})) {
    for (const id of ids) {
      const n = route.slice(0, -1) + id;
      if (!names.includes(n)) names.push(n);
    }
  }
  return names;
}

// renderText shows plain text, with ``` fenced blocks as code. Text only, never HTML.
function renderText(el, text) {
  el.replaceChildren();
  const parts = text.split("```");
  parts.forEach((part, i) => {
    if (i % 2 === 1) {
      const nl = part.indexOf("\n");
      const code = nl >= 0 && !/\s/.test(part.slice(0, nl).trim()) ? part.slice(nl + 1) : part;
      el.append(h("pre", { class: "msg-code" }, code.replace(/\n$/, "")));
    } else if (part) {
      el.append(h("span", {}, part));
    }
  });
}

function statsLine(st) {
  if (!st) return null;
  const bits = [];
  if (st.ttft != null) bits.push(`${fmtMs(st.ttft)} to first token`);
  if (st.tps != null) bits.push(`${n1(st.tps)} tok/s`);
  if (st.prompt != null) bits.push(`${fmtInt(st.prompt)} → ${fmtInt(st.completion)} tokens`);
  if (st.total != null) bits.push(`${fmtMs(st.total)} total`);
  if (st.finish && st.finish !== "stop") bits.push(`finish: ${st.finish}`);
  const route = st.route ? [h("span", { class: "chip" }, st.route + (st.upstream && st.upstream !== st.route ? " → " + st.upstream : "")), st.backend ? h("span", { class: "chip" }, hostOf(st.backend)) : null] : [];
  return h("div", { class: "msg-stats" }, bits.join(" · "), route, st.applied ? h("span", { class: "muted", title: "Model defaults/overrides applied by the router" }, " · " + st.applied) : null);
}

function messageEl(m) {
  if (m.role === "user") return h("div", { class: "msg user" }, h("div", { class: "msg-body" }, m.content));
  const think = h("details", { class: "think", hidden: !m.reasoning, open: m.content ? null : true }, h("summary", {}, icon("brain"), "Thinking"), h("div", { class: "think-body" }, m.reasoning || ""));
  const body = h("div", { class: "msg-body" });
  renderText(body, m.content || "");
  const el = h("div", { class: "msg assistant" + (m.error ? " error" : "") }, think, body,
    m.error ? h("div", { class: "msg-error" }, icon("alertCircle"), m.error) : null,
    statsLine(m.stats));
  if (!m.content && !m.reasoning && !m.error && PG.busy) body.append(h("span", { class: "typing" }, h("i"), h("i"), h("i")));
  el._think = think; el._body = body;
  return el;
}

PAGES.playground = {
  title: "Playground",
  sig: () => JSON.stringify([playgroundModels(), store.get("theme", "system")]),
  render() {
    const models = playgroundModels();
    if (!PG.model || !models.includes(PG.model)) PG.model = models[0] || "";
    const out = h("div", { class: "page" }, pageHead("Playground", "Chat with any model through the router — streaming, reasoning, timing and routing details."));
    if (!models.length) {
      out.append(emptyState("chat", "No models to try yet", "Add a model first, then come back to test it here.", h("a", { class: "btn primary", href: "#/models" }, icon("plus"), "Add a model")));
      return out;
    }

    const msgs = h("div", { class: "msgs", role: "log", "aria-live": "polite" });
    const paint = () => {
      msgs.replaceChildren(...PG.messages.map(messageEl));
      if (!PG.messages.length) {
        msgs.append(h("div", { class: "chat-empty" }, h("div", { class: "icon-wrap" }, icon("chat")), h("h3", {}, "Try " + PG.model),
          h("div", { class: "chips" }, ["Say hello in one sentence.", "Write a haiku about GPUs.", "Explain a KV cache in one paragraph.", "Write a Python function that reverses a string."].map((t) =>
            h("button", { class: "chip btn-chip", type: "button", onclick: () => { input.value = t; send(); } }, t)))));
      }
      msgs.scrollTop = msgs.scrollHeight;
    };

    const input = h("textarea", { class: "input composer-input", rows: "1", placeholder: `Message ${PG.model}…  (Enter to send, Shift+Enter for a new line)` });
    const grow = () => { input.style.height = "auto"; input.style.height = Math.min(200, input.scrollHeight) + "px"; };
    input.addEventListener("input", grow);
    input.addEventListener("keydown", (e) => { if (e.key === "Enter" && !e.shiftKey && !e.isComposing) { e.preventDefault(); send(); } });
    const sendBtn = h("button", { class: "btn primary icon-only composer-send", type: "button", "aria-label": "Send" }, icon("send"));
    const stopBtn = h("button", { class: "btn icon-only composer-send", type: "button", "aria-label": "Stop", hidden: true }, icon("stop"));
    sendBtn.addEventListener("click", () => send());
    stopBtn.addEventListener("click", () => PG.controller && PG.controller.abort());

    async function send() {
      const text = input.value.trim();
      if (!text || PG.busy) return;
      if (PG.runAs === "key" && !PG.key.trim()) { toast("Paste an API key, or run as admin", "error"); return; }
      input.value = ""; grow();
      PG.messages.push({ role: "user", content: text });
      const reply = { role: "assistant", content: "", reasoning: "", stats: null };
      PG.messages.push(reply);
      PG.busy = true; sendBtn.hidden = true; stopBtn.hidden = false;
      paint();
      const el = msgs.lastElementChild;
      const history = PG.messages.slice(0, -1).filter((m) => !m.error).map((m) => ({ role: m.role, content: m.content }));
      const body = { model: PG.model, messages: [...(PG.system.trim() ? [{ role: "system", content: PG.system.trim() }] : []), ...history], stream: PG.stream };
      if (PG.stream) body.stream_options = { include_usage: true };
      if (PG.temperature !== "") body.temperature = Number(PG.temperature);
      if (PG.maxTokens !== "") body.max_tokens = Number(PG.maxTokens);
      const url = PG.runAs === "admin" ? "/admin/v1/chat/completions" : "/v1/chat/completions";
      const token = PG.runAs === "admin" ? store.key : PG.key.trim();
      PG.controller = new AbortController();
      const t0 = performance.now();
      let tFirst = null, usage = null, finish = null;
      const update = () => {
        if (reply.reasoning) { el._think.hidden = false; el._think.querySelector(".think-body").textContent = reply.reasoning; }
        if (reply.content) { renderText(el._body, reply.content); if (el._think.open && reply.reasoning) el._think.open = false; }
        msgs.scrollTop = msgs.scrollHeight;
      };
      try {
        const res = await fetch(url, { method: "POST", headers: { Authorization: "Bearer " + token, "Content-Type": "application/json" }, body: JSON.stringify(body), signal: PG.controller.signal });
        const meta = { backend: res.headers.get("X-LLModelRouter-Backend"), upstream: res.headers.get("X-LLModelRouter-Upstream-Model"), route: res.headers.get("X-LLModelRouter-Route"), applied: res.headers.get("X-LLModelRouter-Applied") };
        if (!res.ok) {
          let msg = `HTTP ${res.status}`;
          try { msg = (await res.json()).error.message || msg; } catch {}
          throw new Error(msg);
        }
        if (PG.stream && (res.headers.get("Content-Type") || "").includes("text/event-stream")) {
          const reader = res.body.getReader();
          const dec = new TextDecoder();
          let buf = "", ended = false;
          const handle = (event) => {
            // SSE: data lines join with "\n"; ":" lines are comments.
            const data = event.split("\n").filter((l) => l.startsWith("data:")).map((l) => l.slice(l.startsWith("data: ") ? 6 : 5)).join("\n").trim();
            if (!data) return;
            if (data === "[DONE]") { ended = true; return; }
            let chunk; try { chunk = JSON.parse(data); } catch { return; }
            if (chunk.error) throw new Error((chunk.error && chunk.error.message) || String(chunk.error));
            if (chunk.usage) { usage = chunk.usage; ended = true; }
            const c = chunk.choices && chunk.choices[0];
            if (!c) return;
            const d = c.delta || {};
            const r = d.reasoning_content ?? d.reasoning ?? "";
            if ((d.content || r) && tFirst == null) tFirst = performance.now();
            if (r) reply.reasoning += r;
            if (d.content) reply.content += d.content;
            if (c.finish_reason) { finish = c.finish_reason; ended = true; }
            update();
          };
          for (;;) {
            const { value, done } = await reader.read();
            if (done) break;
            buf += dec.decode(value, { stream: true });
            // SSE lines may end in \n, \r\n or a lone \r: make them all \n
            // (a trailing \r waits for the next chunk, which may start with \n).
            const cr = buf.endsWith("\r");
            buf = (cr ? buf.slice(0, -1) : buf).replace(/\r\n?/g, "\n");
            let m;
            while ((m = /\n\n/.exec(buf))) {
              const event = buf.slice(0, m.index); buf = buf.slice(m.index + m[0].length);
              handle(event);
            }
            if (cr) buf += "\r";
          }
          if (buf.trim()) handle(buf);
          if (!ended) throw new Error("The stream ended before the answer finished (partial reply shown).");
        } else {
          const data = await res.json();
          tFirst = performance.now();
          const c = data.choices && data.choices[0];
          reply.content = (c && c.message && c.message.content) || "";
          reply.reasoning = (c && c.message && (c.message.reasoning_content || c.message.reasoning)) || "";
          finish = c && c.finish_reason; usage = data.usage;
          update();
        }
        const tEnd = performance.now();
        reply.stats = { ttft: tFirst == null ? null : tFirst - t0, total: tEnd - t0, finish, ...meta,
          prompt: usage ? usage.prompt_tokens : null, completion: usage ? usage.completion_tokens : null,
          tps: usage && usage.completion_tokens && tFirst != null && tEnd - tFirst > 50 ? usage.completion_tokens / ((tEnd - tFirst) / 1000) : null };
        if (!reply.content && !reply.reasoning) reply.error = "The model returned an empty reply.";
      } catch (e) {
        if (e.name === "AbortError") { reply.stats = { total: performance.now() - t0, finish: "stopped by you" }; if (!reply.content) reply.content = reply.content || ""; }
        else reply.error = e.message;
      } finally {
        PG.busy = false; PG.controller = null;
        sendBtn.hidden = false; stopBtn.hidden = true;
        paint();
        input.focus();
      }
    }

    // settings panel
    const modelSel = h("select", { class: "select" }, models.map((m) => h("option", { value: m }, m)));
    modelSel.value = PG.model;
    modelSel.addEventListener("change", () => { PG.model = modelSel.value; input.placeholder = `Message ${PG.model}…  (Enter to send, Shift+Enter for a new line)`; if (!PG.messages.length) paint(); });
    const runGroup = nextId("run");
    const runAdmin = h("input", { type: "radio", name: runGroup, checked: PG.runAs === "admin" });
    const runKey = h("input", { type: "radio", name: runGroup, checked: PG.runAs === "key" });
    const keyIn = h("input", { class: "input mono", type: "password", placeholder: "sk-mr-…", value: PG.key, hidden: PG.runAs !== "key", autocomplete: "off" });
    const syncRun = () => { PG.runAs = runKey.checked ? "key" : "admin"; keyIn.hidden = !runKey.checked; };
    runAdmin.addEventListener("change", syncRun); runKey.addEventListener("change", syncRun);
    keyIn.addEventListener("input", () => { PG.key = keyIn.value; });
    const sys = h("textarea", { class: "input code-area pg-system", rows: "3", placeholder: "Optional system prompt" });
    sys.value = PG.system;
    sys.addEventListener("input", () => { PG.system = sys.value; });
    const temp = h("input", { class: "input", type: "number", step: "0.1", min: "0", max: "2", placeholder: "model default", value: PG.temperature });
    temp.addEventListener("input", () => { PG.temperature = temp.value; });
    const maxT = h("input", { class: "input", type: "number", step: "1", min: "1", placeholder: "model default", value: PG.maxTokens });
    maxT.addEventListener("input", () => { PG.maxTokens = maxT.value; });
    const streamCb = h("input", { type: "checkbox", checked: PG.stream });
    streamCb.addEventListener("change", () => { PG.stream = streamCb.checked; });

    const settings = h("aside", { class: "card pg-settings" }, h("div", { class: "card-body" },
      h("div", { class: "field" }, h("label", {}, "Model"), modelSel),
      h("div", { class: "field" }, h("span", { class: "label" }, "Run as"),
        h("label", { class: "check" }, runAdmin, "Admin", h("span", { class: "muted" }, " — every model, no limits")),
        h("label", { class: "check" }, runKey, "An API key", h("span", { class: "muted" }, " — test its access and limits")),
        keyIn),
      h("div", { class: "field" }, h("label", {}, "System prompt"), sys),
      h("div", { class: "two-col" }, field("Temperature", temp, null, nextId("t")), field("Max tokens", maxT, null, nextId("mt"))),
      h("div", { class: "field" }, h("label", { class: "check" }, streamCb, "Stream the reply")),
      h("div", { class: "hint pg-note" }, "Admin runs are recorded as “admin · playground” in usage. The model's defaults and overrides still apply — the stats under each reply show which."),
      h("button", { class: "btn", type: "button", onclick: () => { if (PG.busy) return; PG.messages = []; paint(); } }, icon("trash"), "Clear chat")));

    const chat = h("section", { class: "card chat" }, msgs, h("div", { class: "composer" }, input, sendBtn, stopBtn));
    out.append(h("div", { class: "pg" }, chat, settings));
    paint();
    requestAnimationFrame(() => input.focus());
    return out;
  },
};

function modeSeg() {
  return seg([{ v: "live", label: "Live" }, { v: "history", label: "Search history" }], S.req.mode, (v) => { S.req.mode = v; S.req.open = null; if (v === "history" && !S.hist.ran) runSearch(false); rerender(); }, "Mode");
}

async function runSearch(append) {
  const H = S.hist;
  if (!H.from) { H.from = addDays(S.usage.today, -6); H.to = S.usage.today; }
  const qs = new URLSearchParams({ limit: "100" });
  for (const k of ["from", "to", "user", "model", "status", "q"]) if (H[k]) qs.set(k, H[k]);
  if (append && H.next) qs.set("before", H.next);
  const seq = (H.seq = (H.seq || 0) + 1); // only the newest search may write results
  H.loading = true; H.error = "";
  if (!append) H.partial = "";
  rerender();
  try {
    const r = await api("GET", "/admin/requests?" + qs.toString());
    if (seq !== H.seq) return;
    H.results = append ? [...H.results, ...r.records] : r.records;
    H.more = r.more; H.next = r.next_before || "";
    if (r.partial) H.partial = r.error || "some records could not be read";
  } catch (e) {
    if (seq !== H.seq) return;
    H.error = e.message;
  }
  H.loading = false; H.ran = true;
  rerender();
}

function exportRecords(recs) {
  const esc = csvCell;
  const cols = ["ts", "id", "user", "end_user", "model", "served_by", "endpoint", "status", "stream", "prompt_tokens", "completion_tokens", "total_tokens", "cost", "latency_ms", "ttft_ms", "queue_ms", "backend", "error"];
  const lines = [cols.join(",")].concat(recs.map((r) => cols.map((c) => esc(r[c] ?? "")).join(",")));
  const url = URL.createObjectURL(new Blob([lines.join("\n") + "\n"], { type: "text/csv" }));
  const a = h("a", { href: url, download: `llmodelrouter-requests-${S.hist.from}-to-${S.hist.to}.csv` });
  document.body.append(a); a.click(); a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

function renderHistory() {
  const H = S.hist;
  const out = h("div", { class: "page" }, pageHead("Requests", "Search every request on record — filters run against the full log on disk.", modeSeg()));
  const date = (k) => { const i = h("input", { class: "input date-in", type: "date", value: H[k] }); i.addEventListener("change", () => { H[k] = i.value; runSearch(false); }); return i; };
  const users = uniq([...S.keys.map((k) => k.name), ...S.usage.series.map((r) => r.user)]).sort();
  const models = uniq([...S.config.models.map((m) => m.name), ...S.usage.series.map((r) => r.model)]).sort();
  const sel = (k, all, opts) => { const s = h("select", { class: "select inline" }, h("option", { value: "" }, all), ...opts.map((o) => h("option", { value: o }, o))); s.value = H[k]; s.addEventListener("change", () => { H[k] = s.value; runSearch(false); }); return s; };
  const q = h("input", { class: "input search-in", type: "search", placeholder: "Search errors, backends, parameters…", value: H.q });
  q.addEventListener("keydown", (e) => { if (e.key === "Enter") { H.q = q.value.trim(); runSearch(false); } });
  q.addEventListener("search", () => { H.q = q.value.trim(); runSearch(false); });
  out.append(h("div", { class: "filters" },
    h("span", { class: "row" }, date("from"), h("span", { class: "muted" }, "to"), date("to")),
    sel("user", "All users", users), sel("model", "All models", models),
    seg([{ v: "", label: "All" }, { v: "ok", label: "Succeeded" }, { v: "errors", label: "Failed" }], H.status, (v) => { H.status = v; runSearch(false); }, "Status"),
    q,
    h("span", { class: "spacer" }),
    h("button", { class: "btn", type: "button", disabled: !H.results.length, onclick: () => exportRecords(H.results) }, icon("download"), "Export CSV")));
  if (H.error) out.append(h("div", { class: "banner crit" }, icon("alertCircle"), H.error));
  if (H.partial) out.append(h("div", { class: "banner warn" }, icon("alert"), h("div", {}, h("b", {}, "Results may be incomplete: "), H.partial)));
  const tableCardEl = h("section", { class: "card" + (H.loading ? " refreshing" : "") }, requestTable(H.results, true));
  out.append(tableCardEl);
  out.append(h("div", { class: "row" }, h("span", { class: "muted" }, H.ran ? `${H.results.length} request${H.results.length === 1 ? "" : "s"}${H.more ? " so far" : ""}` : "Searching…"), h("span", { class: "grow" }),
    H.more ? h("button", { class: "btn", type: "button", disabled: H.loading, onclick: () => runSearch(true) }, "Load older") : null));
  return out;
}

// ---- Settings
PAGES.settings = {
  title: "Settings",
  sig: () => JSON.stringify([S.config.request_log_days, S.config.cooldown_seconds, S.config.max_body_mb, S.config.stream_idle_seconds, S.config.response_header_seconds, S.config.queue_seconds, S.config.max_attempts, S.config.max_inflight, S.config.max_buffered_mb, S.config.max_queue_per_server, S.config.listen, S.status.version, store.get("theme", "system"), S.config.models.map((m) => m.name), S.history.map((v) => v.id), S.config.alerts, S.status.sessions]),
  render() {
    const c = S.config;
    const openedAt = S.configEtag; // saved against the config this form showed
    const out = h("div", { class: "page" }, pageHead("Settings", "Routing behaviour, client setup and server details.",
      h("button", { class: "btn", type: "button", onclick: () => signOut() }, icon("logout"), "Sign out")));

    const cooldown = h("input", { class: "input", type: "number", min: "1", max: "3600", value: String(c.cooldown_seconds) });
    const maxBody = h("input", { class: "input", type: "number", min: "1", max: "1024", value: String(c.max_body_mb) });
    const logDays = h("input", { class: "input", type: "number", min: "1", max: "90", value: String(c.request_log_days || 7) });
    const idle = h("input", { class: "input", type: "number", min: "1", max: "86400", value: String(c.stream_idle_seconds) });
    const headerWait = h("input", { class: "input", type: "number", min: "1", max: "86400", value: String(c.response_header_seconds) });
    const queue = h("input", { class: "input", type: "number", min: "1", max: "3600", value: String(c.queue_seconds) });
    const attempts = h("input", { class: "input", type: "number", min: "1", max: "20", value: String(c.max_attempts) });
    const inflight = h("input", { class: "input", type: "number", min: "1", max: "100000", value: String(c.max_inflight) });
    const buffered = h("input", { class: "input", type: "number", min: "1", max: "65536", value: String(c.max_buffered_mb) });
    const perServer = h("input", { class: "input", type: "number", min: "1", max: "100000", value: String(c.max_queue_per_server) });
    const err = errorBanner();
    const save = h("button", { class: "btn primary admin-only", type: "button", disabled: true }, "Save");
    const dirty = () => { save.disabled = Number(cooldown.value) === c.cooldown_seconds && Number(maxBody.value) === c.max_body_mb && Number(logDays.value) === (c.request_log_days || 7) &&
      Number(idle.value) === c.stream_idle_seconds && Number(headerWait.value) === c.response_header_seconds &&
      Number(queue.value) === c.queue_seconds && Number(attempts.value) === c.max_attempts &&
      Number(inflight.value) === c.max_inflight && Number(buffered.value) === c.max_buffered_mb && Number(perServer.value) === c.max_queue_per_server; };
    for (const el of [cooldown, maxBody, logDays, idle, headerWait, queue, attempts, inflight, buffered, perServer]) el.addEventListener("input", dirty);
    save.addEventListener("click", async () => {
      err.clear();
      save.disabled = true;
      try {
        S.config = await api("PUT", "/admin/config", { cooldown_seconds: Number(cooldown.value), max_body_mb: Number(maxBody.value), request_log_days: Number(logDays.value),
          stream_idle_seconds: Number(idle.value), response_header_seconds: Number(headerWait.value),
          queue_seconds: Number(queue.value), max_attempts: Number(attempts.value),
          max_inflight: Number(inflight.value), max_buffered_mb: Number(buffered.value), max_queue_per_server: Number(perServer.value) }, openedAt);
        toast("Settings saved");
        refresh(true);
      } catch (e) {
        err.show(e.message);
        save.disabled = false;
      }
    });

    const theme = store.get("theme", "system");
    out.append(h("div", { class: "grid g-2" },
      card("Routing", "Applies immediately", h("div", {}, err,
        field("Failover cooldown (seconds)", cooldown, "How long a backend that failed is skipped before it's tried again.", nextId("cd")),
        field("Max request size (MB)", maxBody, "Larger requests are rejected with 413. Raise it for big images or documents.", nextId("mb")),
        field("Request log retention (days)", logDays, "How long bodies are kept for keys with request logging on.", nextId("ld")),
        h("div", { class: "two-col" },
          field("Stream idle timeout (s)", idle, "A response that sends nothing for this long is ended with an error.", nextId("si")),
          field("Response timeout (s)", headerWait, "Give up when a backend hasn't started answering after this long.", nextId("rh"))),
        h("div", { class: "two-col" },
          field("Queue wait (s)", queue, "How long a request waits for a backend under its max concurrent limit before 503.", nextId("qs")),
          field("Max attempts", attempts, "Upstream tries per request, failover included.", nextId("ma"))),
        h("div", { class: "two-col" },
          field("Max requests in flight", inflight, "Router-wide. More get 503 router_overloaded at once.", nextId("mi")),
          field("Max buffered bodies (MB)", buffered, "Request bodies held in memory at once, router-wide.", nextId("mbb"))),
        field("Max queued per server", perServer, "Requests that may wait for one full server at once; more get 503 backends_busy.", nextId("mqs")),
        h("div", { class: "row", style: null }, h("span", { class: "grow" }), save))),
      card("Appearance", "Saved in this browser", h("div", {},
        h("div", { class: "field" }, h("span", { class: "label" }, "Theme"),
          seg([{ v: "system", label: "System" }, { v: "light", label: "Light" }, { v: "dark", label: "Dark" }], theme, (v) => { applyTheme(v); rerender(true); }, "Theme")),
        h("div", { class: "field" }, h("span", { class: "label" }, "Session"),
          h("div", { class: "hint" }, (store.get("key", "") ? "Remembered on this device" : "This browser tab only") +
            (store.get("exp", "") ? ` · expires ${new Date(store.get("exp", "")).toLocaleString()}` : "") +
            ` · ${S.status.sessions || 0} active session${S.status.sessions === 1 ? "" : "s"}`),
          h("div", { class: "admin-only" }, confirmBtn("Sign out everywhere", "Confirm — ends all sessions", async () => {
            // Only claimed once the server says so: a failed revocation
            // leaves every session (a stolen one too) working, so this one
            // stays signed in to retry.
            try { await api("DELETE", "/admin/sessions"); } catch (e) {
              if (e instanceof AuthError) return signOut(true);
              toast(`Sessions were NOT revoked: ${e.message} They still work; try again.`, "error");
              return;
            }
            signOut(true, "Every session was ended, this one included. Sign in again.");
          }, "btn sm", "logout")))))));

    out.append(alertsCard());

    const model = (c.models.find((m) => !m.name.endsWith("*")) || { name: "MODEL" }).name;
    out.append(card("Connect a client", "Works with any OpenAI-compatible SDK or app", h("div", {},
      h("div", { class: "field" }, h("span", { class: "label" }, "Base URL"), h("div", { class: "secret" }, h("code", {}, baseURL()), copyBtn(baseURL(), "Copy"))),
      h("div", { class: "section-title" }, "Examples"),
      h("p", { class: "hint" }, "Replace YOUR_KEY with a key from the Keys page."),
      codeTabs(snippets("YOUR_KEY", model)))));

    const hrows = S.history.map((v) => h("tr", {},
      h("td", {}, h("div", {}, v.time && new Date(v.time).getTime() > 86400000 ? new Date(v.time).toLocaleString() : v.id), h("div", { class: "muted" }, ago(v.time))),
      h("td", {}, v.valid ? `${v.models.length} model${v.models.length === 1 ? "" : "s"}` : h("span", { class: "muted" }, "unreadable")),
      h("td", {}, h("div", { class: "chips" },
        v.removed.map((n) => h("span", { class: "chip diff-add", title: "Restoring brings this model back" }, "+ " + n)),
        v.added.map((n) => h("span", { class: "chip diff-del", title: "Restoring removes this model" }, "− " + n)),
        !v.removed.length && !v.added.length ? h("span", { class: "muted" }, "same models, other settings") : null)),
      h("td", { class: "actions" },
        h("button", { class: "btn sm", type: "button", onclick: () => viewVersion(v) }, "View"),
        v.valid ? confirmBtn("Restore", "Confirm restore", () => restoreVersion(v), "btn sm admin-only", "clock") : null)));
    out.append(h("section", { class: "card" },
      h("div", { class: "card-head" }, h("div", {}, h("h2", {}, "Config history"), h("div", { class: "sub" }, "The last 20 versions, saved automatically before every change made here"))),
      h("div", { class: "card-body" }, tableCard([h("th", {}, "Saved"), h("th", {}, "Models"), h("th", {}, "Restoring would"), h("th", {}, "")], hrows,
        "No history yet — a copy is kept each time you save a change in this interface."))));

    const up = S.status ? fmtDuration((Date.now() - new Date(S.status.started).getTime()) / 1000) : "—";
    out.append(card("Server", null, h("dl", { class: "kv" },
      h("dt", {}, "Version"), h("dd", {}, "LLModelRouter " + S.status.version),
      h("dt", {}, "Copyright"), h("dd", {}, "© 2026 Indweller AI"),
      h("dt", {}, "License"), h("dd", {}, "AGPL-3.0-only · No warranty · See LICENSE and NOTICE"),
      h("dt", {}, "Uptime"), h("dd", {}, up),
      h("dt", {}, "Listening on"), h("dd", { class: "mono" }, c.listen),
      h("dt", {}, "Config file"), h("dd", { class: "mono" }, c.config_path),
      h("dt", {}, "Data directory"), h("dd", { class: "mono" }, c.data_dir),
      h("dt", {}, "Admin key from"), h("dd", {}, c.admin_key_source),
      h("dt", {}, "Server time zone"), h("dd", {}, S.status.server_tz),
      h("dt", {}, "Hot reload"), h("dd", {}, "config.json and keys.json edits are picked up within 2 seconds"))));
    if (S.role === "viewer") {
      // Read-only: the settings are shown, not editable (the server refuses
      // changes anyway). Theme and the client examples still work: they're buttons.
      for (const el of out.querySelectorAll("input, select, textarea")) el.disabled = true;
      out.querySelector(".page-head").after(h("div", { class: "banner info" }, icon("keys"), h("div", {}, "Read-only sign-in: you can see everything here, but changes need the admin key.")));
    }
    return out;
  },
};


const ALERT_FORMATS = [
  { v: "json", label: "Generic webhook (JSON)", url: "https://example.com/hooks/llmodelrouter", hint: "POSTs {event, title, message, time} as JSON." },
  { v: "ntfy", label: "ntfy", url: "https://ntfy.sh/your-topic", hint: "Push notifications to your phone via ntfy.sh or a self-hosted ntfy." },
  { v: "slack", label: "Slack", url: "https://hooks.slack.com/services/…", hint: "An incoming-webhook URL from a Slack app." },
  { v: "discord", label: "Discord", url: "https://discord.com/api/webhooks/…", hint: "Channel settings → Integrations → Webhooks." },
  { v: "telegram", label: "Telegram", url: "", hint: "Create a bot with @BotFather; the chat id is your user or group id." },
];
const ALERT_EVENTS = [["backend_down", "A backend goes down (after 15s)"], ["backend_up", "A backend recovers"], ["quota_reached", "A key hits its token quota (once a day)"], ["advice", "New advice worth fixing (runaway answers, cut-offs, …; once a day each)"], ["key_ip_refused", "A key is used from an address outside its allowed addresses (once an hour per key)"]];

function alertsCard() {
  const a = S.config.alerts || null;
  const err = errorBanner();
  const fmt = h("select", { class: "select" }, ALERT_FORMATS.map((f) => h("option", { value: f.v }, f.label)));
  fmt.value = (a && a.format) || "json";
  const url = h("input", { class: "input mono", autocomplete: "off", spellcheck: "false" });
  const token = h("input", { class: "input mono", type: "password", autocomplete: "new-password" });
  const chat = h("input", { class: "input mono", value: (a && a.telegram_chat) || "", placeholder: "123456789" });
  const savedURL = a && a.url === SAVED, savedTok = a && a.telegram_token === SAVED;
  const openedAt = S.configEtag; // saved against the config this form showed
  url.value = a && a.url && a.url !== SAVED ? a.url : "";
  token.value = a && a.telegram_token && a.telegram_token !== SAVED ? a.telegram_token : "";
  // "advice" is opt-in: an empty events list means every event except advice.
  const events = ALERT_EVENTS.map(([v]) => h("input", { type: "checkbox", value: v, checked: v === "advice" ? !!(a && a.events && a.events.includes(v)) : !a || !a.events || !a.events.length || a.events.includes(v) }));
  const hint = h("div", { class: "hint" });
  const urlField = field("Webhook URL", url, hint, nextId("au"));
  const tgFields = h("div", { class: "two-col" }, field("Bot token", token, savedTok ? "Saved — leave empty to keep." : "Or env:TELEGRAM_BOT_TOKEN", nextId("at")), field("Chat id", chat, null, nextId("ac")));
  const sync = () => {
    const f = ALERT_FORMATS.find((x) => x.v === fmt.value);
    const tg = fmt.value === "telegram";
    urlField.hidden = tg; tgFields.hidden = !tg;
    url.placeholder = savedURL ? "Saved — leave empty to keep" : f.url;
    hint.textContent = f.hint + (savedURL ? " A URL is saved; type a new one to replace it." : "");
  };
  fmt.addEventListener("change", sync);
  sync();
  const payload = () => ({
    format: fmt.value,
    ...(fmt.value !== "telegram" ? { url: url.value.trim() || (savedURL ? SAVED : "") } : {}),
    ...(fmt.value === "telegram" ? { telegram_token: token.value.trim() || (savedTok ? SAVED : ""), telegram_chat: chat.value.trim() } : {}),
    events: (() => {
      const on = events.filter((e) => e.checked).map((e) => e.value);
      const base = ALERT_EVENTS.map(([v]) => v).filter((v) => v !== "advice");
      return base.every((v) => on.includes(v)) && !on.includes("advice") ? [] : on;
    })(),
  });
  const save = h("button", { class: "btn primary admin-only", type: "button" }, "Save alerts");
  const test = h("button", { class: "btn admin-only", type: "button", disabled: !a }, icon("send"), "Send test alert");
  const remove = a ? confirmBtn("Turn off", "Confirm — remove alerts", async () => {
    try { S.config = await api("PUT", "/admin/config", { clear_alerts: true }, openedAt); toast("Alerts turned off"); } catch (e) { toast(e.message, "error"); }
    refresh(true);
  }, "btn sm danger admin-only") : null;
  save.addEventListener("click", async () => {
    err.clear();
    if (!events.some((e) => e.checked)) { err.show("Pick at least one event."); return; }
    save.disabled = true;
    try {
      S.config = await api("PUT", "/admin/config", { alerts: payload() }, openedAt);
      toast("Alerts saved — send a test to check the destination");
      refresh(true);
    } catch (e) { err.show(e.message); save.disabled = false; }
  });
  test.addEventListener("click", async () => {
    test.disabled = true;
    try {
      const r = await api("POST", "/admin/alerts/test");
      r.ok ? toast("Test alert sent") : toast("Test failed: " + r.error, "error");
    } catch (e) { toast(e.message, "error"); }
    test.disabled = false;
  });
  return card("Alerts", a ? `On · ${ALERT_FORMATS.find((f) => f.v === (a.format || "json")).label}` : "Off — get notified when something needs attention", h("div", {}, err,
    field("Send to", fmt, null, nextId("af")),
    urlField, tgFields,
    h("div", { class: "field" }, h("span", { class: "label" }, "Notify me when"), ...events.map((cb, i) => h("label", { class: "check" }, cb, ALERT_EVENTS[i][1]))),
    h("div", { class: "row alerts-actions" }, save, test, h("span", { class: "grow" }), remove)));
}

async function viewVersion(v) {
  try {
    const cfg = await api("GET", "/admin/config/history/" + encodeURIComponent(v.id));
    const text = JSON.stringify(cfg, null, 2);
    const m = openLayer("modal", { title: "Saved config", desc: `${v.id} · secrets are hidden`,
      body: h("div", { class: "code" }, h("pre", { class: "config-pre" }, text), copyBtn(text)),
      foot: [h("button", { class: "btn primary", type: "button", onclick: () => m.close() }, "Close")] });
  } catch (e) {
    toast(e.message, "error");
  }
}

async function restoreVersion(v) {
  try {
    S.config = await api("POST", "/admin/config/restore", { id: v.id });
    toast("Restored — the previous config was saved to history too");
  } catch (e) {
    toast(e.message, "error");
  }
  refresh(true);
}

function applyTheme(v) {
  store.set("theme", v);
  if (v === "light" || v === "dark") document.documentElement.setAttribute("data-theme", v);
  else document.documentElement.removeAttribute("data-theme");
  const tb = document.getElementById("theme-btn");
  if (tb) tb.replaceChildren(icon(isDark() ? "sun" : "moon"));
}
const isDark = () => {
  const t = document.documentElement.getAttribute("data-theme");
  return t ? t === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
};

// ------------------------------------------------------------ shell/router
const NAV = [
  ["overview", "Overview", "overview"],
  ["advisor", "Advisor", "bulb"],
  ["models", "Models", "models"],
  ["backends", "Backends", "server"],
  ["keys", "Keys", "keys"],
  ["usage", "Usage", "usage"],
  ["costs", "Costs", "dollar"],
  ["requests", "Requests", "requests"],
  ["experiments", "Experiments", "zap"],
  ["batches", "Batches", "file"],
  ["replays", "Replays", "play"],
  ["activity", "Activity", "clock"],
  ["playground", "Playground", "chat"],
  ["settings", "Settings", "settings"],
];
let main = null;
let cur = { name: null, sig: null };
let timer = null;

function renderShell() {
  const nav = h("nav", { class: "nav", "aria-label": "Main" },
    NAV.map(([id, label, ic]) => h("a", { href: "#/" + id, "data-page": id, class: id === "playground" || id === "replays" ? "admin-only" : null }, icon(ic), h("span", { class: "label" }, label), h("span", { class: "count", "data-count": id }))));
  const themeBtn = h("button", { id: "theme-btn", class: "btn ghost sm icon-only", type: "button", title: "Toggle theme", "aria-label": "Toggle theme",
    onclick: () => { applyTheme(isDark() ? "light" : "dark"); rerender(true); } }, icon(isDark() ? "sun" : "moon"));
  const side = h("aside", { class: "sidebar" },
    h("a", { class: "brand", href: "#/overview" }, brandMark(), h("div", { class: "brand-text" }, h("div", { class: "brand-name" }, "LLModelRouter"), h("div", { class: "brand-ver", id: "brand-ver" }, ""))),
    nav,
    h("div", { class: "side-foot" },
      h("div", { class: "live" }, h("span", { class: "pulse", id: "pulse" }), h("span", { id: "live-text" }, "Connected")),
      h("div", { class: "side-actions" }, themeBtn,
        h("button", { class: "btn ghost sm icon-only", type: "button", title: "Sign out", "aria-label": "Sign out", onclick: () => signOut() }, icon("logout")))));
  main = h("main", { class: "main", id: "main" });
  app.replaceChildren(h("div", { class: "shell" }, side, main));
}

function pageName() {
  const n = location.hash.replace(/^#\/?/, "").split("?")[0];
  return PAGES[n] && !((n === "playground" || n === "replays") && S.role === "viewer") ? n : "overview";
}

function rerender(force = true) { render(force); }

function render(force = false) {
  if (!S.status || !main) return;
  const name = pageName();
  const page = PAGES[name];
  const same = name === cur.name;
  const sig = page.sig();
  if (!force && same && sig === cur.sig) return;
  const ae = document.activeElement;
  if (!force && same && ae && main.contains(ae) && /^(INPUT|SELECT|TEXTAREA)$/.test(ae.tagName)) return;
  const y = window.scrollY;
  disposeCharts(); // the charts being replaced stop observing
  main.replaceChildren(page.render());
  cur = { name, sig };
  if (same) window.scrollTo(0, y);
  document.title = `${page.title} · LLModelRouter`;
  for (const a of document.querySelectorAll(".nav a")) a.toggleAttribute("aria-current", a.dataset.page === name) && a.setAttribute("aria-current", "page");
  const counts = { models: S.config.models.length, keys: S.keys.length, advisor: S.insights.length || "" };
  for (const el of document.querySelectorAll("[data-count]")) el.textContent = counts[el.dataset.count] ?? "";
  document.getElementById("brand-ver").textContent = "v" + S.status.version + (S.role === "viewer" ? " · read-only" : "");
}

function setOnline(ok) {
  S.online = ok;
  const p = document.getElementById("pulse"), t = document.getElementById("live-text");
  if (!p) return;
  p.classList.toggle("off", !ok);
  t.textContent = ok ? `Connected · up ${fmtDuration(S.status.uptime_s)}` : "Router unreachable — retrying";
}

let refreshing = 0; // refreshes running (polling waits for them)

async function refresh(force = false) {
  refreshing++;
  try {
    await loadAll();
    setOnline(true);
    render(force);
  } catch (e) {
    if (e instanceof AuthError) return signOut(true);
    setOnline(false);
    if (force) toast(e.message, "error");
  } finally {
    refreshing--;
  }
}

function startPolling() {
  clearInterval(timer);
  timer = setInterval(() => { if (!document.hidden && !refreshing) refresh(false); }, POLL_MS);
}

// signOut ends this browser's session. Unless it already ended (expired),
// the server is asked to revoke it first, and told about if that failed: the
// token is forgotten here either way, but a session the server couldn't
// revoke still works for whoever else holds it.
async function signOut(expired = false, message = "") {
  clearInterval(timer);
  // Forgotten here first, whatever the server does: signing out never waits
  // on the network (a stalled revocation used to leave the token in place).
  const token = store.key;
  store.clearKey();
  S.status = null;
  main = null;
  cur = { name: null, sig: null };
  renderLogin(message || (expired ? "Your session ended — the admin key may have changed. Sign in again." : ""));
  if (expired || !token) return;
  let warning = "";
  try {
    const res = await fetch("/admin/session", { method: "DELETE", headers: { Authorization: "Bearer " + token }, signal: AbortSignal.timeout(5000) });
    if (!res.ok && res.status !== 401) warning = `Signed out here, but the server couldn't revoke the session (HTTP ${res.status}): it may still work until it expires. Use "Sign out everywhere" once the server is healthy.`;
    if (res.ok) {
      const data = await res.json().catch(() => null);
      if (data && data.durable === false) warning = "Signed out. " + (data.warning || "The server couldn't sync its data directory yet: a power loss before it does could bring this session back.");
    }
  } catch {
    warning = "Signed out here, but the server didn't confirm revoking the session (unreachable, or no answer within 5 s): it may still work until it expires.";
  }
  if (warning && !store.key) renderLogin(warning); // still on the sign-in page
}

function renderLogin(message = "") {
  const err = errorBanner();
  const key = h("input", { class: "input mono", type: "password", id: "admin-key", placeholder: "admin or viewer key", autocomplete: "current-password", required: true });
  const remember = h("input", { type: "checkbox", checked: true });
  const btn = h("button", { class: "btn primary", type: "submit" }, "Sign in");
  const form = h("form", { class: "card login-card" },
    h("div", { class: "brand" }, brandMark(), h("div", { class: "brand-name" }, "LLModelRouter")),
    h("h1", {}, "Sign in"),
    h("p", {}, "Use the admin key from config.json, or the viewer key for read-only access"),
    err,
    field("Admin or viewer key", key, null, null),
    h("div", { class: "field" }, h("label", { class: "check" }, remember, "Remember on this device")),
    btn,
    h("div", { class: "login-foot" }, "Tip: ", h("code", {}, "llmodelrouter init"), " prints an admin key; it's the ", h("code", {}, "admin_key"), " field in config.json."),
    h("div", { class: "login-foot" }, "Have an API key? ", h("a", { href: "/ui/me.html" }, "See your own usage")));
  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    err.clear();
    const k = key.value.trim();
    if (!k) return;
    if (k.startsWith("sk-mr-")) {
      err.show(h("span", {}, "That's an API key, not the admin key. ", h("a", { href: "/ui/me.html" }, "See that key's usage"), "."));
      return;
    }
    btn.disabled = true;
    try {
      // Bounded, like other admin requests: a router (or its disk) that
      // never answers mustn't leave the form disabled.
      const res = await fetch("/admin/session", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ key: k, remember: remember.checked }), signal: AbortSignal.timeout(30000) });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) throw new (res.status === 401 ? AuthError : Error)((data.error && data.error.message) || `HTTP ${res.status}`);
      store.setKey(data.token, remember.checked);
      store.set("exp", data.expires);
      setRole(data.role);
      await loadAll();
      boot(true);
    } catch (ex) {
      store.clearKey();
      err.show(ex instanceof AuthError ? "That key isn't right." : ex.name === "TimeoutError" ? "The router didn't answer within 30 s. Try again." : ex.message);
      key.focus();
      key.select();
    } finally {
      btn.disabled = false;
    }
  });
  app.replaceChildren(h("div", { class: "login" }, form));
  if (message) err.show(message);
  key.focus();
}

async function boot(loaded = false) {
  if (!store.key) return renderLogin();
  if (!loaded) {
    try {
      await loadAll();
    } catch (e) {
      if (e instanceof AuthError) return signOut(true);
      renderLogin("Couldn't reach the router: " + e.message);
      return;
    }
  }
  renderShell();
  setOnline(true);
  render(true);
  startPolling();
}

window.addEventListener("hashchange", () => { render(true); window.scrollTo(0, 0); });
document.addEventListener("visibilitychange", () => { if (!document.hidden && S.status) refresh(false); });
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => { if (S.status) rerender(true); });
boot();
