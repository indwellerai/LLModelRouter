// The key holder's page (/ui/me.html): sign in with your own API key and see
// your limits, usage and recent requests, from GET /v1/me. It shares no code
// with the admin app (app.js), so the proxy can publish it without the
// dashboard. The key is kept in memory only: a reload asks for it again.
import { h, icon, brandMark, fmtInt, fmtShort, fmtUSD, fmtMs, addDays, dayRange, ago } from "./dom.js";
import { stackedBars, meter, disposeCharts } from "./charts.js";

const app = document.getElementById("app");
let key = "";
let timer = 0;

class AuthError extends Error {}

async function fetchMe() {
  const res = await fetch("/v1/me", { headers: { Authorization: "Bearer " + key }, signal: AbortSignal.timeout(20000) });
  const data = await res.json().catch(() => null);
  if (res.status === 401) throw new AuthError((data && data.error && data.error.message) || "Unauthorized");
  if (!res.ok) throw new Error((data && data.error && data.error.message) || `HTTP ${res.status}`);
  return data;
}

function banner(cls, ic, msg) {
  return h("div", { class: "banner " + cls, role: cls === "crit" ? "alert" : null }, icon(ic), h("div", {}, msg));
}

function renderLogin(message = "") {
  stop();
  key = "";
  const err = h("div", { hidden: true });
  const show = (m) => { err.replaceChildren(banner("crit", "alertCircle", m)); err.hidden = false; };
  const input = h("input", { class: "input mono", type: "password", id: "api-key", placeholder: "sk-mr-…", autocomplete: "off", required: true });
  const btn = h("button", { class: "btn primary", type: "submit" }, "Show my usage");
  const form = h("form", { class: "card login-card" },
    h("div", { class: "brand" }, brandMark(), h("div", { class: "brand-name" }, "LLModelRouter")),
    h("h1", {}, "Your usage"),
    h("p", {}, "Sign in with your API key to see your limits, usage and recent requests."),
    err,
    h("div", { class: "field" }, h("label", { for: "api-key" }, "API key"), input),
    btn,
    h("div", { class: "login-foot" }, "Your key is used only for this page, and isn't saved: reloading asks for it again. ",
      h("a", { href: "/ui/" }, "Admin sign-in")));
  form.addEventListener("submit", async (e) => {
    e.preventDefault();
    const k = input.value.trim();
    if (!k) return;
    if (k.startsWith("sk-admin-")) { show("That's an admin key: use the admin sign-in."); return; }
    btn.disabled = true;
    key = k;
    try {
      render(await fetchMe());
      start();
    } catch (ex) {
      key = "";
      show(ex instanceof AuthError ? "That key isn't valid, or it was revoked." : ex.name === "TimeoutError" ? "The router didn't answer within 20 s. Try again." : ex.message);
      input.focus();
      input.select();
    } finally {
      btn.disabled = false;
    }
  });
  app.replaceChildren(h("div", { class: "login" }, form));
  if (message) show(message);
  input.focus();
}

function start() {
  stop();
  timer = setInterval(async () => {
    if (document.hidden || !key) return;
    try {
      render(await fetchMe());
    } catch (ex) {
      if (ex instanceof AuthError) renderLogin("Your key was revoked or changed. Sign in again.");
    }
  }, 15000);
}

function stop() {
  if (timer) clearInterval(timer);
  timer = 0;
}

function quotaBar(used, limit, label, resets) {
  const frac = limit ? used / limit : 0;
  return h("div", { class: "quota", title: `${fmtInt(used)} of ${fmtInt(limit)} tokens ${label}` },
    h("div", { class: "quota-text" }, h("b", {}, fmtShort(used)), ` / ${fmtShort(limit)} ${label}`,
      frac >= 1 ? h("span", { class: "mstate crit" }, icon("alertCircle"), "Reached") : frac >= 0.9 ? h("span", { class: "mstate warn" }, icon("alert"), "Almost") : null),
    meter(frac, 0.9, 1),
    h("div", { class: "hint" }, `Resets ${until(resets)}`));
}

// until says how long until an ISO time, roughly: "in 3 h 20 min".
function until(iso) {
  const s = Math.max(0, (new Date(iso).getTime() - Date.now()) / 1000);
  const d = Math.floor(s / 86400), hr = Math.floor((s % 86400) / 3600), mi = Math.floor((s % 3600) / 60);
  if (d) return `in ${d} day${d === 1 ? "" : "s"}${hr ? ` ${hr} h` : ""}`;
  if (hr) return `in ${hr} h${mi ? ` ${mi} min` : ""}`;
  return `in ${Math.max(1, mi)} min`;
}

function card(title, sub, body) {
  return h("section", { class: "card" },
    h("div", { class: "card-head" }, h("div", {}, h("h2", {}, title), sub ? h("div", { class: "sub" }, sub) : null)),
    h("div", { class: "card-body" }, body));
}

function tile(ic, label, value, sub) {
  return h("div", { class: "card tile" },
    h("div", { class: "tile-label" }, icon(ic), label),
    h("div", { class: "tile-value" }, value),
    h("div", { class: "tile-sub" }, sub));
}

function copyButton(text) {
  const b = h("button", { class: "btn ghost sm", type: "button", title: "Copy" }, icon("copy"), "Copy");
  b.addEventListener("click", async () => {
    try { await navigator.clipboard.writeText(text); b.lastChild.textContent = "Copied"; } catch { b.lastChild.textContent = "Select and copy"; }
    setTimeout(() => { b.lastChild.textContent = "Copy"; }, 1500);
  });
  return b;
}

function statusPill(r) {
  const ok = r.status > 0 && r.status < 400;
  return h("span", { class: "pill " + (ok ? "good" : r.status === 429 ? "warn" : "crit") }, icon(ok ? "check" : "alertCircle"), String(r.status || "—"));
}

function render(me) {
  disposeCharts();
  const t = me.totals_30d || {};
  const lim = me.limits, now = me.now;
  // The router's own day (its timezone decides quota days): the day before
  // its next midnight.
  const today = addDays(me.now.daily_resets_at.slice(0, 10), -1);
  const days = dayRange(today, 30);
  const byDay = new Map((me.days || []).map((d) => [d.day, d]));
  const tokens = days.map((d) => (byDay.get(d) ? byDay.get(d).total_tokens : 0));

  const quotas = [];
  if (lim.daily_tokens) quotas.push(quotaBar(now.tokens_today, lim.daily_tokens, "today", now.daily_resets_at));
  if (lim.monthly_tokens) quotas.push(quotaBar(now.tokens_month, lim.monthly_tokens, "this month", now.monthly_resets_at));

  const limitRows = [
    ["Requests per minute", lim.rpm ? `${fmtInt(now.requests_last_minute)} of ${fmtInt(lim.rpm)} in the last minute` : `No limit (${fmtInt(now.requests_last_minute)} in the last minute)`],
    ["Requests at once", lim.max_concurrent ? `${fmtInt(now.in_flight)} of ${fmtInt(lim.max_concurrent)} running`
      : lim.effective_max_concurrent ? `${fmtInt(now.in_flight)} of ${fmtInt(lim.effective_max_concurrent)} running (the router's limit for a key without its own)`
      : `No limit (${fmtInt(now.in_flight)} running)`],
    ["Daily tokens", lim.daily_tokens ? fmtInt(lim.daily_tokens) : "No limit"],
    ["Monthly tokens", lim.monthly_tokens ? fmtInt(lim.monthly_tokens) : "No limit"],
    ["Priority", me.priority === "batch" ? "Batch: waits behind interactive work when a server is busy (always gets at least 1 slot in 5)" : "Interactive: served first when a server is busy"],
  ].flatMap(([k, v]) => [h("dt", {}, k), h("dd", {}, v)]);

  const base = location.origin + "/v1";
  const models = [...(me.models || []), ...(me.model_prefixes || [])];

  // What went wrong (or is worth knowing) goes under the model, so it shows
  // on a phone too, where a last column would be cut off.
  const note = (r) => r.error || (r.finish === "length" ? "Cut off at the token limit" : r.queue_ms >= 1000 ? `Waited ${fmtMs(r.queue_ms)} for a server` : "");
  const recentRows = (me.recent || []).flatMap((r) => [h("tr", { class: note(r) ? "has-note" : null },
    h("td", { class: "muted", title: new Date(r.ts).toLocaleString() }, ago(r.ts)),
    h("td", {}, h("span", { class: "mono" }, r.model)),
    h("td", {}, statusPill(r)),
    h("td", { class: "num" }, `${fmtShort(r.prompt_tokens)} / ${fmtShort(r.completion_tokens)}${r.estimated ? " ~" : ""}`),
    h("td", { class: "num" }, fmtMs(r.latency_ms))),
  ...(note(r) ? [h("tr", { class: "me-note-row" }, h("td", { colspan: 5, class: "me-note" + (r.error ? " crit" : "") }, note(r)))] : [])]);

  const anyCost = (t.cost || 0) > 0;
  const expMs = me.expires ? new Date(me.expires).getTime() - Date.now() : Infinity;
  const expiry = me.expired
    ? banner("crit", "clock", `This key expired on ${new Date(me.expires).toLocaleString()}. Requests with it are refused: ask the operator for a new one, or to extend it.`)
    : expMs < 14 * 86400000 ? banner("warn", "clock", `This key expires ${until(me.expires)} (${new Date(me.expires).toLocaleString()}). Ask the operator to extend it if you still need it.`) : null;
  app.replaceChildren(h("div", { class: "me-page" },
    h("header", { class: "me-top" },
      h("div", { class: "brand" }, brandMark(), h("div", { class: "brand-name" }, "LLModelRouter")),
      h("button", { class: "btn ghost sm", type: "button", onclick: () => renderLogin() }, icon("logout"), "Sign out")),
    h("div", { class: "page-head" }, h("div", {},
      h("h1", {}, me.name),
      h("p", {}, h("span", { class: "mono" }, me.prefix),
        me.expires ? ` · expires ${new Date(me.expires).toLocaleDateString(undefined, { year: "numeric", month: "short", day: "numeric" })}` : "", ` · created ${new Date(me.created).toLocaleDateString(undefined, { year: "numeric", month: "short", day: "numeric" })} · `, me.priority === "batch" ? "batch priority" : "interactive priority"))),
    expiry,
    quotas.length ? h("div", { class: "grid g-2" }, quotas.map((q) => h("div", { class: "card tile" }, q))) : null,
    h("div", { class: "grid g-tiles" },
      tile("activity", "Requests · 30 days", fmtShort(t.requests), `${fmtInt(t.errors || 0)} failed`),
      tile("tokens", "Tokens · 30 days", fmtShort(t.total_tokens), `${fmtShort(t.prompt_tokens)} in · ${fmtShort(t.completion_tokens)} out`),
      tile("gauge", "Today", fmtShort(now.tokens_today), `${fmtShort(now.tokens_month)} this month`),
      anyCost ? tile("dollar", "Cost · 30 days", fmtUSD(t.cost), "priced models only") : null),
    card("Tokens per day", "Last 30 days", stackedBars({
      days, series: [{ name: "Tokens", cls: "c1", values: tokens }], fmt: fmtShort, unit: "tokens", emptyText: "No requests in the last 30 days",
    })),
    h("div", { class: "grid g-2" },
      card("Limits", null, h("dl", { class: "kv" }, limitRows)),
      card("Models you can use", `Base URL ${base}`,
        h("div", {},
          h("div", { class: "me-base" }, h("code", {}, base), copyButton(base)),
          models.length ? h("ul", { class: "me-models" }, models.map((m) => h("li", {}, h("span", { class: "mono" }, m)))) : h("p", { class: "muted" }, "No models: ask the operator.")))),
    card("Recent requests", `Your last ${fmtInt((me.recent || []).length)} (kept since the router last started)`,
      h("div", { class: "table-wrap" }, h("table", { class: "table" },
        h("thead", {}, h("tr", {}, h("th", {}, "When"), h("th", {}, "Model"), h("th", {}, "Status"), h("th", { class: "num" }, "Tokens in / out"), h("th", { class: "num" }, "Time"))),
        h("tbody", {}, recentRows.length ? recentRows : h("tr", {}, h("td", { class: "muted", colspan: 5 }, "No requests yet"))))))));
}

renderLogin();
