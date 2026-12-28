# Web interface

Open `http://<host>:4000/`, which redirects to `/ui/`. The interface is built into the binary, loads nothing from the
internet, and works on an offline LAN, on phones, and in light or dark mode.

## Signing in

Sign in with the admin key (from `config.json`, or printed by `llmodelrouter init`), or with the `viewer_key` for
**read-only** access. A viewer sees every page except the Playground, and no buttons that change
anything: the sidebar reads "read-only", and Settings shows its values without letting them be edited. Logged
request bodies stay with the admin. Key holders without either key have [their own page](#your-usage-for-key-holders).

- The key is exchanged for a **session token**, valid for 12 hours, or 30 days with **Remember on this device**.
  Only the token is kept in the browser.
- Sessions survive router restarts, end automatically if the admin key changes, and can all be ended from Settings
  (**Sign out everywhere**). Signing out says so if the server couldn't revoke the session (it may still work
  until it expires), and **Sign out everywhere** keeps you signed in to retry when the revocation failed.
- Config edits are sent with the version they were made from: if another admin (or an edit to `config.json`)
  changed it meanwhile, nothing is saved and the dashboard reloads the config to apply the edit again.

The interface refreshes its data every 5 seconds and pauses while the tab is hidden. A green dot in the sidebar shows
the connection; it turns red and reads "Router unreachable — retrying" if the router stops answering.

## Overview

- **Range:** 7, 30 or 90 days, applying to the whole page.
- **Tiles:**
  - Requests (with a trend line and today's count).
  - Tokens (in and out).
  - Error rate.
  - **Generation** (live tok/s across all engines).
  - In flight now (plus requests queued on the engines, and backends healthy).
  - **Cost** (only when a model has pricing).
  - First token (median time to first token over recent streamed requests).
- **Advice:** problems the router spotted in the last 24 hours (see [advisor.md](advisor.md)). Each shows the
  severity, what's wrong, the evidence and the fix. Some have a one-click fix (confirm to apply; saved to config
  history). **Snooze 7 days** hides one; snoozed advice can be restored.
- **Tokens by user:** a daily stacked bar chart. Hover a day for the breakdown, or switch to the table view.
- **Top models:** token volume.
- **Backends:** health, host, KV cache use and in-flight requests.
- **Recent requests:** the last 8.

## Models

A card for each public model name showing:

- **Summary line:** the prefix-route badge, requests and tokens over 30 days, and chips for pricing, fallbacks,
  defaults, overrides and (for prefix routes) discovered models.
- **One row per backend:**
  - A state pill: Healthy, Checking, Cooling *n*s, Failing, Down, Key refused (the backend refused the router's
    `api_key`, on a request or a health check) or Disabled.
  - A live line: tok/s, queue, KV cache, priority tier, spill-over limit, or the health-check error.
  - The upstream model, requests in flight, and requests since the router started.
- **Disable / Enable** per backend drains it or puts it back. In-flight requests finish.
- **Edit / Delete.** Delete asks for a second click, and removes the model from other models' fallbacks.

**Add / edit model** (side panel):

| Section | What you set |
|---|---|
| Model name | The name clients send as `model`. End it with `/*` for a prefix route. |
| Backends | For each backend: URL, API key (hidden once saved; `env:NAME` works), upstream model, priority tier, spill-over limit, Disabled. |
| **Test & detect** | Calls the backend's `/v1/models` and shows the response time and available models. Click one to fill in the upstream model, or use **Import all N as models** to create a separate model for each name, each with this backend's settings (`max_concurrent`, priority, account scope, health checks…). |
| Fallbacks | Pick the models to try if every backend fails. Saving keeps the saved order (the order they're tried in); a newly picked one goes last. Settings the form doesn't show (`media_tokens`, `cap_field`, …) are kept as they were. |
| Prompt limit | `max_prompt_tokens`: the largest prompt allowed (estimated). Bigger requests get `context_length_exceeded`. Model cards show it as "Prompt limit". |
| Output ceiling | `max_output_tokens`: the longest answer allowed. It lowers bigger client caps and adds one when missing. Model cards show it as "Ceiling". |
| Request parameters | JSON **Defaults** and **Overrides**, with one-click presets (Thinking off, max_tokens 8192, temperature, top_p, Force thinking off, Cap max_tokens). Invalid JSON and reserved fields are rejected before saving. |
| Cost tracking | A model's prices, all in one place. **Price per 1M input and output tokens** is for cloud models; leave it empty for self-hosted ones. **Compare with a cloud price** is for self-hosted models. Choose a priced model, and its price is used as it stands (`reference_model`), with nothing copied. Or give a price of its own for a cloud model you don't route to (`reference_pricing`). Model cards show it as "Compared with". |

Saving writes `config.json` (after saving a copy to history) and applies immediately.

## Backends

A card for each **inference server**. Backends that point at the same server are merged, and the card lists which
models use it.

| What you see | Notes |
|---|---|
| Engine badge | vLLM, llama.cpp, "No engine metrics" or "Engine unknown" |
| Health pill and "checked … ago" | From the 5-second scrape |
| Generation / Prompt tok/s | With 1-hour sparklines |
| Requests | Running and waiting in the engine, and how many came through the router |
| KV cache | A meter that turns amber at 80% ("High") and red at 95% ("Nearly full"), with a sparkline |
| First token (vLLM) | p50 and p95 over the last 5 minutes |
| Decode speed (llama.cpp) | Average tok/s per request |
| Prefix cache | Hit rate on prompt tokens (vLLM, llama.cpp, and SGLang's radix cache) |
| Slots (llama.cpp) | Busy of total slots, with a meter |
| Between tokens (vLLM) | Inter-token latency p50 and queue wait p50 |
| How requests finished (vLLM) | Completed, hit token limit, repetition stop, error, aborted. A warning appears when 10% or more hit the token limit, which usually means a reasoning model ran out of `max_tokens`. |
| Footer | Metrics URL, tokens since the engine started, and the models the engine serves |

Servers without metrics show how they're being health-checked, and how to enable metrics (for example,
llama.cpp's `--metrics` flag).

## Keys

A table with:

- **Name**, with a **logging** badge if request logging is on.
- **Key prefix.**
- **Access**: all models, or chips for each allowed model.
- **Limits**: quota meters for today and this month, requests per minute, max concurrent, allowed addresses, and after
  a rotation until when the old token works and when it was last used.
- **In flight**, **tokens and cost over 30 days**, **last used** and **created**.
- **Rotate**: a new token for the key. Choose how long the current one keeps working (now, 1 hour,
  24 hours or 7 days), then copy the new one from the dialog.

**Create key / Edit** (side panel):

- Name.
- Model access: all models, or selected models.
- Limits: daily and monthly tokens, requests per minute, max concurrent, expiry, and allowed addresses (IPs or CIDRs).
- Debugging: log request and response bodies.

A new key is shown once, in a dialog with **Copy** and setup snippets for Python, curl, environment variables,
Open WebUI and OpenCode.

## Usage

- **Filters:** range (7, 30 or 90 days), group by key, **person** or model, and metric (Tokens, Requests or
  **Cost**, when pricing exists). **By person** appears once any request named the person behind its
  key (see [observability](observability.md#usage-records)); requests that named nobody are grouped as
  "*key* (no person sent)".
- **Stacked daily chart:** each user or model keeps the same color on every page. Hover for values, or switch to the
  table view.
- **Totals table:** requests, prompt, completion and total tokens, cost, errors (with rate), and share of the
  selected metric.
- **Keys × models:** a heat grid of the selected metric.
- **Export CSV:** daily rows per user and model, including `cost_usd`.

## Costs

What your machines cost per token, how busy they are, and what the same traffic would have cost on a
cloud API. It covers past usage too.

- **Tiles:** spent (machines plus paid APIs), the cloud equivalent of the compared models, what you saved (or how
  far over the cloud price you are), and the tokens of models with no cloud price.
- **Spending:** a daily chart per machine, plus paid APIs.
- **Machines:** rate, cost in the range, tokens, cost per 1M tokens, and **Busy**: the share of the machine's
  request slots in use. **Add machine** and **Edit** open an editor that lists your self-hosted backends' hosts to tick,
  and can work out the hourly cost from the purchase price, years of use, watts and the electricity price. This
  browser remembers the electricity price for the next machine.
- **Models:** tokens, spent, cloud equivalent and saved. **Set cloud price** opens the model's editor at **Cost
  tracking**, where all of a model's prices are set. Hover a cloud equivalent to see whose price it uses.
- **Unassigned servers:** a server that served traffic but isn't on a machine gets a banner with **Add machine**,
  pre-filled with its host.
- **Export CSV:** the models table, then the machines table.
- The Overview shows **Saved** (or **Over cloud price**) once a model has a cloud price.

## Requests

- **Live:**
  - The last 200 requests, with filters for user, model and errors only.
  - Pause and Resume.
  - 50 rows at a time.
- **Search history:**
  - Searches the full log on disk by date range, user, model, succeeded or failed, and free text (request or trace
    ID, errors, backends, parameters, status).
  - **Load older** for more pages, and **Export CSV**.
  - A warning above the results when the server couldn't read every record: what is shown may be
    incomplete.

Click a row for details:

- Time, key, endpoint, backend, and whether it streamed.
- **Fallback** (which model actually answered) and **Parameters** (defaults or overrides applied).
- Tokens, timing, cost, and any error.
- **Quota charge**: tokens counted against the key's quota for failed attempts that may have run at
  the backend (`uncounted_tokens`). The row's token column shows them as "+N quota"; they aren't in its tokens or
  cost.
- **Attempts:** every upstream call when it failed over (backend, outcome, HTTP status, time, error), and the
  **Trace ID**.
- **View request & response**, for keys with logging on.

Status pills:

| Pill | Meaning |
|---|---|
| Green | 2xx |
| Amber | 4xx or 429 |
| Red | 5xx |
| Neutral "Cancelled" | The client gave up before any response (499) |
| Amber "Client left" | The client disconnected mid-stream |
| Amber "Incomplete" | Some other interrupted response |
| Amber "Partial" | A 200 with fewer choices than `n` asked for |

## Experiments

For each model with a canary or shadow (set under **Canary and shadow** in the model editor), its own
requests next to its canary's and its shadow's over the last 24 hours: requests, errors, latency and first token
(p50 / p95), output tokens, and the rates of cut-off, empty and tool-markup answers. Request rows show a **canary** or
**shadow of …** chip. See [routing](routing.md#canary-and-shadow).

## Batches

Every key's Batch API jobs: id and metadata, key, endpoint, status (with paused until, when over the
key's token quota), progress (done, failed and total), created, and expiry or end. **Cancel** stops one. Turn the
Batch API on for a key in the key editor. Request rows of a batch show a **batch** chip. See [batches](batches.md).

## Replays

**Admins only.** Replay the last N logged requests of a model on another model, then open a job for the two
sides' figures (errors, latency, output tokens, cut-offs, empty answers), how many answers came back identical, and each
pair side by side with the words the other lacks marked. A single logged request can be replayed from its details on
the Requests page (**Replay against…**). The Experiments page also shows **Feedback**: apps' ratings per model and
canary, and the latest comments. See [replay and feedback](replay-and-feedback.md).

## Activity

The admin action log, newest first: when, who (the admin key, a session, a viewer, the CLI, or an edit
of `keys.json`), from which address, the action, its target and what changed. Failed changes are marked. Filter by
kind (keys, config, sign-ins, accounting, Playground) or search any text. See [security](security.md#admin-action-log).

## Your usage (for key holders)

`/ui/me.html` is a separate page for people who have an API key but not the admin key. They sign
in with their key and see their quotas (with reset times), limits, priority, allowed models and base URL, 30 days
of tokens, and their last 25 requests with errors. It refreshes every 15 seconds while visible and never stores
the key. It uses none of the dashboard's code, so the TLS proxy publishes it without the dashboard. See
[keys and limits](keys-and-limits.md#checking-your-own-usage).

## Playground

Chat with any model, including models discovered behind prefix routes.

- **Settings panel:** model, **run as** (Admin: every model, no limits, recorded as `admin · playground`; or paste
  an API key to test exactly what that key can do), system prompt, temperature, max tokens, streaming on or off,
  and **Clear chat**.
- **Chat:**
  - Replies stream in, with a **Stop** button.
  - Reasoning models show a collapsible **Thinking** panel.
  - Code blocks are shown in a monospace font.
  - Under each reply: time to first token, tok/s, prompt → completion tokens, total time, finish reason (if not
    `stop`), route → upstream model, backend host, and applied parameters.

## Settings

| Card | Contents |
|---|---|
| Routing | Failover cooldown, max request size, request-log retention. Applies immediately. |
| Appearance | Theme (System, Light or Dark); session expiry and active sessions; **Sign out everywhere** |
| Alerts | Destination (JSON webhook, ntfy, Slack, Discord or Telegram), events, **Save**, **Send test alert**, **Turn off** |
| Connect a client | The base URL with Copy, and snippets |
| Config history | The last 20 saved versions, with what restoring each would change. **View** hides secrets; **Restore** asks for a second click. |
| Server | Version, uptime, listen address, config and data paths, where the admin key comes from, timezone |
