# Security

For suspected vulnerabilities, follow the [private reporting instructions](../SECURITY.md).

LLModelRouter is designed for a trusted LAN and a small team. This page explains what it protects, how, and what's
left up to you.

## Threat model in one paragraph

Clients authenticate with per-person API keys, and admins with the admin key or a session derived from it. Secrets are
stored hashed where possible and never sent back to the browser. The router speaks plain HTTP unless `tls_cert` and
`tls_key` are set, in which case it serves HTTPS itself. On an untrusted network, use either one, a TLS-terminating
reverse proxy (Caddy, nginx, Traefik), or a VPN such as Tailscale or WireGuard; plain HTTP is only for a network you
trust end to end (keys and prompts cross it in the clear). Anyone who can read the data directory or `config.json` can read admin and backend secrets, so protect the
host.

## API keys

- They're generated from `crypto/rand`: `sk-mr-` plus 24 random bytes in hex.
- Only the **SHA-256 hash** is stored (`data/keys.json`, mode 0600), and the plaintext is shown once.
- Lookups hash the presented token and look it up in a map, so there's no plaintext comparison.
- Revoking a key takes effect immediately, and the CLI and web interface share the same file.
- **Rotation**: `POST /admin/keys/{id}/rotate`, `llmodelrouter key rotate NAME -grace 24h`, or Rotate on
  the Keys page gives the key a new token. Its limits, access and usage stay. The old token keeps working for the
  grace period you choose (0 to 7 days, default 24h), so its clients can be switched without an outage. Each use of the
  old token is marked in the request log (`prev_token`), and the Keys page shows when it was last used. Rotate with
  no grace when a token has leaked.
- **Allowed addresses**: `allowed_ips` limits a key to client addresses or CIDRs. A request from
  elsewhere gets **403** `ip_not_allowed`, and a `key_ip_refused` alert fires, at most hourly per key (a leaked key,
  or a client that moved).
  - The address is the connection's peer, or, behind a proxy in `trusted_proxies`, the right-most forwarded address
    that isn't a trusted proxy.
  - A request that came through a proxy that isn't trusted gets **403** `ip_unverifiable`: every client would look
    like the proxy.
  - Behind Caddy, `trusted_proxies` must list 127.0.0.1 (`gw proxy --apply-config` sets it).
  - A refusal isn't counted as a failed guess, since the key is valid.

## Admin authentication

- The **admin key** is compared in constant time. It can live in the environment (`"admin_key": "env:NAME"`) instead
  of the file.
- **Sessions:** `POST /admin/session` trades the admin key for a `mrs-` token (12 hours, or 30 days with "remember").
  Sign-ins come before any authentication, so they are bounded on their own: with no `admin_key` the body isn't read
  (**403**), a body is at most 8 KB (**413**), and at most 16 are read at once (more get **429** `too_many_logins`).
  - Only the token's hash is stored (`data/sessions.json`, 0600).
  - Each session is tagged with a hash of the admin key it was issued under, so **changing the admin key ends every
    session**.
  - **Sign out everywhere** revokes all sessions. Session changes are saved before they take effect, one at a time:
    a change whose save fails changes nothing, and can't bring back a session another change removed.
- The web interface stores only the session token (in sessionStorage, or localStorage with "remember"). The raw admin
  key still works in `Authorization: Bearer` for scripts and the CLI.
- 401 responses don't send `WWW-Authenticate`, so browsers never show a native login pop-up and cache basic-auth
  credentials.
- A session token doesn't work on `/v1`, and an API key doesn't work on `/admin`.
- The optional **viewer key** (`viewer_key`) signs in read-only, directly or through a session, which
  is tagged as a viewer's and with a hash of the viewer key (changing it ends every viewer session; a viewer session
  never passes as the admin's). A viewer may only `GET`, and not the logged bodies (`/admin/bodies`: people's
  prompts) or the Playground (`/admin/v1/…`: inference outside every key's limits). Anything else gets **403**
  `read_only`. It is compared in constant time and throttled like the admin key. Every admin answer carries
  `X-LLModelRouter-Role: admin|viewer`, which the dashboard uses to hide what a viewer can't do.
- The optional **metrics key** (`metrics_key`) opens `GET /metrics` only, so a Prometheus server never holds the admin
  key. It's compared in constant time, isn't checked from a throttled address, and its variable can't be reused as a
  backend key through the admin API. A credential on `/metrics` that is neither the metrics key, the admin key nor a
  session is one failed attempt for its address (also when no `admin_key` is set).

## Throttling

For failed admin or API key attempts from one IP address: after **5 failures within 10 minutes**, each further
failure blocks that IP for **2 seconds**. While it's blocked:

- **API keys and admin sessions still work.** Both are random tokens the router generated (192 bits), so they can't
  be guessed, and checking them first means one misbehaving client can't lock everyone behind the same IP (a proxy,
  NAT) out. A wrong one gets **429** `too_many_failed_attempts` with `Retry-After`.
- **The raw admin key isn't even checked**: a person may have chosen it, so a guess made during the block can't
  succeed or learn anything. Guessing slows to about one attempt every 2 seconds per IP. (The web interface signs in
  once and then uses a session.)

Nothing waits or queues: blocked requests are answered at once, so a flood of bad keys can't tie up connections or
memory. The router tracks at most 10,000 IPs, with a fixed-size counter each.

Signing out with an unknown session token costs nothing (no file write).

The IP is the TCP peer address. Behind a reverse proxy, list it in `trusted_proxies`: when the peer is a trusted proxy,
the client is the right-most `X-Forwarded-For` address that isn't itself trusted (addresses further left are
supplied by the client and could be forged). A malformed header falls back to the peer.

## Request bodies

Every request body is read under a rolling 30-second deadline from the moment the request arrives. A request
answered before its body is read (a wrong key, a throttled address, an overloaded router) also closes the
connection rather than waiting for the rest of the body, so a client that declares a body and stops sending can't
hold a connection or a goroutine.

## Transport

The router serves plain HTTP unless `tls_cert` and `tls_key` are set; then it serves HTTPS. On plain HTTP, keys,
session tokens, prompts and answers cross the network readable by anyone on it: use TLS (or a TLS-terminating proxy
listed in `trusted_proxies`) anywhere the network isn't trusted. `llmodelrouter healthcheck` talks to the local router
over loopback and doesn't verify its certificate, which names the public host.

## Backend and alert secrets

- **Where they live:** backend `api_key`s, the alert `url` (Slack and Discord webhook URLs are secret) and
  `telegram_token` live in `config.json`, or in the environment through `env:NAME`.
- **Hidden from the browser:** the admin API returns backend keys as `"__saved__:<fingerprint>"` and alert secrets as
  `"__saved__"`; saving sends the value back to keep the stored secret. A fingerprint restores exactly the key it
  stands for, so two backends at one URL with different keys (two tenants) can never swap keys on a save. They
  never reach the browser after saving.
- **Masked in history:** the config history view masks them (admin key, backend keys, alert URL and Telegram token).
- **Kept out of logs and errors:** network errors quote URLs, so alert errors and logged upstream errors have
  credentials, query strings, Telegram bot tokens and Slack/Discord webhook paths removed. A backend's error body is
  reduced to its error message (at most 200 characters) before it's stored in usage records, since raw error
  bodies can echo prompts: long quoted passages, credential-shaped strings and personal-data shapes (e-mail
  addresses, SSNs, card and phone numbers) are removed. Names or other free text a provider quotes unquoted can't
  be recognised, so with `error_detail: "class"` only the kind of error is stored, never the backend's text. The full
  body is only kept in the opt-in request log. The process log is covered for lines the router didn't
  write too: Go's HTTP client logs bytes a backend sends after a complete answer ("Unsolicited response received on
  idle HTTP channel starting with …"), which can echo the key it was sent or the prompt; that line keeps its first
  words only, and every log line has the backend keys masked. Those are the current config's, always, and the
  1,024 most recently replaced ones beyond them. When older ones are forgotten the log says so. A line is scanned once for all of them (each written
  form indexed by its first bytes), so masking costs about the same with one key or a thousand.
- **Request fingerprints:** each usage record keeps a fingerprint of its prompt (`req_hash`) to spot retries. It is keyed with a secret in the data directory and scoped to the API key, so someone reading usage
  metadata or an export can't test guessed prompts against it or match one prompt across keys.
- **Never shown to clients:** a backend's key is masked in what is relayed (error bodies, each stream event and the
  few response headers passed on), however the backend escapes it in JSON. A success from a JSON endpoint that isn't
  JSON (an HTML page, plain text) is never passed on. Text answers from other endpoints (a plain-text or SRT
  transcription) are masked as they stream, even when the key is split across reads; media (audio, images,
  `application/octet-stream`) are passed on byte for byte, since replacing bytes would corrupt the file. A key split across stream deltas is caught too. Each generated
  stream is followed on its own (per choice: content, reasoning, each tool call's arguments, legacy function calls,
  audio transcripts; per Responses item and content part). For a backend with a key, **every** event
  of a streamed answer waits until one key length of text (the key's length less one byte) has followed it, the
  stream ends, or more would have to be held than may be (256 events, 64 KB, counted in `max_buffered_mb`; the
  oldest goes first); it then goes out exactly as the backend wrote it. If the key completes meanwhile, the
  completing event and every event still held are dropped (the record gets `masked`), so none of the key reaches
  the client. Nothing else is ever cut. What is held, and when it goes, depends only on lengths and counts, never
  on whether the text looks like the key. If untrusted callers used an experimental build that truncated streamed output on partial credential matches, **rotate the affected backend keys**. The cost of the fix is latency: a keyed backend's streamed text arrives one key length (about 12 tokens
  for a 50-character key, about 40 for a 164-character OpenAI key) behind the backend; a backend without a key
  isn't held at all. `withheld_text` still loads but has no effect, and `withheld_chars` stays 0. A whole key in
  tool-call arguments, or anywhere masking would break JSON the client parses (the key inside tool arguments or
  JSON-mode content, buffered or streamed, a short local key can be JSON syntax, like `true`), ends
  the answer instead (`upstream_credential_in_output`), as does a split key whose dropped events held tool-call
  pieces, since arguments with a piece missing would be broken JSON. The request log keeps only what the client
  was sent.
- **Fields that decide trust are read exactly**: stored-state references (`id`, `type`,
  `conversation`), hosted-tool types (replay safety), response-format types (capability routing, JSON mode) and the
  text the split-key guard follows are read by their exact key, escapes decoded, the last one if repeated: what
  the backend and the client read. A Go struct decode matches keys case-insensitively, so `{"id":"x","ID":""}`
  used to read as no id while the backend still got `x`. A tool or item whose type can't be read counts as the
  unsafe kind. The same holds for what backends send: model lists are read by their exact `data`
  and `id`, `stream_options.include_usage` by its exact key, and a stream event or buffered answer with a case
  variant of a field the router reads (`"Type"` beside `"type"`) is refused as invalid
  (`upstream_invalid_event`, **502** `upstream_invalid_response`), never reinterpreted. Requests
  are held to the same rule: a top-level field whose name differs from another only in case (`"N"` beside or
  instead of `n`) is refused (**400** `invalid_field_name`), since a backend decoding with Go's `encoding/json`
  would read it as the field the router counted or removed; and media links are checked under any such spelling
  of their key (`"Image_URL"`). The same reaches inside requests where it decides trust. A
  Responses request whose `conversation` object or input item has a case variant of `id` or `type`
  (`{"conversation": {"ID": …}}`) is refused (**400** `invalid_field_name`). The ownership check reads those
  exactly, and such a backend read the variant as another key's conversation. Hosted-resource names (`file_id`,
  `vector_store_ids`, `container`, an audio or prompt `id`, …) count under any such spelling (`"File_ID"`), and
  so do defaults and overrides: a config naming a field in another case (`"N"`, `"Background"`) doesn't load.
  A key's start reaches the client only if more had to be held than may be, or the stream ended first; never the
  whole key. A stream with more than 4096 text streams (every stream counts, whatever its text;
  before, 256 streams ending like the key's start, which said something about the key) is ended
  (`upstream_credential_in_output`) rather than followed in part, and so is one with an object delta of more
  than 256 fields. The guard also follows tool
  arguments, custom-tool input and JSON-mode content *decoded*, as the client reads them once it parses the joined
  text: the strings in that JSON with their escapes resolved, two levels deep. A key written as `\u0073k-…` inside
  the arguments and split across fragments ends the answer the same way. Any key inside a *streamed*
  piece of tool-call arguments, custom-tool input, shell output or JSON-mode content ends the answer the same way:
  a fragment can't be checked as JSON on its own, and masking it could break what the client joins. Keys under 4 characters aren't masked, and neither is a key too weak to tell apart from ordinary text (under 8 characters, or under 12 that are all letters): masking a 4-letter word cut real tool calls short, for almost no protection. Such a key is refused when the config loads unless its backend sets `weak_key_ok: true`, which accepts, for that server, that anything it echoes reaches clients unmasked (a local server's short password, on a trusted LAN). Give any other server, and every paid provider, a long random key (`openssl rand -hex 24`). Errors still mask them, completely: an error answer (any HTTP status of 400 or more), an error event in a stream, transport errors and the request record. A key encoded otherwise (base64, inside audio) isn't caught. This protects against
  a backend echoing its credential by accident, not against a malicious one: give backends scoped keys.
- **Transport errors are masked**: an error reading a backend's answer, or a health check's, can
  quote what the server sent (Go's HTTP parser quotes a malformed status line or trailer). The backend's key is
  masked in every written form before the error reaches the client, the request record, health state, logs,
  outages or alerts.
- **Never in records or logs:** an upstream request ID (`X-Request-Id` from the backend) containing the backend's key
  isn't recorded.
- **Never in model lists:** a model ID a backend lists (prefix-route discovery, "Test & detect") that contains the
  backend's key, has control characters or is over 256 bytes is left out (and logged), not shown or routed to.
- **Sent only where they belong:** a backend's `api_key` goes to its API and to its metrics endpoint only when that's
  on the same host. Backend redirects are never followed. Through the admin API (config saves and "Test & detect"),
  a saved key can only be reused on the same server (scheme, host and port) it was saved for, and an `env:NAME`
  reference only where it is **bound**: the servers (scheme, host and port), or alerts, that a config the router
  loaded has used it with. The bindings are kept in `data/env_bindings.json` (names and origins, never
  values), every loaded config adds to them, and nothing takes them away: removing a backend through the admin API
  doesn't free its key for another server, and a `config.json` that can't be read or parsed changes nothing (before,
  a session could remove a backend and then probe its `LLMODELROUTER_` variable at its own server, or do so while the
  file was unreadable: principal audit H1). A name no loaded config has used isn't accepted through the
  admin API at all, whatever its prefix: add a new `env:` name by
  editing `config.json`, after which the dashboard can reuse it with that server. If `env_bindings.json` can't be
  read, no `env:` reference is accepted through the admin API until it is fixed or removed (it is rebuilt from the
  config then). The admin key's variable (`LLMODELROUTER_ADMIN_KEY` always) and any variable holding the admin key's
  value are never accepted. So an admin session can't send another backend's key, the admin key, or any other
  variable in the router's environment to a host of its choosing, and revoking the session leaves it with nothing it
  could have taken. A restored config version is held to the same rules. Editing `config.json` itself
  isn't restricted.
- **Never empty by accident:** an `env:NAME` secret whose variable isn't set stops the config from loading, rather
  than running the admin API or a backend without its credential.
- **Written privately:** `config.json`, `keys.json` and `sessions.json` are written atomically (a unique temp file,
  synced, then renamed) with mode 0600. Key changes from the CLI and the running server are serialized by a file
  lock, so neither can undo the other's change.
- **Revocation reaches waiting requests:** a key's requests are authorized when they arrive, and again just before
  each attempt is sent: one revoked while its request uploads or waits for a slot is refused (401),
  and one no longer allowed the model is answered 404, with nothing sent. That check is the last step
  before sending, after any wait for the usage ledger or a conversation. Work already sent isn't cancelled.
- **Revocation is saved before it is reported:** revoking a key or ending a session takes effect once the new file
  has replaced the old one, so a restart can't bring a revoked credential back. Making the replacement safe from a
  power loss also takes a sync of the data directory. If that sync fails, the answer is still a success, since the
  change is in effect, but it carries `"durable": false` and a warning (config changes).
  The sync is retried every 30 s, and `/admin/status` `storage.dir_syncs_owed` counts what is waiting. Until a retry
  works, a power loss could bring the old file back.
- **Revocation by another process** (the CLI, an edited `keys.json`) is picked up within about 2 s. Keys are
  watched on their own loop, so a slow or stuck config reload can't keep a revoked key working;
  `llmodelrouter_keys_poll_age_seconds` shows when keys were last checked.

## Web interface hardening

The `/ui/` responses send a strict **Content-Security-Policy**:

```
default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; connect-src 'self'; frame-ancestors 'none'
```

- There are no inline scripts or styles, no third-party resources, and the page can't be framed.
- Every piece of data (model names, user names, error text, logged prompts) is inserted as text, never as HTML.
- Also sent: `X-Content-Type-Options: nosniff` and `Referrer-Policy: no-referrer`.

## What the router stores

| Data | Where | Contains prompts? |
|---|---|---|
| Usage records | `data/usage/*.jsonl` | No: metadata, token counts and errors only |
| Request/response bodies | `data/bodies/*.jsonl` | **Yes**, only for keys with request logging turned on. Deleted after `request_log_days` (default 7). Multipart files are never stored, only their names and sizes. |
| Config history | `data/config-history/` | No. It includes secrets, so the directory is 0700 and the files 0600. |
| Batch API files | `data/files/` | **Yes**: uploaded batch requests and their answers (only for keys with `batches`). 0600; each key sees only its own (another's id is 404). Deleted after `batches.retention_days` (default 7), and left out of `gw backup`. |
| Admin action log | `data/admin-actions.jsonl` | No: who changed what, never secrets |
| Replay jobs | `data/replays/` | **Yes**: logged prompts and both answers. Admin only (viewers can't open them); deleted after `request_log_days`, checked at startup and hourly |
| Feedback | `data/feedback.jsonl` | Comments apps send with ratings. Deleted after 90 days, from memory and from the file, at startup and hourly |

Request logging is **off by default**, shown by a badge on the key, and meant for short debugging sessions.

## Admin action log

Every change is one JSON line in `data/admin-actions.jsonl` (0600, synced as it's written). Past 10 MB
the file moves to `admin-actions.1.jsonl`, and one previous file is kept. The Activity page and `GET /admin/actions`
show it. Logged:

- key creation, changes (old → new per field), rotation and revocation, through the admin API or the CLI;
- edits to `keys.json` outside the router (keys added, removed or changed);
- config saves and restores (the models added, removed and changed, and the names of other settings changed), and
  reloads;
- accounting acknowledgements, "sign out everywhere", dismissed advice and alert tests;
- Playground requests (the endpoint, not the prompt);
- dashboard sign-ins. Failed ones are logged at most once a minute per address, with how many there were.

Each entry says who:
- `admin key`;
- `session 3f9a1c`: a short hash of the session, never its token;
- a viewer's key or session;
- `cli`;
- `keys.json edited on disk`.

It also says from which address, and whether the change succeeded (with the answer's status). Secrets are never
written: no tokens, hashes, backend keys, alert URLs or setting values. A config change lists what changed, not the
values. A failure to write the log is logged and counted, but the change itself stands.

## What an API key can do

An API key can call the inference endpoints listed in [api.md](api.md#client-api-v1), for the models its allowlist
permits (fallbacks included). It can also read its own usage with `GET /v1/me`: its limits and
totals, the models it may use, and its own recent requests. That view names no backend: URLs, IP addresses and
the configured backend host names in error text read "backend", and upstream IDs, trace IDs and attempt details
are left out. It shows nothing about other keys. A backend's error answer reaches a key the same way:
the addresses in its message read "backend" (the record, the request log and the admin playground keep it as sent). An error event inside a stream does too (the message of an `error` object, a top-level `message`, and a Responses `response.failed` event's `response.error.message`). Other `POST /v1/…` paths are refused, even if a backend serves them, unless the
operator lists them in `extra_endpoints`.

**Media links**. An image or file a request links to (`image_url`, `file_url`, `video_url`,
`audio_url`; also llama.cpp's `input_audio` and `input_video` sources: their `url`, and a `data` that
is a link or a local path rather than base64, which before passed every policy; a `data` starting with `/` is
base64, not a path, when it is well-formed base64, including MP3 clips starting with `//uQ…`, regardless of length. A local file is a `file://` link, checked as one) is fetched by the backend, from the
backend's network (or read from its disk), not by the router. A local path or a `file:` link is only passed with
`media_urls: "any"` and no `media_url_hosts`. With `media_urls: "public"`
(the default) a link is refused (**400** `media_url_not_allowed`) unless it is `http`/`https` to a public host: not
an address that is loopback, private, link-local, CGNAT or otherwise not globally routable (IPv4-mapped forms
included), and not a name that is a single label, a number (`2130706433`, `0x7f.1`), `localhost`, or under
`.local`, `.localhost`, `.internal`, `.lan` or `.home.arpa`. `"none"` refuses every link (media inline as `data:`
URLs only); `"any"` passes every link on, as earlier versions did. The check reads the link as written: it can't see
what the backend's fetcher resolves a public name to, or where a redirect leads. Restrict those at the backend
(vLLM's `--allowed-media-domains` and redirect settings) and with egress rules on its host.

`media_urls: "public"` is a filter on how a link is written, not an SSRF boundary: a name the client controls can
resolve, or redirect, to an address only the backend can reach. For keys you don't fully trust, either set
`media_urls: "none"` until the backends' fetching and egress restrictions are verified, or list
the hosts clients may link to in `media_url_hosts`: a link must then
name one of them (or a name under one), and nothing else is passed on. Restricting the backend's fetching and its
egress is still what stops a listed host's redirect. Without an allowlist the router logs a startup note saying so.

**Shared deployments** (callers you don't control): use `media_urls: "none"` (inline media only). Use
`media_url_hosts` instead only with domains whose DNS and redirects you control, and with the backends' media
fetching and egress restricted; test both by pointing a test name at a private address and at a redirect to one,
from an isolated network. The team example (`deploy/config.team.example.json`) sets `"none"`.

The check reads the fields media input sits in, by endpoint: `messages`, `input`, `prompt`,
`system` and `instructions`, and an image edit's `images` and `mask` (JSON `/v1/images/edits`; earlier versions
passed those links on unchecked). Schemas (`tools`, `functions`, `response_format`, `text`) aren't read: a link
there is a default or an example, which nothing fetches, and refusing it broke function calling. The scan is
bounded (64 levels deep, 1,048,576 values); a request past the bound is refused (**400**
`media_scan_incomplete`) rather than passed on half-checked, since padding before a link would otherwise hide it.
The check reads the request as the client sent it; the model's `defaults` and `overrides` are held to
the same policy (and `media_url_hosts`) when the config loads, so a refused link there rejects the config. Merging
never builds a link, so the request sent upstream carries no link the policy refuses. The media count reads the same fields and the same link
spellings (`DATA:`, a leading space), so a link the policy treats as inline media is counted as media too.

**Provider-run tools**. A Responses request can ask the provider to run tools itself: an MCP
server at a `server_url` the request names, web search, code interpreter, file search. The provider connects
from its own network, wherever the request says; `media_urls` doesn't read `tools`, and `hosted_resources` is about
stored ids, not about running tools. So such tools are refused (**400** `provider_tools_not_allowed`) unless the
backend has `provider_tools: true`: set it only for a provider you trust to restrict where its tools connect.

## Engine extension fields

Requests are passed on as sent, apart from the fields the router manages, and engines accept fields of their own
in their OpenAI-compatible APIs. Most are sampling knobs. These are **removed** before a request is
sent, unless the backend lists them in `engine_fields` (said in `X-LLModelRouter-Applied`, "removed … (engine_fields)"):

| Fields | Engines | Why they're removed |
|---|---|---|
| `priority`, `id_slot`, `slot_id`, `request_id`, `rid`, `data_parallel_rank` | vLLM, SGLang, llama.cpp | The router decides order and placement (`max_concurrent`, the queue, key shares); an engine-side priority or slot lets one caller jump or pin it |
| `chat_template`, and `chat_template` inside `chat_template_kwargs` | vLLM, SGLang | A template of the caller's runs inside the engine (the other `chat_template_kwargs`, such as `enable_thinking`, pass) |
| `logits_processors`, `custom_logit_processor`, `custom_params`, `vllm_xargs` | vLLM, SGLang | Plugins and free-form engine arguments |
| `lora`, `lora_path`, `lora_request` | llama.cpp, SGLang, vLLM | Other weights answer, and an adapter may be loaded |
| `mm_processor_kwargs` | vLLM | Image and video size limits, which drive GPU memory |
| `kv_transfer_params`, `bootstrap_host`, `bootstrap_port`, `bootstrap_room` | vLLM, SGLang | Where a disaggregated engine sends or fetches its cache |
| `return_hidden_states` | SGLang | Model activations: very large answers |

Fields that change how much work a request is are **counted, not removed**: `n`, `best_of` (chat and legacy
completions), the output cap in any spelling (`max_tokens`, `max_completion_tokens`, `max_output_tokens`,
llama.cpp's `n_predict`), llama.cpp's `n_cmpl`, and vLLM's `min_tokens` (a floor on output: refused above the
request's cap, and part of the context check and quota hold). Passed on by decision: sampling settings, `ignore_eos`
(bounded by the cap), logprob fields (bounded by the engine and the router's answer limits), grammars and guided
decoding, `cache_salt`, `truncate_prompt_tokens`. Checked against vLLM 0.31 and llama.cpp b11146.

`engine_fields: ["priority", ...]` on a backend lets those through to that backend only, for callers and an engine
you trust; a default or override setting one is refused at load unless every backend of the model allows it. Leave
it empty where callers aren't trusted. Multipart requests (audio, image edits) carry none of these fields.

## Playground

The Playground runs through `/admin/v1/…`, which requires admin authentication. Routing details (backend URL,
upstream model, applied parameters) are returned as `X-LLModelRouter-*` headers **only** there, never to regular API
keys.

## Hardening checklist

- [ ] Use a long random admin key (`llmodelrouter init` generates a 160-bit one), and prefer `env:`.
- [ ] One key per person or app. Set allowlists on keys that shouldn't reach paid models.
- [ ] Put a TLS reverse proxy or VPN in front if traffic leaves your LAN. For callers on the internet, follow
  [production](production.md): only `/v1` and the health checks published, `media_urls: "none"`, limits on every key.
- [ ] Back up `config.json` and `data/` to storage only you can read (`gw backup` writes owner-only archives).
- [ ] Only turn on request logging while debugging.
- [ ] Run one active router per set of backends (a standby started only when it stops): two at once each allow the
  full `max_concurrent` and every key's full quota ([operations](operations.md)).
- [ ] Leave `provider_tools` off unless the provider restricts where its tools connect.
- [ ] Rotate any backend keys that may have been exposed through earlier streaming filters.
- [ ] If the admin key may have leaked, change `admin_key`. That also ends all sessions.
- [ ] Give keys used from fixed places (servers, offices) `allowed_ips`, and rotate a key when someone who had it leaves
  (with a grace period while its clients switch, or none if it leaked).
- [ ] Look at the Activity page now and then: every change and sign-in is there.
