# API reference

Two APIs share one port:

| Prefix | Who uses it | Authentication |
|---|---|---|
| `/v1/…` | Clients: SDKs, apps, agents | `Authorization: Bearer sk-mr-…` (a key) |
| `/admin/…` | The web interface, scripts | `Authorization: Bearer <admin key or session token>` |

The admin API and `GET /metrics` also take the credential as the password of HTTP Basic authentication (the user
name is ignored), for tools that can't send a Bearer header. A `viewer_key`, or a viewer's session, gets the
read-only admin routes only; a `metrics_key` opens `GET /metrics` and nothing else. Over plain HTTP either form is
readable on the network: use TLS ([production](production.md)) for anything beyond a trusted LAN.

`GET /health` is unauthenticated and returns `{"status":"ok","version":"…","instance":"…","inflight":N,"max_inflight":N,"buffered_mb":N,"max_buffered_mb":N,"overload_rejections":N}`. `inflight` is the number of
client requests being proxied right now, which deploy scripts use to wait for a quiet moment. While shutting down it
returns **503** `{"status":"draining"}`. `llmodelrouter healthcheck` calls it, for Docker's `HEALTHCHECK`. `instance` is a random id for this process: the healthcheck checks that the router it recorded answers.
Through a reverse proxy (a request carrying `X-Forwarded-For`, `Forwarded` or `X-Real-IP`) it answers only
`{"status":"ok"}`, or **503** `{"status":"draining"}`: the version and load are for whoever asks the
router directly, such as `gw` and the healthcheck. A proxy other than Caddy must send `X-Forwarded-For`, as
`trusted_proxies` needs anyway.

`GET /ready` is unauthenticated too: **200** `{"status":"ready","models":N,"models_ready":M}` when at least one model
has a backend that is enabled, isn't busy (a 429's Retry-After) for longer than a request may queue
(`queue_seconds`, and `models_busy` counts the models that are healthy but busy that long), has **passed** a health check (right after startup, before the first check, nothing
has), isn't cooling down after failures and, for a pinned model with `check_model` (the default), has been seen
there: its server's model list showed it, or a request to it succeeded with a 2xx (an empty list,
or a rejected request such as a 400, verifies nothing), and whose credential hasn't been refused (a 401) since its last success (a refused
credential's cooldown running out lets a probe through, but only a success makes it ready again; so does
a model list the server returns for that credential after the refusal (an actual list, `data` an
array: a 200 of `{}`, `"data": null` or an error object doesn't count): once the cooldown is over the router asks
for one every 15 s, with no client request needed, since a load balancer trusting `/ready` sends none; a backend with `auth_probe` whose provider won't list models is tested with a 1-token request instead. A list shows
the key is accepted, not that it may run models: a key that may list but not infer is refused again by the next
request, for another 5-minute cooldown); otherwise **503** `not_ready` (also while draining). With
`ready_routes` set, every listed model must have such a backend, and the answer adds `"not_ready": [...]`, the
listed models that don't. A listed model whose own backends can't serve is ready when one of its
`fallbacks` can (one level, as requests fail over), and the answer lists it in `"via_fallback": [...]`. Readiness
isn't per key: a key that may not use the fallback model would still be refused. While usage can't be recorded
each model is judged by its own price, as requests are planned: a priced model is ready through a
free fallback, which serves its requests, but not through a priced one. Use it for load balancers and monitors; `/health` only says the process is alive.

Every `/v1` response has an `X-Request-Id` header (the client's own if it sent a short plain one, else `req-…`),
early errors (a bad key) and model lists included. It's forwarded to the backend and stored in the usage record, so
one id finds the request everywhere. Inference responses also have `X-Trace-Id`: the W3C trace ID of the client's
`traceparent` when it sent a valid one, else one the router starts (a new `traceparent` is then sent to the
backend, so its logs carry it too). The history search finds a request by either. Browsers may read
`X-Request-Id`, `X-Trace-Id`, `X-LLModelRouter-Applied`, `X-LLModelRouter-Truncated`, `X-LLModelRouter-Partial`,
`X-LLModelRouter-Variant` (`canary` when the request went to its model's canary first), `X-LLModelRouter-Key-Rotated`
(the request used a rotated key's previous token, which works until the time given) and `Retry-After`
(`Access-Control-Expose-Headers`).

`X-LLModelRouter-Partial` marks a 200 that is relayed but not a whole answer: `choices <got>/<asked>`,
`images <got>/<asked>`, `results <got>/<want>`, or `finish_reason null` when a buffered chat or
completions choice ended with `finish_reason: null`, a stream chunk's in-progress value. Also
`finish_reason missing` when such a choice has no `finish_reason` (or an empty one), unless its backend sets
`lenient_finish`. Streams aren't marked for it: a stream's `[DONE]` says it ended.

When the model's `defaults`, `overrides` or output ceiling changed the request, the response has an
`X-LLModelRouter-Applied` header saying how (for example `ceiling max_tokens 32768->8192`), so a client can tell why an
answer stopped at a length it didn't ask for. Of the backend's own response headers, only `Content-Type`,
`Content-Disposition`, `Content-Language`, `Retry-After`, `Cache-Control`, `X-Ratelimit-*`, `Openai-Organization`,
`Openai-Project`, `Openai-Processing-Ms` and `Openai-Version` reach the client, with the backend's key masked in them
(as it is in error bodies and stream events, however the backend escapes it). A client's query string is forwarded only on `extra_endpoints`, never on inference calls.

Streams can end with one more in-band error event: `upstream_incomplete` (the backend closed the stream before the
answer finished, or sent `[DONE]` before every choice asked for with `n` came, or before any choice at all, or after a chat or completions choice that carried no output and no finish reason, such as only its role (also an empty `tool_calls: []` or `function_call: {}`): that
`[DONE]` isn't passed on, so the error is the last event and a client can't take the partial answer for a whole
one; a Responses stream is complete only with `response.completed` or `response.incomplete` carrying a response in
that state), `upstream_error` (the connection broke), `upstream_event_too_large` (an SSE event over 8 MB) or
`router_shutdown` (the router was stopped and its 60 s drain ran out), `upstream_invalid_event` (the backend sent an
event that isn't JSON; it isn't passed on; also an event that isn't valid UTF-8, checked on the whole
event so a character split across reads is fine, and a whole answer that isn't is a 502 `upstream_invalid_response`;
a tool call a choice finished without its id, name or arguments is one too, except when the choice ended `length`
or `content_filter`: an answer cut off by `max_tokens` or a filter may hold a partial tool call, and is relayed as
it came; also a chat or completions chunk whose `id` or `model`
differs from the stream's earlier chunks, and a Responses event whose `sequence_number` isn't a whole number
from 0; also a chat `id` or `model` over 256 bytes, a sequence number over 2^53−1, a known Responses
delta whose `item_id` isn't a string of up to 256 bytes or whose `output_index` or `content_index` isn't a whole
number, and a Responses lifecycle event whose `response.id` differs from the stream's earlier one; also a
known Responses event whose payload has the wrong type (`item` or `part` not an object, the `text`, `refusal` or
`arguments` of a `.done` event not a string), more output for a chat choice that already finished, and a `created`
or `created_at` that isn't a whole number (also refused in a buffered answer, **502**); also a chat
choice finishing with a tool call that never carried its `id` or name (they may come in any of its fragments), or a
legacy `function_call` without its name; also `[DONE]` while such a call is still without its id or
name, and a `response.output_item.done` (or the final output) whose `function_call` or `custom_tool_call` lacks a
non-empty `name` or `call_id`; also a known Responses event without its payload
(`response.output_item.done` without `item`, an `output_text.done` without `text`, and so on), and a message item in
`response.output_item.done` or the final output without `content` (an empty list is fine; only an `in_progress`
message may lack it); also a chat tool call that finishes (or meets `[DONE]`) without ever carrying
its payload as a string (`function.arguments`, `custom.input`, a legacy `function_call`'s `arguments`; `""` is one),
and a Responses `refusal` content part whose `refusal` isn't a string; also a chat choice that finishes
with `tool_calls` or `function_call` without having sent any tool call; also a chat tool call whose
`type` isn't `function` or `custom`, or whose payload is the other kind's (`custom` on a `function` call, both, or
fragments of one call saying each), a `response.output_item.done` item or `response.content_part.done` part without a
non-empty string `type`, and a `sequence_number` not above the stream's previous one (a repeat or a step back; gaps
are fine); also a Responses text or argument delta without its placement (`item_id` and
`output_index`; `content_index` for `output_text`, `refusal` and `reasoning_text` deltas; `summary_index` for
`reasoning_summary_text` deltas: the fields the API's schema gives each; audio deltas have none; also
the lifecycle and done events: `output_item.added`/`.done` need `output_index`, `content_part.added`/`.done` and the
text, refusal and reasoning `.done` events `item_id`, `output_index` and `content_index`, the reasoning summary part
and text events `summary_index` instead, and the argument and input `.done` events `item_id` and `output_index`),
and a chat
`delta.audio` whose `id` isn't a string or whose `expires_at` isn't a number (also whose `data` isn't base64: characters outside the standard alphabet, or anything after `=` padding; audio padded per chunk and audio split anywhere both pass; a choice's audio must also decode when the choice ends, by its `finish_reason` or `[DONE]`, so audio ending `"A"` or `"AA="` is refused, and spaces or tabs in `data` are refused as the decoder refuses them); also a `response.content_part.done` part without what its type needs (an `output_text`
part's string `text`, a `refusal` part's string `refusal`; other part types are the provider's). The JSON `type` is what the router reads an event by; an SSE `event:` name is passed on as sent, and an event named for another type than its data's (`event: ping` carrying a `response.completed`: a client dispatching on the name would read another stream) is refused, and so is a named event whose data has no `type` (a chat chunk as `event: error` or `event: ping`: chat and completions streams are unnamed, and a client dispatching on the name would treat it as an error or skip it; an upstream `error` object under any name still fails the stream with its own message, and `[DONE]` ends it whatever its name); no name, or `message` (the same by the SSE standard), is fine; the message names the
field, never its value), `generation_timeout` (`max_generation_seconds` reached), `request_timeout` (`max_request_seconds` reached) or
`router_overloaded` (the router's body budget ran out mid-stream).

On Chat and legacy completions the event is `data: {"error":{"message":…,"type":"api_error","code":…}}`. On a
Responses stream it is, the API's own typed error event: `event: error` with
`data: {"type":"error","code":…,"message":…,"param":null,"sequence_number":N}`, N following the last
`sequence_number` the backend sent.

When the backend is marked down mid-stream, the stream ends the same way with `"code":"upstream_down"`.

Streams from a backend with an API key arrive a little behind the backend: each event waits until
one key length of text has followed it (or the stream ends), so a key the backend writes split across events can
be removed whole. Events are never changed or reordered; a backend without a key isn't delayed. See
[security](security.md).

When a stream stalls (no data for `stream_idle_seconds`), the client gets one last SSE event,
`data: {"error":{"message":"upstream stalled: no data for 5m0s","type":"api_error","code":"upstream_stalled"}}`, and
the stream ends. OpenAI SDKs raise this as an API error.

## Errors

Every error uses the OpenAI shape:

```json
{ "error": { "message": "The model `x` does not exist.", "type": "invalid_request_error", "param": null, "code": "model_not_found" } }
```

| Status | `code` | When |
|---|---|---|
| 400 | `missing_model`, `invalid_json`, `invalid_form`, `bad_request`, `invalid_value`, `invalid_type`, `unsupported_parameter` | Bad request body (`invalid_value`: an output cap that isn't a number, or a `model` name over 256 bytes; `invalid_type`: `stream` that isn't a boolean; `invalid_value` for a form's `stream` that isn't `true`/`false` (or `1`/`0`, any case); `invalid_value` also for a Responses `store`/`background` or a Chat `store` that isn't `true`, `false` or `null`, such as `1` or `"true"`, which a backend may read as true; `unsupported_parameter`: Responses `background: true`) |
| 400 | `unsupported_parameter` | A Responses request with `previous_response_id` / `conversation` (as sent: a model override that removes them counts) on a model served by several deployments (another base URL or API key counts as another deployment, even on the same host) |
| 400 | `unsupported_operation` | `/v1/responses/{id}…` (retrieve, cancel, delete): the router can't tell which backend stored a response |
| 400 | `media_url_not_allowed` | A media link (`image_url`, `file_url`, `video_url`, `audio_url`) to a host `media_urls` doesn't allow: by default one that isn't public (loopback, private, link-local, a local name). Send the media inline as a `data:` URL |
| 400 | `exact_count_unavailable` | The model has `strict_token_count`, the key has token quotas, and the prompt can't be counted exactly by the backend's tokenizer (media, token IDs, a batch, an endpoint other than chat and completions). 503 `token_count_unavailable` is a tokenizer that failed or couldn't be reached: retry |
| 400 | `invalid_field_name` | A top-level field's name differs from another name only in case (`"N"`, `"Max_Tokens"`, `"Model"`), which a backend decoding case-insensitively reads as that field while the router doesn't. On the built-in endpoints any name with a capital letter is refused; on `extra_endpoints`, only a variant of `model`, `stream`, `stream_options` or of another field in the request. Also a Responses request's `conversation` object or input item with a case variant of `id` or `type` (`{"conversation": {"ID": "conv_…"}}`). Send fields in lowercase |
| 400 | `field_name_too_long` | A top-level field (or form field) name is longer than 256 bytes. API parameter names are a few dozen bytes; a huge one would be copied into the payload and scanned by every check |
| 400 | `media_scan_incomplete` | The request is nested more than 64 levels deep or has more than 1,048,576 values in its media fields: too many to check its media links (`media_urls` `public` or `none`), so it isn't sent |
| 400 | `media_unmeasured` | The key has token quotas, and the model counts no tokens for media (`media_tokens: 0`) |
| 400 | `too_many_references` | More than 1,024 stored references (`previous_response_id`, `conversation`, `item_reference`) in one Responses request |
| 400 | `request_too_complex` | A field the hosted-resource check reads (`messages`, `input`, `tools`, `tool_resources`, `attachments`) is nested more than 32 levels deep |
| 403 | `hosted_resource_not_allowed` | The request names a hosted file, vector store, Code Interpreter container, kept Chat audio or saved prompt (`file_id`, `file_ids`, `vector_store_ids`, `container`, `container_id`, an image edit's `images`/`mask` file ids, a custom voice (`voice` or `audio.voice` given as an object), an assistant message's `audio.id`, a Responses `prompt.id`, or any of these in `prompt.variables`) and the backend doesn't set `hosted_resources` |
| 400 | `provider_tools_not_allowed` | A Responses request with a tool the provider would run itself (any type but `function` and `custom`: `mcp`, `web_search`, `code_interpreter`, …) on a model none of whose backends (or fallbacks) has `provider_tools`. Nothing is sent. |
| 403 | `quota_unmetered` | The key has token quotas, and the model has no `request_tokens`, so its image or transcription work couldn't be counted against them. The same for an `extra_endpoints` path |
| 429 | `upstream_rate_limited` | The last backend tried answered 429 and no other could be tried; its `Retry-After` is passed on |
| 503 | `retry_budget_exhausted` | A backend failed and the router's retry budget (shared by all requests) was spent, so no other was tried |
| 403 | `state_not_owned` | `previous_response_id` / `conversation` refers to a response or conversation another API key created through the router |
| 408 | `request_timeout` | The request body stopped arriving for 30 seconds |
| 504 | `request_timeout` | `max_request_seconds` ran out: while the body was still arriving, while queued, or during the attempts |
| 502 | `upstream_invalid_response`, `upstream_cancelled` | A Responses answer that isn't finished (`queued`, `in_progress`: background work the router can't track) or was cancelled by the backend |
| 4xx/5xx | `upstream_error` (or the backend's own `code`) | The backend answered an error that isn't in this shape: an HTML page or plain text (its text stays out of the answer), or another server's JSON (`{"detail": …}`, vLLM's `{"object": "error", "message": …}`: its message, `type` and string `code` are kept). Same status. An `{"error": …}` body from the backend is passed on as it is, except that URLs, IP addresses and the configured backends' host names in its message read "backend" (the admin playground gets it as sent). An error status sent as events (`text/event-stream`) is answered as JSON too, streamed request or not: the first event holding an `{"error": …}` object (or a Responses `type: "error"` event, as `{"error": …}`) is the body, otherwise the shape above. Only the body's first 1 MB is read for it, an event over 64 KB is skipped, and the events are read as an SSE client does (a leading BOM, LF, CRLF or CR line ends, several `data:` lines, a last event without its blank line); the error found is masked as JSON, like any JSON error. An `{"error": …}` body passed on is labelled `application/json` whatever the backend labelled it. |
| 401 | `invalid_api_key` / `invalid_admin_key` | Missing or wrong key or session |
| 401 | `key_expired` | The key passed its `expires` time (the message gives it), before or while the request waited. Not counted as a failed guess. `GET /v1/me` still answers |
| 403 | `ip_not_allowed` | The key has `allowed_ips`, and the request's address (named in the message) isn't in them. Not counted as a failed guess |
| 403 | `ip_unverifiable` | The key has `allowed_ips`, and the request came through a proxy that isn't in `trusted_proxies`, so its address can't be known |
| 400 | `item_size_unknown` | The key has token quotas and a Responses request references a stored item (`item_reference`) whose size the router doesn't know: stored without size metadata, or its response reported no usage. Also a `previous_response_id` or `conversation` of unknown size: what it makes the backend read again could be any size. Any key gets it when the model (or each of its fallbacks) has `max_prompt_tokens` or `context_tokens`: the request can't be shown to fit. A conversation's size becomes unknown when a turn on it reports no usage. It is also unknown while a turn on it runs through the router, and only an answer from a turn that ran alone sizes it again. A concurrent turn on a protected route gets 409 `conversation_busy` |
| 409 | `conversation_busy` | A Responses turn on a `conversation` that has another turn in flight through the router, where its size protects something (a key with token quotas, or a model with `max_prompt_tokens` / `context_tokens`). Checked when the request is admitted and again just before it is sent (a request that waited in the queue). Sends `Retry-After: 1`; the size is known again once the other turn ends alone. A turn whose conversation grew while it waited is checked again against those limits and the quota instead (400 / 429 if it no longer fits) |
| 503 | `storage_unavailable` | The router couldn't journal a conversation turn on disk before sending it (see `data/state-owners.turns`, architecture.md): a write failed, the journal's queue was full, or the disk didn't take it within 5 s. For any key. A request out of time meanwhile is 504 `request_timeout`, a client gone 499. Sends `Retry-After: 5` |
| 400 | `max_tokens_required` | The key has token quotas and the request has no `max_tokens` (or `max_completion_tokens` / `max_output_tokens`) for a model without `max_output_tokens` |
| 403 | `admin_disabled` | No `admin_key` is configured |
| 404 | `model_not_found`, `not_found`, `unsupported_endpoint` | Unknown model (or one outside the key's allowlist: answered the same, so a key can't tell which names exist), or an unsupported method or path (`POST` paths outside the list below and `extra_endpoints`) |
| 400 | `context_length_exceeded` | The prompt is estimated above the model's `max_prompt_tokens` (and no fallback can take it) |
| 400 | `invalid_json`, `invalid_form` | Not a JSON object, more than 1024 top-level fields, or a multipart form with more than 256 parts, more than one `model`, `stream`, `n` or `prompt` field (also `response_format`, `stream_format` or `timestamp_granularities`; the `timestamp_granularities[]` list form may repeat), or one of those fields other than `prompt` over 4 KB |
| 400 | `unsupported_feature` | No backend of the model supports a feature the request uses (tools, vision, structured output; see `unsupported`) |
| 400 | `conflicting_parameters` | Llama.cpp's `n_predict` with a different `max_tokens` (or `max_completion_tokens`, `max_output_tokens`) beside it, or `n_cmpl` with a different `n`. Either one alone is read as the OpenAI field and removed before sending (`applied` says so); `n_cmpl` above 1 on `/v1/responses` is `unsupported_parameter`. `n_predict: 0` (generate nothing) becomes `max_tokens: 0` on `/v1/completions` and is `unsupported_parameter` elsewhere; a negative `n_predict` is no limit. A route's defaults and overrides in these spellings follow the same precedence as the OpenAI ones (a default yields to the client's field, an override replaces it) |
| 400 | `invalid_value` | A chat `best_of` that isn't a whole number from 1 to 256, or is below `n` (it's counted like on legacy completions: each candidate takes a slot and is held against quotas). An output cap (`max_tokens`, `max_completion_tokens`, `max_output_tokens`) that isn't a whole number up to 10^15, or is below 1 on a model without `max_output_tokens` (with one, a cap below 1 is replaced by the ceiling). `max_tokens: 0` on `/v1/completions` is valid (echo/logprobs scoring) and passed on unchanged. A legacy completions request of more than 256 completions (prompts × `n`, or prompts × `best_of`), or `best_of` below `n`. A `tools` or `functions` list over 512 entries. |
| 400 | `too_many_inputs` | An embeddings, moderations, rerank or score request with more inputs (embeddings or moderation inputs, rerank documents, score pairs, or the longer list of a score request whose lists don't pair up) than the model's `max_batch_inputs` (default 2048). Nothing is sent to a backend. Send smaller batches. Every element of an embeddings `input` list counts (llama.cpp's multimodal objects included; only a list of token IDs is one input); before, a list of objects counted as none. |
| 400 | `too_many_generations` | The request asks for more completions at once (`n`, prompts, `best_of`) than any of the model's backends (or fallbacks) may run (`max_concurrent`). |
| 400 | `invalid_type` | `stream` isn't a boolean, or `stream_options` isn't an object with a boolean `include_usage` |
| 413 | `request_too_large` | The body exceeds `max_body_mb` |
| 415 | `unsupported_media_type` | A multipart form sent to an endpoint that takes JSON. Forms are taken only by `/v1/audio/transcriptions`, `/v1/audio/translations`, `/v1/images/edits`, `/v1/images/variations` and `extra_endpoints`; before, a form on chat skipped defaults, overrides, the ceiling and engine-field removal |
| 429 | `quota_exceeded` | Daily or monthly token quota (sends `Retry-After`); requests per minute is `rate_limit_exceeded`. Checked before the body is read, and again once the request's size is known: what it may use (prompt estimate plus output cap, times `n`) must fit what's left of the quota. |
| 400 | `quota_too_small` | What the request may use is more than the key's whole daily or monthly quota: waiting for the reset wouldn't help. Lower `max_tokens` (or shorten the prompt). |
| 503 | `router_shutting_down` | The router was stopped (SIGTERM) and its drain time ran out while the request was queued, waiting for the backend, or mid-answer. Sends `Retry-After: 5` and closes the connection. Recorded as 503, not 499. |
| 429 | `rate_limit_exceeded` | The key's requests per minute (`rpm`, sends `Retry-After`), its max concurrent limit, or, for a key without one, its `key_share` of `max_inflight` |
| 429 | `too_many_failed_attempts` | Too many wrong keys from this IP; sends `Retry-After`. Valid API keys and sessions aren't affected. Guesses of the admin or metrics key are reserved before they're checked, so parallel guesses count together: after 5 failures, one at a time. A wrong metrics key counts as a failed attempt even when no `admin_key` is set. |
| 502 | `upstream_unavailable`, `upstream_read_failed`, `upstream_response_too_large` | Every backend failed, the response couldn't be read (or stalled), or a JSON answer was over 64 MB. The message names a failed backend only as "backend" (its address is in the usage record, not the client's error) |
| 504 | `upstream_timeout` | The backend didn't start answering within `response_header_seconds` (usually a very long non-streamed answer). Not retried on another backend. |
| 503 | `model_unavailable` | Every backend is disabled and there's no usable fallback |
| 503 | `backend_down` | Every backend (fallbacks included) is failing its health check, or every one became unavailable while the request waited for a slot; sends `Retry-After: 10` |
| 503 | `backend_draining` | Every backend planned for the request was disabled or removed (a drain) while it waited, before it was sent to any; sends `Retry-After: 5`. Send it again |
| 401 | `invalid_api_key` (revoked) | The key was revoked while the request waited (for an upload, a slot); nothing was sent. A key no longer allowed the model, or a fallback, meanwhile gets the usual 404 `model_not_found` |
| 503 | `backends_busy` | Every backend is at its `max_concurrent` and none freed up within `queue_seconds`, or `max_queue_per_server` requests are already waiting; sends `Retry-After: 5` |
| 503 | `backend_cooling` | Every backend failed recently and another request is already probing one; sends `Retry-After` |
| 502 | `upstream_invalid_response` | The backend said `application/json` but its answer wasn't valid JSON, or a chat, completions, Responses, embeddings or moderations success wasn't a JSON object (an HTML page, plain text, `null`) (not retried; the backend cools down) |
| 502 | `upstream_invalid_response` (image) | An image result whose `b64_json` isn't valid base64, or whose `url` isn't an `http`, `https` or `data:` link (also base64 that decodes to nothing, like a lone line break, and a `data:` URL with no data; the same for streamed images and speech audio): an unusable image isn't relayed as a success (nor charged). The link isn't fetched, and valid base64 isn't proof of a valid image |
| 502 | `upstream_invalid_response` (wrong format) | A chat, completions or Responses success in the other representation than the request's `stream` asked for: JSON to `stream: true`, or an event stream to a request without it. Not passed on (the client's SDK parses what it asked for); not retried; the backend cools down. Error answers (4xx/5xx) pass through either way. A transcription or translation answered with a JSON transcription despite `stream: true` is relayed (whisper-1 ignores `stream`, as documented); one that isn't a transcription is still refused |
| 502 | `upstream_invalid_response` (transcription format) | A transcription or translation success that isn't what `response_format` asked for: anything but JSON for `json` (the default), `verbose_json` or `diarized_json`; an HTML page for any format. `text`, `srt` and `vtt` are relayed as text; only a text answer is (a text, JSON or XML content type, or `application/octet-stream` or no content type whose start is UTF-8 without NUL bytes): an image, audio, video or other file body is refused |
| 502 | `upstream_invalid_response` (no result) | A success without the part an SDK reads: chat/completions without a `choices` list (also an empty one, in a whole answer: before, it was relayed as a partial 200 and counted as a success, which could end a refused credential's cooldown; a stream's usage-only chunk has no choices and is fine), Responses without `output` or `status`, embeddings without `data`, moderations without `results` (also an empty list, or not one result per input: a string is one input, a list of strings one each, a list of content parts one). Rerank results naming a document that isn't there or one twice, none, or more than `top_n` (or the documents); score results not one per pair (`text_1`/`text_2` or `queries`/`documents`: a text against a list pairs it with each), or naming a pair twice; embeddings of unequal lengths, or not the `dimensions` asked; or a choice whose result has the wrong type (a `message` that isn't an object, `content` that isn't a string, list or null, `tool_calls` that isn't a list, `text` that isn't a string), or more than 4,096 tool calls in one answer. Also a content part that isn't an object with a string `type` (or a text part's `text`, a refusal part's `refusal` not a string), `audio` that isn't an object (or whose `id`, `data`, `transcript` aren't strings, or `expires_at` not a whole number; also a non-empty `data` that isn't base64), and a tool call without a non-empty `id` and `function.name` (or `custom.name`), or a `function_call` without its `name`. A Responses `function_call` or `custom_tool_call` output item without a non-empty `name` and `call_id`, or without its `arguments` (`input`) string. A Responses `message` output item without `content` (an empty list is fine; an `in_progress` one may lack it). A tool call without its payload as a string (`function.arguments`, `custom.input`, a legacy `function_call`'s `arguments`; `""` is one), and a Responses `refusal` part whose `refusal` isn't a string. A choice finishing with `tool_calls` or `function_call` whose message has no tool call (in either form). A tool call whose `type` isn't `function` or `custom`, or whose payload is the other kind's (or both). Fewer rerank results than `top_n` (or the documents) is relayed but partial (`X-LLModelRouter-Partial: results <got>/<want>`) |
| 502 | `upstream_redirect` | The backend answered with a redirect (3xx). It isn't followed or passed on; other backends are tried first when replaying is safe (not for images, stored or hosted-tool Responses, `extra_endpoints`), and the redirecting one cools down. The attempt counts as possibly run |
| 502 | `upstream_error` | A success status around a body that is only an error object (`{"error": …}`, no result); the backend cools down. On audio endpoints too (a JSON body from speech, transcription or translation that is only an error), and no `request_tokens` result charge applies |
| 502 | `upstream_invalid_response` | Also: a JSON transcription or translation whose `text` isn't a string (`{}`, `null`, `"text": null`; empty text is silence, an answer), or a speech answer of no bytes. A speech answer that is JSON (speech is audio, or its events), and a speech stream (`stream_format: "sse"`) that ends (`speech.audio.done`) without any audio (an in-band error, as for other broken streams). A JSON content type is recognized in any case and with parameters (`APPLICATION/JSON`, `application/problem+json`): such an audio answer is checked as JSON, not relayed as audio. A speech answer typed as text, or without a content type that is JSON or no bytes (headerless binary audio still passes); a media answer in the other representation than asked for (speech `stream_format: "sse"` or not, images and transcriptions `stream` true or not; a form's `stream` read as `true`, `True` or `1`); and a media stream that ends without its result: `[DONE]` before any audio, transcript or image, a `transcript.text.done` without a string `text`, an image completed event without `b64_json` or `url`, or speech audio that isn't base64 (in-band errors). `null` is no string anywhere a string is required: a streamed `transcript.text.done` with `"text": null` (in-band error), a Responses output item with `"type": null` |
| 502 | `upstream_auth_failed` | The backend refused the router's own credential for it (HTTP 401): a router configuration problem, not the client's key. Other backends are tried first; the refusing one sits out 5 minutes |
| 503 | `admin_busy` | Admin API. Backend probes, history searches, Advisor analyses or `/metrics` renders were already running at their limit (4, 2, 2 and 4 at once) for 5 s; also body-log reads (2), usage reports (2) and alert tests (1); sends `Retry-After: 2`. Inference isn't affected |
| 503 | `router_overloaded` | The router is at `max_inflight` requests, or holding `max_buffered_mb` of request bodies; sends `Retry-After: 2` |

Errors returned by a backend (4xx, a 500, or a 502/503/504 on the last attempt) are passed through unchanged.

## Client API (`/v1`)

| Method and path | Notes |
|---|---|
| `GET /v1/models` | The models this key may use: exact models plus models discovered behind prefix routes. Counts against `max_inflight` and (its size) `max_buffered_mb` like inference: **503** `router_overloaded` when either is full. A prefix route lists at most 10,000 names over all its backends (the first ones, sorted; the others still route), and a list stops at 50,000 names, with `X-LLModelRouter-Truncated: <total>` |
| `GET /v1/models/{id}` | 200 if the model routes and is allowed for the key, otherwise 404 |
| `GET /v1/me` | The key's own view: `name`, `prefix`, `created`, `priority`, `models` (exact models it may use; including exact names it may use behind a prefix route) and `model_prefixes`, `limits` (`max_concurrent`, `rpm`, `daily_tokens`, `monthly_tokens`, and `effective_max_concurrent`: the limit the key is held to, its own or, without one, `key_share` × `max_inflight`), `now` (`in_flight`, `requests_last_minute`, `tokens_today`, `tokens_month`, `daily_resets_at`, `monthly_resets_at`), `totals_30d`, `days` (per day, oldest first) and `recent` (its last 25 requests since the router started, newest first, without backends; addresses in `error` replaced with "backend"; they age out with the key's usage totals, after 13 months). Admitted like a model list (`max_inflight`), but not counted against the key's `rpm` or `max_concurrent`. `Cache-Control: no-store`. Behind `/ui/me.html` |
| `POST /v1/chat/completions` | JSON. Streaming supported. Model parameters apply. |
| `POST /v1/completions` | JSON. Streaming supported. Model parameters apply. |
| `POST /v1/responses` | JSON. Model parameters apply. |
| `POST /v1/embeddings` | JSON. Model parameters are **not** applied. |
| `POST /v1/audio/transcriptions`, `/v1/audio/translations` | Multipart. Routed by the `model` form field; files pass through unchanged. |
| `POST /v1/audio/speech`, `/v1/images/generations`, `/edits`, `/variations` | Passed through; binary responses are streamed through as they arrive |
| `POST /v1/moderations`, `/v1/rerank`, `/v1/score` | Passed through (JSON). Moderation input is counted like embeddings (free at OpenAI, but not on every deployment). Rerank (`query`, `documents`; also `texts`, Hugging Face TEI's name for them, but not both at once: 400) and score (`text_1`/`text_2`, `queries`/`documents`) inputs are counted; without usage from the backend they're estimated (`estimated`), so token quotas apply |
| `POST /v1/completions` with `prompt` an array | A batch: `n` completions per prompt (and `best_of` generated per prompt) count for the quota reservation and for when the stream is complete; each prompt must fit the prompt limit and context on its own |
| `POST /v1/feedback` | `{request_id, rating: 1 or -1, comment?}`: rate one of the key's recent answers by its `X-Request-Id`. **404** `request_not_found` for one the router doesn't remember for this key. See [replay and feedback](replay-and-feedback.md) |
| `/v1/files`, `/v1/batches` | OpenAI's Files and Batch APIs, for keys with `batches`: see [batches](batches.md) |
| any other `POST /v1/…` | **404** `unsupported_endpoint`, unless listed in `extra_endpoints`. An API key grants inference, not whatever else a backend serves under `/v1`. |

Besides `Content-Type`, `Accept` and `User-Agent`, these client headers are forwarded upstream: `traceparent`,
`tracestate`, `X-Request-Id`, and `X-Client-Request-Id` (at most 512 printable characters). `Idempotency-Key` is
forwarded per router key: the backend gets `mr-` and a hash of the router key and the client's value,
the same on every attempt of that key, different for another key. Every key reaches the provider with the same
credential, so a provider deduplicating by account and key must not match one tenant's request to another's. A query
string on a built-in inference endpoint isn't forwarded (the body defines the request) and `X-LLModelRouter-Applied`
says "ignored query string"; `extra_endpoints` get it.
`OpenAI-Organization` and `OpenAI-Project` aren't: a client mustn't choose which organization or
project the router's credential bills. A backend's `organization`/`project` setting is sent instead, and a client's
own are reported in `X-LLModelRouter-Applied` ("ignored OpenAI-Organization"). The client's `Authorization` never
is; the backend's own `api_key` is sent instead. A redirect from a backend is never followed nor relayed: the router tries another deployment (when replaying is safe), or answers 502
`upstream_redirect`.

### Compatibility

The router passes request and response bodies through; it doesn't reimplement the OpenAI API. What that means in practice:

| Area | Status |
|---|---|
| Chat, legacy completions, embeddings | Compatible when the backend is: bodies are forwarded unchanged except `model`, configured parameters (defaults, overrides, output caps), `stream_options.include_usage`, and engine-only fields (`priority`, `chat_template`, `logits_processors` and the like), which are removed unless the backend's `engine_fields` lists them |
| Tools, `tool_choice`, structured output, reasoning fields, logprobs, multimodal content | Forwarded unchanged; whether they work depends on the backend |
| Streaming | Forwarded event by event; truncation and backend errors reach the client as an in-band error event |
| Responses API (`POST /v1/responses`) | Create, streamed or not. Retrieve, cancel and delete (`/v1/responses/{id}`) are **not** supported; `background: true` gets 400 `unsupported_parameter` |
| Audio, images | Forwarded; multipart routed by its `model` field (uploads only: transcriptions, translations, image edits and variations) |
| `/v1/models` | The router's own list (configured and discovered names), not the backend's metadata. `GET /v1/models/{id}` on a prefix route finds only names its backends list, once discovery has a list |
| Error bodies from a backend | Passed through as the backend wrote them, except that the addresses in their message read "backend" for API keys (buffered, in-band stream errors); the router's own errors use the OpenAI shape |
| Model names in responses | Whatever the backend returns (the upstream name, not the alias) |

CORS is open on `/v1` (`Access-Control-Allow-Origin: *`) for browser clients. Preflights allow `Authorization`,
`Content-Type`, `X-Request-Id`, `X-Client-Request-Id`, `Traceparent`, `Tracestate`, `Idempotency-Key`, and `X-Session-ID` (session affinity) and `X-User` (who asked, on a shared key).

**Streaming:** when a client streams chat or completions without asking for usage, the router adds
`stream_options.include_usage` upstream so it can count tokens, and removes the extra usage-only chunk before it
reaches the client. Once every choice has finished, a stream that asked for usage (either way) waits up to 15 s
for the usage chunk, then 2 s for `[DONE]`; if the usage chunk doesn't come, the router ends the stream with
`[DONE]` itself and records the answer as estimated ("usage chunk not received").

## Admin API (`/admin`)

Every admin endpoint except `POST /admin/session` (sign in) and `DELETE /admin/session` (sign out: it only ends the
token it's called with) needs the admin key or a session token. The `viewer_key` (or a viewer's session) may make
`GET` requests only, except `/admin/bodies` and `/admin/v1/…`, anything else gets **403** `read_only`; answers
carry `X-LLModelRouter-Role: admin` or `viewer`. Request bodies are strict
JSON: unknown fields get 400. Responses are JSON with `Cache-Control: no-store`.

### Sessions

| Endpoint | Body / response |
|---|---|
| `POST /admin/session` | `{"key": "<admin or viewer key>", "remember": true}` → `201 {"token": "mrs-…", "expires": "…", "role": "admin" \| "viewer"}` (12h, or 30d with remember). Doesn't need auth; failures are throttled. |
| `DELETE /admin/session` | Ends the session in the `Authorization` header → `{"signed_out": true}` |
| `DELETE /admin/sessions` | Ends every session → `{"revoked": n}` |

### Advisor

| Endpoint | Body / response |
|---|---|
| `POST /admin/replay` | `{body_id, model}`: a logged request sent again to `model`, answered with `{prompt, original, replay, similarity, identical}` (each side `{model, served_by?, status, error?, text, clipped?, finish, latency_ms, prompt_tokens, completion_tokens}`, the replay also `upstream_model`; `identical` and `similarity` compare the whole answers). Admin only. Replay jobs: `POST /admin/replays {model, target, count}`, `GET /admin/replays`, `GET /admin/replays/{id}`, `POST /admin/replays/{id}/cancel`, `DELETE /admin/replays/{id}`. A logged request past `request_log_days` is **404**, a second job while one runs **409** `replay_running`, and a delete that can't remove the job's file **500** `storage_error` (the job is stopped and kept). A job that can't be saved, or a body log that can't be read, is **500** `storage_error` before anything runs, and a job counts requests that expired before their turn as `skipped`. A single replay whose body log can't be read is **500** `storage_error`, not **404**. `identical` compares each choice's content, refusal and calls, not the text shown. A job has `unreadable`: logged rows it couldn't read while picking its requests (absent when none). See [replay and feedback](replay-and-feedback.md) |
| `GET /admin/feedback` | `?days=7` (1–90): `{days, summary: [{model, served_by?, variant?, up, down}], recent: [...]}` (the latest 200 ratings) |
| `GET /admin/batches` | `{batches: [...]}`: every key's batches, newest first, each the OpenAI batch object plus `key_id`, `key_name` and `paused_until` (over the key's token quota until then). `POST /admin/batches/{id}/cancel` cancels one (**500** `storage_error` when the cancellation can't be saved; the batch has stopped sending until the router restarts, so cancel again), and `DELETE /admin/files/{id}` deletes a file (**409** `file_in_use` for an unfinished batch's input); both are in the action log. See [batches](batches.md) |
| `GET /admin/experiments` | `{experiments: [{model, canary, shadow, sides: {primary?, canary?, shadow?}, canary_served_by, window}]}`, one per model with a canary or shadow (or variant records in the window), over the advisor's 24-hour window. Each side: `{requests, errors, error_rate, latency_p50_ms, latency_p95_ms, ttft_p50_ms, ttft_p95_ms, mean_completion_tokens, finish_length_rate, no_content_rate, tool_text_rate}`. Errors are status ≥ 500 or a recorded failure, and the other figures are over the rest. `canary_served_by` counts which model answered the canary's requests. Viewers may read it. See [routing](routing.md#canary-and-shadow) |
| `GET /admin/insights` | `{insights: [...], snoozed: [...], window_hours: 24, coverage}`. `coverage` is what the request-based advice read: `{from, hours, records, truncated}`; `truncated` means the window hit its 200,000-request cap, so it covers `hours` (less than 24) from `from`. Each insight: `{id, rule, severity (crit\|warn\|info), model?, user?, title, detail, suggestion, evidence[], action?, link?}`. `action` is `{kind: "defaults"\|"overrides", model, patch, label}`: merge `patch` into that model's defaults or overrides to apply it. A usage report finding's action can also be `{kind: "key", key, patch, label}`: send `patch` to `PATCH /admin/keys/{key}`. See [advisor.md](advisor.md). |
| `GET /admin/reports/usage?days=30` | The last usage report of a range (`days`: 1, 7 or 30; default 30): `{days, report, running, running_days?, progress_rows?, running_seconds?, error?, saved_error?, snoozed: [ids]}`. `report` is null before the first run; `error` is why the last run of the range failed, and `saved_error` says the saved report is there but damaged or unreadable (`report` is then null too, and the next run replaces it); its fields are in [advisor.md](advisor.md#usage-report) (`summary`, `categories`, `daily`, `keys`, `models`, `backends`, `concurrency`, `findings`, `notes`). Viewers may read it. |
| `POST /admin/reports/usage` | `{"days": 30}` → **202** `{running: true, days}`: builds a report in the background. **409** `report_running` while one is being built; **400** `invalid_range` for another range. |
| `POST /admin/insights/{id}/dismiss` | Optional `{"days": 7}` (default 7, max 365) or `{"restore": true}` → `{id, until}` |
| `POST /admin/accounting/ack` | Acknowledges an incomplete usage history (see `accounting` in [configuration](configuration.md)): the unreadable rows there are now are accepted, and with `accounting: "strict"` priced models and keys with quotas are served again → the new `accounting` status. If `data/accounting.json` can't be written, **500** `storage_error` and nothing changes: the finding still applies. Saved but with the directory sync owed: **200** with `durable: false` and a `warning`. Admin only. |

### Status and metrics

**`GET /admin/status`** returns
`{version, started, uptime_s, listen, models, keys, inflight, sessions, server_tz, storage, accounting, backends: [...]}`.
`accounting` is `{mode, degraded, enforced, since, reasons, acknowledged_at}` (`since` and
`acknowledged_at` are `null` until set): whether a start found
part of the usage history unreadable and nobody has acknowledged it yet, and whether that refuses work now
(`enforced`: `mode` is `"strict"`).
`storage` is `{dropped, write_errors, last_error?, body_log_dropped}`: usage records and request logs that didn't
reach disk since the router started.
Each backend has these fields:

| Field | Meaning |
|---|---|
| `model`, `url`, `upstream_model` | The route and backend |
| `inflight`, `requests` | Requests in flight now, and since the router started |
| `consecutive_failures`, `cooling_seconds`, `last_error` | Recent failures and cooldown |
| `health`, `engine`, `health_error` | `up`, `down` or `unknown`; `vllm`, `llamacpp`, `sglang` or `none` (treat other values as an engine the router may add later); the check error |
| `disabled`, `priority`, `max_load`, `max_concurrent` | Routing settings (of this route's use of the backend) |
| `drained` | Disabled, and nothing in flight on the deployment: nothing more starts there. The UI says "draining — N in flight" until then |
| `model_missing` | The server is up (`health`), but it doesn't have this model: its model list lacks it (with `check_model`) or an answer said it doesn't exist. Not ready, as `/ready` and the metrics already said; the UI shows "Model missing" |
| `not_ready` | Why `/ready` doesn't count this deployment (absent when it does): the first of `disabled`, `unknown` (no health check passed yet), `down`, `auth_failed`, `cooling`, `model_missing` and `model_unverified` (its server is up, but listed no models, and no list or successful request has shown this one since; requests still go to it). The UI shows "Model unverified" for the last |
| `waiting`, `kv_cache`, `gen_tps` | Live engine numbers |

**`GET /admin/metrics`** returns `{scrape_seconds, servers: [...]}`, one entry per server:

| Field | Meaning |
|---|---|
| `url`, `metrics_url`, `mode` | Where the server and its metrics are, and `auto` or `off` |
| `routes` | Models that use this server |
| `router_inflight` | Requests in flight through the router |
| `snapshot` | The live numbers (below) |
| `history` | Up to 240 points, one every 15 seconds: `{t, gen_tps, prompt_tps, running, waiting, kv_cache}` |

Snapshot fields (`null` when the engine doesn't report them):

| Field | Meaning |
|---|---|
| `engine`, `health`, `error`, `scraped` | Engine type, health, check error, last scrape time |
| `engine_models` | Models the engine serves |
| `running`, `waiting` | Requests running and queued in the engine |
| `kv_cache` | KV cache use, 0–1 |
| `prompt_tps`, `gen_tps` | Prompt and generation tokens per second |
| `slot_tps`, `busy_slots`, `slots` | llama.cpp decode speed per request, average busy slots per decode step, and total slots |
| `prefix_hit` | Prefix-cache hit rate, 0–1 (vLLM, and llama.cpp from its cached-token counter) |
| `ttft_p50_ms`, `ttft_p95_ms`, `itl_p50_ms`, `queue_p50_ms` | Latency percentiles over the last 5 minutes |
| `prompt_tokens_total`, `generation_tokens_total` | Totals since the engine started |
| `finished` | Request counts by finish reason, e.g. `{"stop": 12, "length": 5}` |

### Usage and requests

**`GET /admin/usage?days=30`** returns `{since, today, by_user, by_model, by_day, series, recent}`:

- `by_user`, `by_model` and `by_day` map names to totals: `{requests, errors, prompt_tokens, completion_tokens,
  total_tokens, cost, cost_partial}`.
- `series` holds one row per day, user and model: `{day, user, model, requests, errors, prompt_tokens,
  completion_tokens, total_tokens, cost, cost_partial}`. `cost_partial` (omitted when 0) counts the
  requests whose cost is incomplete (their records say `cost_partial`): `cost` is then a lower bound. The dashboard
  shows such totals as "≥ $X", and the CSV export has a `cost_partial_requests` column. Older month summaries may lack this field and are rebuilt once from their month's file.
- `recent` holds up to 200 of the latest usage records.

**`GET /admin/costs?days=30`** (1–400 days, viewers may read it) is what the Costs page shows; see
[observability](observability.md#costs-and-savings) for how it's worked out. It returns:

- `totals`: `{spent, machines, paid, cloud_equivalent, saved, compared, not_compared_tokens, idle_cost,
  cost_partial}`. `cost_partial` counts the priced requests whose cost is incomplete. When it's above
  0, `paid` and `spent` are lower bounds, and `saved` an upper bound. `models[]` and `by_day[]` carry the same count.
- `machines[]`: `{name, hosts, hourly_cost, since, hours, cost, requests, tokens, busy_ms, per_million, slots,
  utilization, models[{model, requests, tokens, busy_ms, cost, per_million}], days[{day, cost, tokens,
  utilization}]}`. `per_million` and `utilization` are `null` when there's nothing to divide by (no tokens, or no
  `max_concurrent` on its backends).
- `models[]`: `{model, requests, tokens, paid_cost, cost_partial, machine_cost, reference_cost, saved, reference_model}`.
  `reference_cost` and `saved` are `null` for a model with no cloud price. `reference_model` names the configured
  model whose `pricing` the cloud price is, when it is one (omitted otherwise).
- `by_day[]`: `{day, machines, paid, cloud_equivalent, cost_partial}`
- `unassigned[]`: `{host, origins, requests, tokens}`: hosts whose current servers answered requests but are on no
  machine, one entry per host with its servers' URLs in `origins`. Per-token-priced cloud APIs aren't listed.

**`GET /admin/requests`** searches the log on disk, newest first:

| Query parameter | Meaning |
|---|---|
| `from`, `to` | Local days, `YYYY-MM-DD`, inclusive |
| `user`, `model` | Exact match |
| `end_user` | Exact match on the person behind the key |
| `status` | `errors` (status ≥ 400 or an error) or `ok` |
| `q` | Case-insensitive text in error, backend, applied, endpoint, served_by, model, user or status |
| `limit` | Default 100, max 1000 |
| `before` | The `next_before` of the previous page (`TIME|ID`), or an RFC 3339 time (everything that started before it) |

It returns `{records, more, next_before}`. Pass `next_before` as `before` to get the next page. Each page reads
the month files it covers in full: records aren't written in an order a search could stop early
on, so a page is exact, not quick, on a large month.

**`GET /admin/bodies`** returns `{entries: [{id, ts, user, model}]}`, newest first. When a row or
a day file couldn't be read, it also has `partial: true` and `error` (as `/admin/requests` does).
**`GET /admin/bodies/{id}`** returns
`{id, ts, key_id, user, model, endpoint, status, request | request_text, response, reasoning, truncated}`, and for a
streamed answer `streamed: true` and, when its text alone can't tell its choices and calls apart,
`answer`: `[{index, content?, refusal?, calls?: [{type, name?, args?}]}]`, what replays compare.

### Keys

| Endpoint | Body / response |
|---|---|
| `GET /admin/keys` | `{keys: [...]}`; fields below |
| `POST /admin/keys` | `{name, models?, max_concurrent?, daily_tokens?, monthly_tokens?, rpm?, log_bodies?, priority?, expires?, allowed_ips?}` (`priority`: `"interactive"` or `"batch"`; `allowed_ips` accepts up to 100 addresses or CIDRs, with **400** for invalid entries) → `201 {key, id, name, models, max_concurrent}`. **`key` is only returned here.** A `name` has no control characters and is at most 256 bytes (also checked when `keys.json` loads: a longer one refuses the file). |
| `PATCH /admin/keys/{id-or-name}` | Any subset of the create fields, including `name` → `{id, name, models, max_concurrent}`. `expires`: `"30d"`, `"12h"`, a date (`"2026-12-31"`: valid through that day, server time), an RFC 3339 time, or `"never"`/`""` to clear; anything else is **400** `invalid_expires`. `GET /admin/keys` shows `expires` (null: never) and `expired` |
| `DELETE /admin/keys/{id-or-name}` | `{revoked, name}`. Both of a rotated key's tokens stop working |
| `POST /admin/keys/{id-or-name}/rotate` | `{grace?}` → `{key, id, name, prefix, prev_until}`. **The new `key` is only returned here.** The id, name, limits and usage stay. The token the key had keeps working for `grace`: `"0"`/`"now"` (not at all), a duration (`"1h"`, `"90m"`), or days (`"7d"`). The default is `"24h"`, and more than 7 days is **400** `invalid_grace`. A second rotation replaces the previous token. A request with the previous token works as usual, and its answer carries `X-LLModelRouter-Key-Rotated: <until>` and its record `prev_token: true` |
| `GET /admin/actions` | The admin action log, newest first: `{actions: [{time, actor, role?, ip?, action, target?, detail?, ok, status?, error?}]}`. Query: `limit` (default 100, at most 1000), `before` (RFC 3339), `action` (a prefix: `key`, `config.save`, ...) and `q` (text anywhere in an entry). Viewers may read it. See [security](security.md#admin-action-log) |

Key changes answer **404** `key_not_found` for an id or name that names no key, **400** for an invalid change, and
**500** `storage_failed` when `keys.json` couldn't be read or written (a full or read-only disk): nothing changed,
and a key whose revocation failed still works. A config change that couldn't be saved is **500** `storage_failed`
too (it was 400 `invalid_config`).

Fields of each key in `GET /admin/keys`:

| Field | Meaning |
|---|---|
| `id`, `name`, `prefix`, `created` | Identity |
| `models`, `max_concurrent`, `daily_tokens`, `monthly_tokens`, `rpm`, `log_bodies` | Settings |
| `inflight`, `requests_last_minute` | Live activity |
| `tokens_today`, `tokens_month` | Quota counters |
| `last_used`, `tokens_30d`, `cost_30d`, `requests_30d` | Recent use |
| `uncounted_tokens_30d` | What failed attempts that may have run were charged against the key's quotas in those 30 days, besides `tokens_30d` (`tokens_today` and `tokens_month` include it) |
| `allowed_ips` | The addresses the key works from; `[]` is anywhere |
| `batches` | Whether the key may use the Batch API (`POST`/`PATCH` take it too) |
| `rotated`, `prev_prefix`, `prev_until`, `prev_last_used` | When the token was last replaced; while the previous token still works, its prefix, until when, and when it was last used since the router started |

### Configuration

**`GET /admin/config`** returns the config as written. Literal backend keys are replaced with
`"__saved__:<fingerprint>"` (a short hash that identifies the key without revealing it), alert secrets with
`"__saved__"`; `env:` references are shown as written. Fields:

| Field | Meaning |
|---|---|
| `models`, `alerts` | As in `config.json`, with secrets masked |
| `cooldown_seconds`, `max_body_mb`, `request_log_days`, `stream_idle_seconds`, `response_header_seconds`, `queue_seconds`, `max_attempts`, `max_inflight`, `max_buffered_mb`, `max_queue_per_server` | Effective values, including defaults (all can be set with `PUT`) |
| `trusted_proxies`, `tls` | Read-only: set in `config.json` |
| `listen`, `data_dir`, `config_path` | Where it's listening and its files |
| `admin_key_source` | `environment (NAME)`, `config file` or `none` |
| `discovered` | Models found behind each prefix route |
| `discovery_invalid` | Backends (by URL) whose last discovery answer wasn't a usable model list, and why; their previous list is kept |

`GET /admin/config` (and every config change's answer) carries an `ETag`: the version of `config.json` on disk.
`PUT /admin/config` and `POST /admin/config/restore` take it back as `If-Match`: if the file changed
since (another admin, or an edit to `config.json`), the answer is **412** `config_changed` and nothing changes.
The file is checked again as the change is saved: one edited after the change was read from it is
**412** `config_changed` too, rather than overwritten with a copy from before the edit.
Without `If-Match` a change applies as before; the dashboard always sends it, so an edit from an older view can't
undo another admin's.

**`PUT /admin/config`** accepts any subset of these fields:

| Field | Meaning |
|---|---|
| `models` | Replaces the whole list |
| `cooldown_seconds` | 1–3600 |
| `max_body_mb` | 1–1024 |
| `request_log_days` | 1–90 |
| `stream_idle_seconds`, `response_header_seconds` | 1–86400 |
| `queue_seconds` | 1–3600 |
| `max_attempts` | 1–20 |
| `max_inflight` | 1–100000 |
| `max_queue_per_server` | 1–100000 |
| `max_buffered_mb` | 1–65536 |
| `alerts` | The alerts block |
| `clear_alerts` | `true` turns alerts off |
| `machines` | Replaces the whole list |

- Send the `"__saved__:<fingerprint>"` value back to keep an existing backend key; it restores exactly that key,
  even if the model or URL was renamed. A bare `"__saved__"` (older clients) is accepted only when that model and URL
  have exactly one saved key; otherwise it's 400 `saved_key_ambiguous`. A key is never guessed from the URL alone.
- `env:` references must point at variables that are set, or the save is refused (400 `env_ref_not_allowed` for
  names the admin API may not use: see [security](security.md)).
- The request is validated as a whole. On success the router saves the previous file to history, writes atomically
  (mode 0600), reloads, and returns the new `GET` view. On failure it returns 400 with the reason and leaves the file
  untouched. A valid change the router can't apply now (moving a busy server to another `resource_group`) is
  **409** `config_busy`: the file is put back as it was, so the change doesn't apply later by itself; retry once
  the server is idle. History restore behaves the same.
- `listen`, `data_dir` and `admin_key` can't be changed through the API.

| Endpoint | Body / response |
|---|---|
| `POST /admin/backends/probe` | `{url, api_key?, model?}` → `{ok, latency_ms, status, models[], error?, warning?}`. It calls `GET {url}/models` with a 5s timeout. Send the saved `api_key` value from the config view to test with a saved key. Redirects aren't followed. |
| `POST /admin/reload` | Re-reads `config.json` → `{reloaded, models}` |
| `GET /admin/config/history` | `{keep: 20, versions: [{id, time, models, added, removed, valid}]}`, newest first. `added` and `removed` describe what restoring would change. |
| `GET /admin/config/history/{id}` | That version, with secrets masked |
| `POST /admin/config/restore` | `{id}` → saves the current config to history, restores that version (keeping the current `admin_key`, `listen` and `data_dir`), reloads, and returns the new config view |
| `POST /admin/alerts/test` | Sends a test alert with the saved settings → `{ok, error?}` |

### Playground

| Endpoint | Notes |
|---|---|
| `GET /admin/v1/models` | Every model, including discovered ones |
| `POST /admin/v1/{path}` | Same as `POST /v1/{path}`, run as `admin · playground` (no limits or allowlist) |

The Playground endpoint also returns routing details as headers; they're never sent on `/v1` (except
`X-LLModelRouter-Applied`, which every response gets when it applies):

| Header | Meaning |
|---|---|
| `X-LLModelRouter-Route` | The model route that answered |
| `X-LLModelRouter-Upstream-Model` | The model name sent upstream |
| `X-LLModelRouter-Backend` | The backend URL |
| `X-LLModelRouter-Applied` | Parameters that were applied, if any |
