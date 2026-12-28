# Replay, compare and feedback

Two ways to judge a model on your own traffic before you switch to it: run requests you already logged
again on another model and compare the answers, and let apps report what people thought of the answers they got.

## Replay and compare

Replays use the **body log**: requests of keys with request logging on (`log_bodies`), kept for `request_log_days`
(default 7). To build a set to replay, turn on logging for a key that uses the model for a while. Nothing else is
captured.

- **One request.** On the Requests page, open a logged chat or completions request and choose **Replay against…**,
  then a model. The request is sent again to that model, as it was logged but not streamed, and the two answers are
  shown side by side. The words each answer lacks are marked, with latency, output tokens and finish reason. API:
  `POST /admin/replay {body_id, model}`. A logged request past `request_log_days` is **404**, even while its day's
  file is still kept.
- **A set.** On the **Replays** page, choose the last N (up to 500) logged requests of a model and a model to run them
  on. They're replayed in the background, two at a time, at batch priority. One job runs at a time: starting another
  while one runs is **409** `replay_running` (each job holds its requests in memory). The job shows, for
  the originals and the replays:
  - requests, errors, latency p50/p95, mean output tokens, and the cut-off and empty rates;
  - how many answers came back identical, and the share of words the two answers have in common on average (both
    compare the whole answers, their text and tool calls, not the 16 KB kept for reading). A streamed
    original and its (buffered) replay are compared in the same form, so equal tool calls match.
    An answer given as a list of content parts is compared by its text and refusal parts, and other parts as they
    are; with several choices, where each ends counts too. A streamed answer is logged per choice and per tool call, so choices or parallel tool calls
    that arrive interleaved compare equal to the same answer sent whole (requests logged before then
    with several streamed choices can still compare different). Choices are compared by their `index`, not the
    order a backend sent them in, up to 256 per request; a stream with an index past that isn't logged in full,
    so it isn't replayed. A streamed answer is compared by its text as it is, even when that text is itself a JSON
    response (before, a buffered answer's choices sent out of order compared different, more than 64
    streamed choices were mixed together, and such text was read as the response it looked like). Whether two
    answers are identical is decided by each choice's content, refusal and calls (type, name and arguments) as
    separate values, not by the logged text, where a call or a choice's end is written as a `[tool call …]` or
    `[choice N]` line. A refusal is the same whether sent as the message's `refusal`,
    as a refusal part of its content, or streamed. A streamed
    answer that needs it is logged with that record
    (`answer`). Older requests whose text has such lines are still compared by their text. Words
    shared is measured on the text;
  - each pair side by side.

  API: `POST /admin/replays {model, target, count}`, `GET /admin/replays`, `GET /admin/replays/{id}` (with its items),
  `POST /admin/replays/{id}/cancel`, `DELETE /admin/replays/{id}`. A job whose file can't be deleted is stopped and
  kept, and the delete answers **500** `storage_error`, so it can be tried again. A job is saved before anything is replayed: one
  that can't be saved is **500** `storage_error` and nothing runs, and a body log file that can't be read is **500**
  `storage_error` too, not `nothing_to_replay` (nor a job run on the files that could be read). A later save that
  fails (progress, or blanking an expired request) is tried again hourly until it works. A job file (or the
  `replays` folder) that can't be read at startup is read again hourly until it can, and then its retention applies. A single
  replay (`POST /admin/replay`) of a request whose day's log can't be read is **500** `storage_error` too, not
  **404**.

Details:
- Replays run as `(replay)`: no key's quota is used, and they're recorded with `variant: "replay"` and `replay_of` (the
  logged request's id). The target model's own backends, parameters, limits and pricing apply, so a paid target costs
  money.
- Only chat and completions requests are replayed, and only those logged whole: a request or answer over the body
  log's 256 KB limit was cut short and is skipped. A row of the log that can't be read (damaged, or without an `id`,
  as the request list counts it) is passed over when a
  job picks its requests, and counted in the job's `unreadable`, shown on the Replays page, since it may have been
  one of the newest. A job that finds nothing readable says how many rows it couldn't read.
- The originals' latency and tokens are logged with their bodies. Older logged requests show the answer
  only.
- Jobs hold prompts and answers, so they're admin only (a viewer can't open them). Each request's prompt and answers
  are blanked (`expired`) when the logged request they came from passes `request_log_days`, in a running job too, and
  one not replayed yet isn't (it counts as `skipped`, shown next to the job's progress, and not in
  either side's figures). Logged requests already past it aren't picked for a job at all, so its `total` is what it can replay, and a job's page checks this when it's opened, not only
  hourly. A finished job is deleted `request_log_days` after it was created
  (checked at startup and hourly). Each answer kept is at most 16 KB
  (`clipped` when cut). A job is `done` when every request was replayed or `skipped`; one the router stops first is marked
  `interrupted`, and cancelling a job that has ended returns its status. Starting, cancelling and deleting jobs, and
  single replays, are in the action log.
- A replay's `served_by` is the model (route) that answered when it isn't the target (a fallback or the canary), as on
  the original side; `upstream_model` is the name its backend was sent.
- "Words shared" is the overlap of the two answers' words (Jaccard), a quick sign of how far a model drifts from the
  other, not a measure of quality. Read the pairs.

## Feedback

An app reports how good an answer was:

```http
POST /v1/feedback
Authorization: Bearer sk-mr-...
{"request_id": "req-3f9a1c0d2b7e4f60", "rating": 1, "comment": "exactly right"}
```

- `request_id` is the `X-Request-Id` of the answer. The router returns it on every answer; a client may also choose it
  by sending its own `X-Request-Id`.
- `rating` is `1` (good) or `-1` (bad). `comment` is optional, at most 2,000 characters.
- A key rates only its own requests from the last 7 days, and of those only the last 200,000 since the
  router started. Other ids are **404** `request_not_found`. A second rating of the same request replaces the first.
- Each rating is tied to what served the request: the model, a fallback (`served_by`) or its canary. The Experiments
  page shows a model's ratings next to its canary's, and a **Feedback** card lists ratings per model and the latest
  comments, for the last 7 days. API: `GET /admin/feedback?days=7` gives `{summary, recent}`.
- Ratings are kept 90 days in `data/feedback.jsonl`, then deleted from it (hourly). A damaged line in the file is
  skipped at startup and the ratings after it still load. If the file can't be opened or read to its end, it is
  left as it is (logged, never rewritten) and read again hourly; once it's read whole, its ratings show and the
  expired ones are deleted. New ratings are still added meanwhile. A rewrite that fails (a folder that can't
  be written) is tried again hourly until it works.
