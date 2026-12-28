# Batch API

Run large offline jobs on your GPUs' spare time with OpenAI's Batch API. A client uploads a JSONL file
of requests and creates a batch. The router runs each request itself, as the client key's own request at batch
priority, behind interactive work. The client downloads the results when the batch is done. OpenAI's SDKs work
unchanged:

```python
from openai import OpenAI
client = OpenAI(base_url="http://router:4000/v1", api_key="sk-mr-...")

f = client.files.create(file=open("requests.jsonl", "rb"), purpose="batch")
b = client.batches.create(input_file_id=f.id, endpoint="/v1/chat/completions", completion_window="24h")
# ... later
b = client.batches.retrieve(b.id)
if b.status == "completed":
    results = client.files.content(b.output_file_id).text
```

Each line of the input is one request:

```json
{"custom_id": "req-1", "method": "POST", "url": "/v1/chat/completions", "body": {"model": "qwen", "messages": [{"role": "user", "content": "..."}], "max_tokens": 500}}
```

## Turning it on

A key needs **Batch API** turned on: the checkbox in the key editor, `"batches": true` through the admin API, or
`llmodelrouter key add NAME -batches`. Other keys get **403** `batches_not_enabled`. It's off by default because uploads
are stored on the router's disk.

## How a batch runs

- **Validating.** The input is checked line by line. Each line needs:
  - valid JSON;
  - a unique `custom_id`;
  - `method` `POST`;
  - a `url` equal to the batch's endpoint;
  - a `body` with a `model`, and no `stream`;
  - at most `max_body_mb` (the largest request the router accepts; `line_too_large`).

  There can be at most `max_requests` lines. Any problem fails the batch, with `errors.data` naming the line (the first
  100 problems). One input is validated at a time, router-wide; other batches wait as `validating`.
- **In progress.** Requests run at most `batches.max_inflight` at a time router-wide (default 4), round-robin over
  batches, oldest first.
  - Each request is a normal request of the key: its model access, quotas, requests per minute, `max_concurrent` and
    pricing apply, and so do the model's routing, fallbacks, canary and limits.
  - Requests run at batch priority whatever the key's own priority is, so a busy server serves interactive requests
    first.
  - Records carry `batch_id` and `custom_id`.
- **Retries.** A transient refusal (server busy, router full, the key's rate or concurrency limit, a gateway error) is
  tried again after a backoff of 5 s up to 2 min, while the batch's window lasts. A request that gets a gateway error
  (500, 502, 504) is sent at most 3 times in all. A 503 or 429 doesn't count toward the 3: from a local engine or the router it refuses work that hasn't started. Each send can itself fail over
  within the router's retry budget, as any request does. A 429 from a backend (not the router's own limits) is retried
  only for a request that is safe to send twice (below); one that isn't goes to the error file (a
  provider's gateway can answer 429 after the work, as the router's own failover already assumed).
- **Not sent twice.** A request that isn't safe to send twice (a chat completion with `store: true`, or any on an
  OpenAI-hosted backend without `store: false`) and that failed after its backend may already have carried it out
  isn't sent again: it goes to the error file. On a model with a price that is any 5xx, a 503 included (a provider's
  gateway can answer one after the work); on a local one, a gateway error.
  The router's own failover follows the same rule.
- **Over the key's token quota.** The batch pauses until the quota resets (the time in `Retry-After`), then goes on.
  The Batches page shows it as paused.
- **Results.** A request that succeeded goes to the output file:
  `{"id", "custom_id", "response": {"status_code", "request_id", "body"}, "error": null}`. Any other answer goes to the
  error file, with its `response` and an `error: {code, message}`. Both are the key's files, with purpose
  `batch_output`, named in the batch's `output_file_id` and `error_file_id`.
- **Window.** A batch has 24 hours (`completion_window: "24h"`). Requests not run by then are written to the error file
  as `batch_expired`, and the batch ends `expired` with what it has.
- **Cancelling.** `POST /v1/batches/{id}/cancel` (or Cancel on the Batches page) stops sending requests. The ones in
  flight finish, and the batch ends `cancelled` with its results so far. If the cancellation can't be saved (a disk
  error), the answer is **500** `storage_error`: the batch has stopped sending, but only until the router restarts, so
  cancel it again once the disk works.
- **A revoked or expired key.** The batch ends `failed`, and its unsent requests go to the error file.
- **Storage.** A request counts as completed or failed only once its result is written. Results count
  against the key's `key_storage_mb` while the batch runs. A batch whose key's files reach it ends `failed`
  (`storage_limit`), and one that finds the disk nearly full ends `failed` (`insufficient_storage`). Its unsent
  requests go to the error file. The answers of requests already running are still kept, so a key can go over its
  limit by up to `max_inflight` answers plus the error file's lines for the unsent requests. Leave that much room on
  the disk. If a result can't be written at all (a disk error), the batch stops and ends
  `failed` (`storage_error`) with the results it stored. A request not in either file wasn't run, or its result was
  lost.
- **Finalizing.** When a batch ends, its status is `finalizing` while its output and error files are published. The
  files' ids are saved first, so a restart during this step finishes publishing and doesn't run any request again. A finalizing batch can't be cancelled. If a result file is gone by then (removed by hand, or a
  backup restored without `data/files`, which `gw backup` leaves out), the batch ends `failed` with `results_lost`
  and whatever files remain; its requests aren't run again. Each file is also checked against the batch's counts when it ends: one removed, emptied or cut short before then
  ends it the same way. The check reads every line: a line that isn't a result of its kind (a 2xx
  answer in the output file, an error in the error file), a file it can't read, or a `custom_id` that isn't in the
  input, is repeated, or appears in both files fails the batch too, as does any request in neither file. A checksum
  of each file is saved with its id, and the published file must still match it, including when a restart finishes
  publishing (a batch left finalizing by an older version is checked against its input file instead). A failed
  batch keeps what is left of its files, unchanged, for you to reconcile. The check reads each result file twice,
  and other batches wait meanwhile, which takes longer for large results. Results of a batch whose record is gone
  are deleted by the hourly cleanup.
- **Restarts.** An unfinished batch continues after a restart. Requests already in its output or error file aren't sent
  again. A request that was running when the router stopped runs again: requests run at least once. A last line cut
  off by the stop is dropped. If either file can't be read back otherwise (a line that isn't a result, a read error,
  and a `custom_id` not in the input or seen twice, or fewer results than the batch had counted),
  nothing more is sent: the batch ends `failed` (`storage_error`) with both files as they were, for you to reconcile. An input file
  that can't be read to its end fails the batch too, instead of running the part read.

## Endpoints

| Method and path | |
|---|---|
| `POST /v1/files` | Multipart `file` and `purpose=batch`. At most `max_file_mb`. The room is reserved before the upload is written: its `Content-Length`, or `max_file_mb` when it isn't sent. **413** `file_too_large`, **413** `storage_limit` (the key's files, the results of its running batches and its other uploads in progress would pass `key_storage_mb`), **507** `insufficient_storage` (the disk is nearly full: under 5% or 1 GB free), **408** `request_timeout` (the upload took longer than `max_upload_seconds`, or paused for 30 s) |
| `GET /v1/files` | The key's files, newest first (`order=asc`, `purpose`, `after`, `limit`) |
| `GET /v1/files/{id}` · `/content` | A file's metadata, or its contents |
| `DELETE /v1/files/{id}` | **409** `file_in_use` for the input of an unfinished batch. A delete and a batch created from the same file at the same time never both succeed |
| `POST /v1/batches` | `{input_file_id, endpoint, completion_window: "24h", metadata?}`. `endpoint` is `/v1/chat/completions`, `/v1/completions` or `/v1/embeddings`. At most `max_active_per_key` unfinished batches per key (**429** `batch_limit`) |
| `GET /v1/batches` · `/{id}` | The key's batches, newest first (`after`, `limit` up to 100), or one |
| `POST /v1/batches/{id}/cancel` | Cancel |

A key sees only its own files and batches. Another key's id is **404**. Responses, audio and images can't be batched
(stored state, multipart).

Admin: `GET /admin/batches` (every key's, with `key_name` and `paused_until`), `POST /admin/batches/{id}/cancel` and
`DELETE /admin/files/{id}`. The last two are in the action log. The dashboard's **Batches** page lists them with their
progress.

## Settings

```json
"batches": {
  "max_inflight": 4,          // batch requests at once, router-wide (1-64)
  "max_file_mb": 200,         // one upload (1-2048)
  "max_requests": 50000,      // requests in one batch (1-1000000)
  "key_storage_mb": 1024,     // all of one key's files (1-1048576)
  "max_active_per_key": 10,   // a key's unfinished batches (1-1000)
  "max_response_mb": 16,      // one request's answer kept (1-256); larger ones are errors
  "retention_days": 7         // files and finished batches are deleted after (1-365)
}
```

## Storage and backups

Files are in `data/files` (0700; files 0600), and batch records in `data/batches`. Files are deleted `retention_days`
after they were created, and finished batches (with their results) `retention_days` after they ended. They hold
prompts and answers: see [security](security.md#what-the-router-stores).

`gw backup` leaves `data/files` out, since it may hold gigabytes of temporary data, and keeps the batch records. A
router restored from a backup lists those batches, but their files are gone.

## Metrics

- `llmodelrouter_batch_requests_total{result}`: `ok`, `failed`, `retried`, `expired`.
- `llmodelrouter_batches{status}`.
- `llmodelrouter_batch_files_bytes`.
