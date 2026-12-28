# Operations

## Ways to run it

| Option | When to use it |
|---|---|
| **Docker Compose** (`docker-compose.yml`) | The default. It builds a `scratch` image and uses the `unless-stopped` restart policy. |
| **systemd + binary** (`deploy/llmodelrouter.service`) | No Docker. One static binary with a hardened unit. |
| **Foreground** | `./llmodelrouter serve`, for trying things out |

### Docker Compose

Start in a dedicated clean source directory on Linux with Docker Compose and Go installed.
Use a non-root account with Docker access. Compose mounts the **whole directory writable**
at `/app`, including ignored files, so keep unrelated files and secrets elsewhere.
The image defaults to UID/GID 1000. Match the host owner before starting because `init`
writes a private configuration and updates need write access to the directory.

```sh
export LLMODELROUTER_UID="$(id -u)" LLMODELROUTER_GID="$(id -g)"
go run . init
```

Save the admin key privately. For a local trial, set `listen` in `config.json` to
`127.0.0.1:4000` first. Compose uses host networking. The default `:4000` binds on
all host interfaces. Keep the UID and GID exports for every Compose invocation or
persist their numeric values in the private `.env` file.

```sh
DOCKER_BUILDKIT=0 docker compose build && docker compose up -d
docker compose ps
curl -fsS http://127.0.0.1:4000/health
```

A fresh empty configuration can be healthy while `/ready` returns 503. Add a reachable
model through the dashboard, then check `/ready` and send a test request.
For a pre-existing setup, keep the config and data, check ownership and skip `init`.

Other Compose settings

- Sets `TZ` to control day boundaries for dashboards and quotas. Change it to your timezone.
- Loads an optional `.env` for `env:NAME` secrets.
- Defaults to a 2 GiB memory limit and a 130 second stop grace period.

`DOCKER_BUILDKIT=0` uses the classic builder, which also works on hosts without the buildx plugin.

### systemd

See the comments at the top of [`deploy/llmodelrouter.service`](../deploy/llmodelrouter.service). It uses a dedicated
user, `ProtectSystem=strict`, and write access only to `/var/lib/llmodelrouter`. `systemctl reload llmodelrouter`
sends `SIGHUP`, which reloads the config.

## The `gw` helper

[`deploy/gw`](../deploy/gw) is a small wrapper for a Compose deployment. Install it with
`cp deploy/gw ~/.local/bin/`. It assumes `~/llmodelrouter`; set `MR_DIR` otherwise.

| Command | Does |
|---|---|
| `gw status` | Container state (with Docker's `healthy`/`unhealthy` from the healthcheck) + `/health`. Also a warning when the TLS proxy's `proxy/Caddyfile` was made from an older template (apply it with `gw proxy`), as after `gw rebuild` |
| `gw logs` | Follow the logs |
| `gw restart` / `gw stop` / `gw start` | Container lifecycle |
| `gw rebuild` | Rebuild the image from the source, **wait until no requests are in flight** (up to 10 minutes, using `/health`), then restart. Long model answers aren't cut off by a deploy. If the router is running but `/health` can't be read three times in a row, it stops instead of restarting blind (`GW_FORCE=1 gw rebuild` overrides); a stopped router restarts at once. |
| `gw edit` | Open `config.json` in `$EDITOR`. It hot-reloads within 2s. |
| `gw key add NAME` / `gw key list` / `gw key revoke NAME` / `gw key rotate NAME -grace 24h` | Manage keys inside the container (rotate). Each change is in the admin action log (the Activity page) |
| `gw admin` | Print the admin key |
| `gw backup` | Save `config.json`, the data directory and `.env` to `~/llmodelrouter-backups/llmodelrouter-YYYY-MM-DD-HHMMSS-PID-MODE.tgz` (the name has the host's date). The data directory is the one `data_dir` names (resolved as the container sees it; one outside the project is refused), not always `./data`, and only the newest `GW_BACKUP_KEEP` archives (60 by default; 0 keeps all) are kept. The archive also holds `backup-manifest.json`, with when the backup started, for the restore drill |
| `gw proxy --local` / `gw proxy DOMAIN` / `gw proxy --status` / `gw proxy --stop` | The TLS proxy for callers on the internet (Caddy, only `/v1` and health checks published): see [production](production.md#setting-up-the-proxy) |

## Updating a remote host from a development machine

Start from a clean, reviewed commit. Inspect the archive manifest before transfer.

```sh
git archive --format=tar HEAD > ../llmodelrouter-source.tar
tar tf ../llmodelrouter-source.tar
```

Transfer that archive over an authenticated channel and extract into a new directory.
Keep credentials and state on the target. Never send a working tree containing ignored
files. Follow [upgrades](#upgrades) for backup and rollback. Verify ownership, health,
readiness and a test request before switching traffic. Keep the previous build and
backup available until recovery has been verified.

## Backups

Everything worth keeping is in `config.json`, `data/` (keys, usage, sessions, config history, logged bodies) and,
when secrets are kept as `env:NAME` references, `.env` (or wherever those variables are set: restore them too, or the
router won't start).

```sh
gw backup                                   # Compose deployments (includes .env when present)

# Anywhere else: stop the router first, then, from the project directory
(umask 077; mkdir -p ~/llmodelrouter-backups &&
  tar czf ~/llmodelrouter-backups/llmodelrouter-$(date +%F).tgz config.json data $( [ -f .env ] && echo .env ))
```

Keep archives outside the source tree, as both do (`~/llmodelrouter-backups`, mode 700): they hold the admin key,
API key hashes, `.env` secrets and logged bodies, and one in the tree is a `git add` away from a commit
(`.gitignore` covers `llmodelrouter-*.tgz` and `llmodelrouter-backups/`, but not every name).

`gw backup` leaves out `data/files`, the Batch API's uploads and results: temporary, possibly large, and
deleted after `batches.retention_days`. The batch records are kept.

`gw backup` also writes `data/last-backup.json`; the Advisor's "No recent backup" advice reads it. A weekly cron
entry keeps it quiet: `0 3 * * 0 $HOME/.local/bin/gw backup`. If you back up some other way, write the same file
(`{"time":"<RFC 3339>","file":"<archive>"}`) afterwards.

`gw backup` archives the files as they are while the router runs: it isn't one consistent snapshot. Each file is
whole (they are replaced atomically), but a key change or a usage record written during the archive may be in one
file and not another, and records still queued in memory aren't in it. For a consistent backup use
`gw backup --consistent`: it waits for open requests, stops the router, archives, and starts it
again. Restore paid accounting (usage and `data/ledger.jsonl`) from one of those. The marker records which kind it
was (`"mode": "live"` or `"consistent"`), and the archive name ends in it. A router the backup stopped
is started again however the backup ends (a failed archive, a marker it can't write, Ctrl-C); the exit status is the
archive's, and a restart that fails is reported separately. A router that wasn't running is left stopped.

**Restore** into an empty private directory. Extracting over live files can mix keys
and usage records from different points in time.

1. For a Compose backup, follow the offline restore drill in the [production guide](production.md)
   before a cutover. Only use a trusted archive.
2. Isolate traffic and stop the service. Preserve the current configuration, secrets, data
   and matching executable together for rollback.
3. Extract the archive in a fresh private directory. Review `config.json`, the configured
   `data_dir` and any `.env`. Restore the matching files as a set, checking ownership
   and permissions. Supply any missing environment secrets separately.
4. Start the restored instance in isolation. Check health, readiness, accounting and the
   following items before reopening traffic.

- **Keys:** a key revoked or rotated after the backup is valid again. Revoke it again before reopening to callers.
- **Batches:** `gw backup` leaves out `data/files`. An unfinished batch in the backup finds no results and ends
  `failed` (`results_lost`) instead of running its requests again; tell its owner to resubmit what they still need.
- **Version:** restore with the version that wrote the backup, or a newer one. Data files are forward-compatible,
  not backward: an older router may not read what a newer one wrote.

To undo a **config change** you don't need a backup: use Settings → Config history → **Restore**, which keeps the
last 20 versions automatically. A version whose `env:` references the current config wouldn't accept
from an edit (see [security](security.md)) isn't restored (**400** `env_ref_not_allowed`): edit `config.json` for that.

Keep **one config writer at a time**. A dashboard save (or restore) checks that the file hasn't changed since the
editor loaded it, then replaces it; an edit saved outside the router (`gw edit`, a script, a deploy) in the moment
between is overwritten. Saves made through the dashboard or admin API are checked against each other; edits by hand
are not. Don't script edits to `config.json` while someone may be saving in the dashboard: use the admin API
(`PUT /admin/config` with the version it read) for automation.

## Keeping model servers and clocks healthy

The [Advisor](advisor.md) watches for two host problems the router can't fix itself:

- **Model servers that die and stay down** (`unsupervised`). Run vLLM or llama-server under a supervisor, for
  example a systemd unit:

  ```ini
  [Service]
  ExecStart=/opt/inference/start.sh
  Restart=always
  RestartSec=10

  [Install]
  WantedBy=multi-user.target
  ```

  Or a container with `restart: unless-stopped`. A server stopped on purpose should be disabled in the router
  (Models → Disable), so neither routing nor the advisor expects it.
- **Clocks** (`clock`). Keep NTP on everywhere (`timedatectl set-ntp true`). A board without a battery-backed clock
  (a Jetson or a Raspberry Pi) boots with a stale time: enable `systemd-time-wait-sync.service` and start Docker/the router after
  `time-sync.target`, so records aren't stamped with the wrong time.

Readiness recovers without client traffic, so a load balancer that stops sending requests to a
router that isn't ready doesn't keep it out for good: a backend whose key was refused (401) is ready again once
its cooldown is over and its server lists models for that key (checked every 15 s), or, for a provider that won't
let the key list models, once a 1-token test request succeeds if the backend sets `auth_probe` (otherwise send one
real request to bring it back), and a usage file that
couldn't be written is reopened every 5 s, which brings back priced models once the disk works again.

## Running it for a team

The defaults suit one person on a trusted network. Before more people (or agents) share it:

- **Limit each GPU server:** `max_concurrent` on every backend, at the engine's parallel sequences (llama.cpp
  `--parallel`, vLLM `--max-num-seqs`); a request with `n` > 1 (or a completions batch) counts once per sequence, and one asking for more than the limit is refused (400 `too_many_generations`) unless a fallback can take it. Extra requests then wait in the router (`queue_seconds`, at most
  `max_queue_per_server` per server) instead of piling onto the GPU. The Advisor's `unbounded` item lists models
  without it. `llmodelrouter_server_*` metrics show each server's load against its limit. Several URLs on one GPU
  (two engines on different ports): give them the same `resource_group` so they share the limit.
  `require_limits` (on unless set to `false`) refuses a config without them, with
  `max_generation_seconds` and `max_request_seconds`, so a later edit can't drop them.
- **Run one router per GPU fleet:** capacity (`max_concurrent`, queues), RPM, quotas, health and stored-state
  ownership are kept in one process. The data directory's lock stops a second router on the same directory, but two
  routers with their own directories each admit the full `max_concurrent` to the same GPU (16 + 16 = 32), and each
  key gets its full quota in both. For availability, run one active router (with a standby that is started only when
  the first stops), not several at once.
- **Mixed backends:** mark what each can't do (`unsupported`: tools, vision, structured output) and its
  `context_tokens`, so such requests go to a backend (or fallback) that can serve them.
- **Logs and retention:** `log_format: "json"` for a log pipeline; `usage_retention_months` to bound the usage
  files on disk. Closed months are summarized (`usage-YYYY-MM.sum.json`), so a start doesn't re-read them.
- **Bound every answer:** a `max_output_tokens` ceiling per model, and `max_generation_seconds` (e.g. 900) so a
  looping stream can't hold a slot forever.
- **One key per person or agent,** with `max_concurrent` (or rely on `key_share`) and, where it matters,
  `daily_tokens`/`monthly_tokens`. Quotas count requests in flight, but stay soft (see keys-and-limits.md).
- **Keep prompts out of logs:** leave `error_detail` at `"class"` (the default); turn on body logging per key only
  when needed (`request_log_days` bounds it).
- **Network:** listen on a private address or behind TLS (`tls_cert`/`tls_key`, or a terminating proxy with
  `trusted_proxies`); the admin key is full control, including probing any URL from the router's network.
- **Alerts** (Settings → Alerts), so an outage reaches someone.
- **One router per set of backends:** limits, quotas and the retry budget are per process; two routers in front of
  the same GPUs each allow the full amount. And one router per data directory: keys, sessions and usage files are
  written by one process, and a second one sharing them would keep its own (stale) copy in memory. A
  second router on the same data directory refuses to start (`data/router.lock`, held while the first runs).
- **Healthcheck address:** `llmodelrouter healthcheck` asks `/health` on the address in `listen` (127.0.0.1 when it
  listens on every interface), so a router bound to one private address or to `[::1]` is checked where it answers.
  A config the router would refuse (a bad edit, while the router runs its last good one) still gives
  its `listen` (and `tls_cert`) to the check, and a config file that can't be read or isn't JSON fails the check
  (`unhealthy: config: …`) rather than asking 127.0.0.1:4000, where another service could answer. The router records what it bound at start in `data/listening.json` (address, scheme, a random instance id), and the
  check asks there and wants that instance in the answer: a `listen` or TLS edit, which waits for a restart, no
  longer moves the check, and another process that took the port doesn't pass. The same record, with
  the data directory, is also kept beside the config (`.config.json.applied`), which a `data_dir` edit can't move;
  the check reads it first, then `listening.json`, then the config. `llmodelrouter datadir [-pending]` prints the
  running router's data directory from it (confirmed by its instance answering; with `-pending`, exit 3 while a
  `data_dir` edit waits for a restart): `gw backup` backs up that directory. `llmodelrouter inspect [-days 60]`
  loads a config and its data directory as a start would (keys, usage replay, ledger recovery,
  accounting integrity) and prints the usage per day, the keys and the accounting state as JSON, without listening
  or contacting anything: the restore drill checks an archive with it.

For a complete starting point, review [the team example](../deploy/config.team.example.json).
Set the referenced secrets and replace backend addresses, limits and model names before use.
For a loopback exercise, use the [local configuration](configuration.md#complete-example).

## Upgrades

1. `gw backup`.
2. Update the source and run `gw rebuild`. Or replace the binary and restart the service (keep the old binary).
3. Check the version: Settings → Server, or `GET /admin/status`.

Data files are forward-compatible: new fields are optional, and older records simply lack them. They aren't
guaranteed backward-compatible, so a **rollback** is the previous version together with the backup taken just before
the upgrade (restored as above), not the old binary on the new data. For Compose, rebuild the previous source; for
systemd, put back the old binary.

**Restarts and open requests:** on SIGTERM the router stops accepting connections and waits up to 60 seconds for open
requests. The Compose file sets `stop_grace_period: 130s` so Docker doesn't kill it first. Answers longer than that are
cut off, which is why `gw rebuild` waits for `inflight` to reach 0 first.

**Compose settings:** a healthcheck (`/llmodelrouter healthcheck` every 30s) and log rotation (10 MB × 3 files, since
the router logs one line per request).

## Changing the admin key

Edit `admin_key` in `config.json` (or the environment variable it points to). The change reloads within 2 seconds,
**every admin session ends**, and everyone has to sign in again with the new key. API keys aren't affected.

## Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| Web interface says "Router unreachable — retrying" | The router is down or restarting. Run `gw status` and `gw logs`. |
| Signed out unexpectedly | The session expired (12h without "remember"), the admin key changed, or someone clicked "Sign out everywhere". Sign in again. |
| A backend shows **Down** | The health check can't reach it. Check that the server is up and the URL includes `/v1`. The error is on the Models page row and the Backends card. |
| A backend shows "No engine metrics" | The server has no `/metrics` (Ollama, cloud APIs, or llama.cpp without `--metrics`). That's fine: health is checked through `/v1/models`. |
| `404 model_not_found` | The name doesn't match an exact model or a prefix route. Check `/v1/models` with the same key. |
| `404 model_not_found` for a model that exists | The key's allowlist doesn't include it (Keys → Edit); that is answered like an unknown model. The process log's request line says "model not in this key's allowlist". |
| `400 max_tokens_required` | The key has token quotas and the model has no `max_output_tokens`: the client must send `max_tokens`, or set a ceiling on the model. |
| `"durable": false` in a key or sign-out answer | The change is in effect, but the data directory couldn't be synced: a power loss could undo it until the retry (every 30 s) works. `/admin/status` `storage.dir_syncs_owed` counts what is waiting. |
| `503 usage_storage_failing` | Usage records can't be written (disk full or failing: see storage in `/admin/status`), so models with a price aren't served until one is written again. Free the disk; models without a price keep working. |
| `429 quota_exceeded` | The key hit its daily or monthly token quota or requests per minute. See `Retry-After`, or raise the limit. |
| `502 upstream_unavailable` | Every backend (and fallback) failed. The message holds the last error. |
| `503 model_unavailable` | Every backend is disabled. Enable one on the Models page, or add a fallback. |
| `503 backend_down` | Every backend for the model is failing its health check (the message says which host, since when and why). Fix the backend, or add a fallback model. |
| Replies cut off, many "Hit token limit" on the Backends page | A reasoning model is using up `max_tokens`. Add a `max_tokens` default or turn thinking off for that model. |
| Requests show as amber **Client left** | The client disconnected mid-stream, for example because the user pressed stop or a script didn't read the stream. Tokens show with a `~`: they're estimated because usage never arrived. |
| Edits to `config.json` are ignored | The edit is invalid. The log says `config reload failed (keeping previous config): …`. |
| Dashboard days look shifted | Set `TZ` in `docker-compose.yml` (day boundaries use the server's local time). |
| Browser can't copy with the Copy buttons | Plain-HTTP pages can't use the Clipboard API. The interface falls back automatically; if that's blocked too, select and copy manually. |
