# Production: callers on the internet

**Pending deployment verification.** Keep this candidate private while testing the proxy,
network boundaries, workload limits and recovery. Selecting `-profile internet` alone
does not establish readiness for public traffic.

This is the profile for running the router where callers you don't control reach it: one router host,
restarted by Docker when it stops, behind a TLS reverse proxy, with soft token quotas. It collects the settings the
other pages describe one by one, and says what this deployment does and doesn't promise.

## Expected behavior and limits

| Expected behavior | Operational limits |
|---|---|
| Each key is held to its own concurrency, rate, quotas and models | Token quotas are budgets checked against estimates, not hard limits: requests running together can go over by their estimates' error ([keys-and-limits](keys-and-limits.md)). Set spending limits at cloud providers too |
| Backends get at most their `max_concurrent`; the rest wait in a bounded queue or get 429/503 | One router: if its host is down, the API is down until it restarts. Two routers would each give out the full capacity and quotas ([operations](operations.md)) |
| `media_urls: "none"` restricts recognized media fields. Enforce backend egress policy separately. The example proxy excludes the dashboard, admin API and metrics | History searches read the month's file in full: fine at tens of thousands of requests a month, slow near millions |
| Priced and quota-bound work is journaled before it is sent and recovered after a crash | No distributed tracing (OpenTelemetry); request and trace IDs are logged and passed on |

## Layout

```text
internet ──443──> Caddy (TLS, /v1, /health, /ui/me.html) ──> 127.0.0.1:4000 router ──> backends
LAN ──────────────────────────────────────────────────────────> HOST:4000 router (dashboard, admin, testing)
```

- Forward only 80 and 443 from the internet to the router host (80 only for Caddy's certificate challenge). Port 4000
  stays on the LAN: that's where you test, use the dashboard and the admin API.
- Caddy: [deploy/Caddyfile.example](../deploy/Caddyfile.example). It publishes `/v1/...`, `/health` and the key holders' usage
  page (`/ui/me.html` and the static files it loads; not the dashboard or its `app.js`) (not
  `/ready`, which scans every model on each call and sits outside inference admission: check it from the LAN),
  answers 404 for everything else, streams without buffering, leaves time limits to the router, and logs requests
  as JSON (Caddy leaves `Authorization` out of its logs).

### Setting up the proxy

`gw proxy` (or `deploy/proxy-setup.sh`) writes `proxy/Caddyfile` from the template, validates it, checks that ports
80 and 443 are free, starts Caddy (`deploy/proxy.compose.yml`: the `llmodelrouter-proxy` container, host networking,
restarted with Docker), and asks through it what's published (`/health` 200, `/v1/models` 401 without a key, `/ui/me.html`
200, `/`, `/ui/`, `/ui/app.js`, `/admin/status`, `/metrics` 404). Reapply `gw proxy` to refresh an existing template.

The proxy's `proxy/Caddyfile` is made from the template once, when `gw proxy` runs. Updating the router doesn't
change it. Its first line names the template it was made from (a sha256). `gw rebuild` and `gw status`
warn when the template has changed since, and when the file has `request_body` while GO-2026-6859 is waived (below).
Apply the new template with `gw proxy` and the same address.

```sh
gw proxy --local --apply-config   # now, on the LAN: https://HOST.local with Caddy's own CA
gw proxy llm.example.com          # later: the public name (DNS pointing here, 80/443 forwarded)
gw proxy --status                 # running? what does it publish?
gw proxy --stop                   # remove it; certificates stay in proxy/data
```

- `--apply-config` also adds `"trusted_proxies": ["127.0.0.1", "::1"]` to `config.json` (the router reloads it);
  without it the script only says it's missing.
- `--local` is for testing the whole path (TLS, what's published, streaming) before there's a domain. Clients trust
  the CA root it copies to `proxy/root.crt` (`curl --cacert`, or `SSL_CERT_FILE` for the OpenAI SDK).
  Switching to the public name later is the same command with the domain; `proxy/data` keeps Caddy's certificates
  and account (keep it, or Let's Encrypt is asked again).
- The router itself isn't touched: still `http://HOST:4000` on the LAN.
- Admin access from outside the LAN: a VPN (Tailscale, WireGuard), never the public proxy.

## Router settings

On top of the deployment's models (see the team example, [deploy/config.team.example.json](../deploy/config.team.example.json)):

```json
{
  "admin_key": "env:LLMODELROUTER_ADMIN_KEY",
  "metrics_key": "env:LLMODELROUTER_METRICS_KEY",
  "trusted_proxies": ["127.0.0.1", "::1"],
  "media_urls": "none",
  "require_limits": true,
  "max_generation_seconds": 900,
  "max_request_seconds": 1200,
  "queue_seconds": 30,
  "error_detail": "class"
}
```

| Setting | Why |
|---|---|
| `trusted_proxies` | Caddy is the TCP peer of every public request; listing it makes the router read the real client from `X-Forwarded-For`, so failed-key throttling is per client |
| `media_urls: "none"` | Media must be sent inline (base64). With links allowed, a caller could make a backend fetch an address on its own network; the router can't check where a name resolves or redirects ([security](security.md)) |
| `metrics_key` | Prometheus reads `/metrics` with its own key, not the admin key |
| `require_limits` and the time limits | On by default; every request ends, and every backend has a concurrency limit |
| `max_output_tokens` on **every** model | Bounds each answer (and what a quota hold reserves). `require_limits` refuses a generating model with `context_tokens` and no ceiling; others without one are named at startup |
| `check_model: false` | Only on backends whose server lists no models: otherwise each restart leaves them `model_unverified` (not counted by `/ready`) until a request succeeds |
| `engine_fields` empty | Engine-only fields (scheduling, templates, plugins, adapters, media limits) are removed from callers' requests; list one on a backend only for callers you trust ([security](security.md#engine-extension-fields)) |
| Keep the defaults | `strict_state` (on), `provider_tools` and `hosted_resources` (off), body logging (off per key) |

## Keys for external callers

Every key given to someone outside gets all of these ([keys-and-limits](keys-and-limits.md)):

- `models`: only the models they need. A key never falls back to a model it isn't allowed.
- `max_concurrent`: below the smallest `max_concurrent` of the servers its models run on. Without it a key may
  hold 75% of the router (`key_share`), enough to fill a small GPU and its queue while others wait.
- `rpm`, `daily_tokens`, `monthly_tokens`.

```sh
llmodelrouter key add acme-app -models example-chat -max-concurrent 4 -rpm 60 -daily-tokens 2000000 -monthly-tokens 40000000
```

One key per caller, so one can be revoked (`llmodelrouter key revoke`, or the dashboard) without touching the rest.

## Monitoring

- **Alerts** (`alerts` in config.json: ntfy, a webhook, Slack, Discord or Telegram): set `"events":
  ["backend_down", "backend_up", "quota_reached", "advice"]`. `advice` is opt-in, and it's what carries storage
  problems (lost usage records, a failing ledger, unreadable files) and the other Advisor findings
  ([configuration](configuration.md#alerts), [advisor](advisor.md)).
- **Uptime:** an external check on `https://DOMAIN/health` (the process answers; through Caddy only `{"status":"ok"}`, without the version or load), and one on the LAN for
  `http://HOST:4000/ready` (a model can serve; not published through Caddy). Its
  answer is kept for a second (a monitor polling it often doesn't scan every model each time); a drain answers 503 at once.
- **Prometheus** (optional), with `metrics_key`. Worth alerting on: `llmodelrouter_ledger_failing == 1`,
  `llmodelrouter_config_unreadable == 1`, `llmodelrouter_config_rejected == 1`, `llmodelrouter_usage_replay_skipped > 0`,
  `llmodelrouter_backend_up == 0` for longer than a few minutes, and a rising rate of `llmodelrouter_request_errors_total`.

## Backups and restore

- Nightly: `0 3 * * * $HOME/.local/bin/gw backup` (live), and weekly `gw backup --consistent` (stops the router
  for a moment; the one to restore accounting from). Copy `~/llmodelrouter-backups` off the host. Backups hold
  `data/fingerprint.key` too, the secret that keys stored request fingerprints: protect them as the
  data directory.
- **The directory backed up is the one the router uses.** A `data_dir` edit applies at restart; until
  then `gw backup` asks the running router (`llmodelrouter datadir -pending`, which reads the record it keeps beside
  its config, `.config.json.applied`, and checks that the same process answers) and refuses while the edit waits,
  naming both directories: restart (`gw restart`) or undo the edit, then back up. Before, it archived the directory
  config.json named, which could leave out the live keys, usage and ledger. `healthcheck` reads the same record.
  With `tls_cert`, the record also pins the certificate the router serves (`cert_sha256`): the
  healthcheck accepts an HTTPS answer only with that certificate, and without a
  record verifies it against the system's CAs.
- **Restore drill** (before go-live, then every few months): `tools/restore-drill.sh [ARCHIVE]` (the newest in
  `~/llmodelrouter-backups` by default). A restore you haven't tried isn't a backup. It extracts the archive into a
  scratch directory under `/tmp` and loads it with `llmodelrouter inspect` in a container without a network: keys,
  usage replay, ledger recovery (charging what the last run left open) and the accounting check, as a start does,
  but nothing listens and nothing in the restored config (backends, metrics, discovery, alerts) is contacted. The
  recovery may change the scratch copy; the scratch directory is removed afterwards, and the archive and the live
  router are never written. Don't restore by starting a second router on the archive: its health checks, scrapes,
  discovery and alerts reach the real backends and alert targets. Use an image with offline ledger recovery checks. It fails when
  - the archive doesn't load (a config or `.env` that doesn't validate, unreadable keys): `the archive couldn't be
    loaded`;
  - it loads but the ledger's recovery doesn't complete (an unreadable journal, a charge that can't be written):
    `its ledger can't be recovered`; a start from this backup would refuse priced work;
  - the restored accounting has a finding the live router doesn't have now (`/admin/status` `accounting`). Either the
    backup's own accounting is damaged, or the finding was acknowledged on the live router after the backup. An acknowledgement's time isn't taken as a match, because it doesn't say which finding it cleared. After
    acknowledging, take a new backup and drill that. A finding the live router has too passes with a note;
  - the keys differ from the archive's;
  - the usage per day differs from the live router's before the backup's boundary day. From that day on, the restore
    may only be behind, except by what its ledger recovery charged (a request open during a live backup is charged
    its whole hold on restore). The boundary is when the backup started, from the archive's
    `backup-manifest.json` (`gw backup` writes it). It's taken in the live router's time zone, less
    `max_request_seconds` and a minute (usage is dated by when a request started). An older archive without a
    manifest uses its newest file's time instead.

## Go-live checklist

- [ ] `tools/check.sh full` passes on the release (Linux race suite, `govulncheck`, fuzz).
- [ ] The public edge passes its own scan: `tools/edge-scan.sh` (in `check.sh full` and CI) runs
      `govulncheck` on the pinned Caddy image's binary for arm64 and amd64. An advisory fails it unless
      `deploy/caddy-waivers.txt` accepts it, with a reason and a review-by date not yet past; the waivers name the
      digest they were reviewed for, so a new pin needs a new review. Check the current waiver list for the pinned image. Keep `request_body` out of the proxy template while the GO-2026-6859 waiver applies. The router enforces `max_body_mb`. The installed copy (`proxy/Caddyfile`) is only updated by
      `gw proxy`; `gw status` warns when it's older than the template or has `request_body`. Read the
      waivers before a public launch.
- [ ] Caddy serves `/v1` over TLS; `/`, `/admin/status` and `/metrics` answer 404 from outside.
- [ ] `media_urls: "none"`, `trusted_proxies`, `metrics_key` set; every model has `max_output_tokens`.
- [ ] Every external key has `models`, `max_concurrent`, `rpm` and token quotas, and `allowed_ips` where its callers
      have fixed addresses (`trusted_proxies` must list Caddy). Rotate a key when someone who had it
      leaves (`llmodelrouter key rotate`).
- [ ] A disconnected stream stops the engine's generation: `tools/cancelcheck.sh` per engine, directly and through
      the proxy (the engine's running count rises while streaming, and is back within seconds of the hang-up). The URL
      is used as given, certificate verified; for the proxy on this machine by its public name, add
      `--local` (and `--cacert FILE` or `-k` for a certificate the machine doesn't trust). It prints its target first.
- [ ] A router killed mid-request recovers its held charges (`ledger: charged N ...` at startup; the record has
      `charged_hold`). A crashed process is restarted by Docker; note that `docker kill` counts as a manual stop,
      so start it again with `gw start` after that drill.
- [ ] Run a peak-load test against an isolated route served by `llmodelrouter mock`.
      Include slow and disconnecting clients. Check that memory stabilizes and open files
      and thread counts return near baseline after traffic stops.
- [ ] The OpenAI SDK works through the proxy: `tools/sdkcheck.py` (chat plain and streamed, tool calls plain and
      streamed, JSON mode, model list, error types).
- [ ] A backup restores: `tools/restore-drill.sh` (the newest archive loaded as a start would, compared day by day).
      It runs `llmodelrouter inspect` on the archive in a container without a network, so nothing in the
      restored config (backends, metrics, discovery, alerts) is contacted; before, it ran a second router that was.
      It fails when the archive's ledger can't be recovered, or its accounting has a finding the live
      router doesn't (see the restore drill above). That finding must be live now, and the days compared
      exactly come from the archive's manifest in the router's time zone.
      It asks the running router for its data directory (`llmodelrouter datadir`, a `data_dir` edit
      waiting for a restart doesn't mislead it), reaches it where that directory's `listening.json` says it listens,
      and with TLS sends the admin key only to the certificate recorded there (`cert_sha256`).
- [ ] Alerts (with `advice`) and the external uptime check fire: test each once (Settings has an alert test).
- [ ] Nightly backups run, and a restore has been tried.

## Waiting and backups

- **Wait queue.** A released slot wakes the oldest waiter, and each admitted waiter wakes the next.
- **Backup rotation.** `gw backup` keeps the newest 60 archives (`GW_BACKUP_KEEP`; 0 keeps all),
  and backs up the data directory `data_dir` names.

## Verify your deployment

Run `tools/sdkcheck.py` and `tools/cancelcheck.sh` against an authorized staging backend, both directly and
through the proxy. Confirm that the backend frees capacity after disconnects. Test quota reconciliation,
overload and recovery under representative load. Rehearse restoration using `tools/restore-drill.sh` in isolation.

## Risks to decide on

Two trade-offs every deployment should decide on deliberately, and write down with what would change the decision.

- **Media links (`media_urls`).** With `"public"` (it must be stated, as `require_limits` requires)
  clients may send image links. The router refuses links to private, loopback, link-local and other non-public
  addresses and names as written, but it can't see where a public name resolves or redirects when the engine
  fetches it, so a caller with a key could make the engine reach an address on its own network
  ([security](security.md)). What limits it: only keyed callers reach the API, and the engine host's own egress
  rules. For callers you don't trust, set `media_urls: "none"` (inline media only), or keep links but list trusted
  hosts in `media_url_hosts`, and restrict the engine's outbound network.
- **Corrupt usage rows don't fence quotas.** On restart, a usage row that can't be read is skipped and reported
  (`llmodelrouter_usage_replay_skipped`, `storage.replay_skipped` in `/admin/status`, a dashboard insight), and token
  quotas count what could be read. A damaged file can therefore give a key back quota it spent. That's fine when
  quotas are soft limits for a known team, not billing. After a corruption report: compare the skipped count with the
  backups (`gw backup`), restore the month's file if it matters, or adjust the key's limit by hand. If quotas are
  billing or hard contractual limits, set `"accounting": "strict"` ([configuration](configuration.md)): after such a
  finding, priced models and keys with token quotas get **503** `accounting_degraded` until an admin acknowledges
  it. Keep the providers' own spending caps too: the router's dollar figures are estimates.

## When something goes wrong

| Symptom | First look |
|---|---|
| `/ready` 503 | `/admin/status` → each backend's `not_ready` reason (down, cooling, `auth_failed`, `model_missing`, `model_unverified`) |
| Callers get 503 `usage_storage_failing` | The disk: `df`, `/admin/status` `storage` and `ledger`. Priced models stop while usage can't be recorded; free ones keep going |
| Callers get 429 | Their key's limits (`rate_limit_exceeded`, `quota_exceeded`) or the backends' queues (`backends_busy`): the dashboard's Keys and Overview |
| A key leaked | Revoke it (dashboard or `llmodelrouter key revoke`): new requests and ones still queued are refused at once; requests already running finish |
| The admin key leaked | Change `admin_key`; every dashboard session ends |
| The router host died | Restore the latest consistent backup onto a replacement and point DNS (or the port forward) at it |
