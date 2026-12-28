#!/usr/bin/env bash
# restore-drill.sh: prove a backup restores (docs/production.md). Extracts an
# archive from `gw backup` into a scratch directory, loads it as a start would
# (`llmodelrouter inspect`, in a container without a network), and compares it
# with the live router: the keys, and usage per day. Days before the backup
# must match exactly; the backup's own day may be behind (requests since). The
# live router and its files aren't touched; the scratch directory is removed.
# No second router runs: before, one served the archive (host
# networking), and its health checks, metrics scrapes, discovery and alerts
# reached the real backends and alert targets (principal audit,
# DEPLOY-001). It also fails when the archive's ledger can't
# be recovered (inspect exits 3) and when the restored accounting has a
# finding the live router doesn't (engineering audit, DEPLOY-002).
# A restored finding passes only when the live router has the
# same one now (an acknowledgement's time didn't say which finding it
# cleared: engineering audit, DEPLOY-005), and the days compared
# exactly are those before the backup's time (backup-manifest.json, in the
# live router's time zone, less max_request_seconds), not before the host
# date in the archive's name (DEPLOY-006).
#
#   tools/restore-drill.sh [ARCHIVE]   default: the newest in ~/llmodelrouter-backups
set -euo pipefail
MR_DIR="${MR_DIR:-$HOME/llmodelrouter}"
here=$(cd "$(dirname "$0")" && pwd)
image="${DRILL_IMAGE:-local/llmodelrouter:latest}"
# The live router, found first (nothing restored for nothing): its data
# directory as the running router confirms it (llmodelrouter datadir: the
# record it wrote at start, and that instance answering), not config.json's
# data_dir, which may name another directory until a restart
# (an earlier build read config.json). In that directory, listening.json says where it
# listens: address, scheme and, with TLS, its certificate's pin.
rc=0
applied=$(docker exec llmodelrouter /llmodelrouter datadir 2>&1) || rc=$?
if [ "$rc" != 0 ]; then
  if printf '%s' "$applied" | grep -q 'unknown command "datadir"'; then
    echo "FAIL: the live router lacks the datadir command; update it to run the drill" >&2
  else
    echo "FAIL: the live router's data directory can't be confirmed: $applied" >&2
  fi
  exit 1
fi
case "$applied" in
  /app/*) live_data="$MR_DIR/${applied#/app/}" ;;
  *) echo "FAIL: the live router's data directory $applied is outside $MR_DIR" >&2; exit 1 ;;
esac
[ -f "$live_data/listening.json" ] || { echo "FAIL: the live router hasn't recorded its address ($live_data/listening.json)" >&2; exit 1; }
read -r live live_pin < <(python3 -c 'import json,sys; l=json.load(open(sys.argv[1])); print(l["scheme"] + "://" + l["addr"], l.get("cert_sha256", ""))' "$live_data/listening.json")
echo "== live router: $live (data ${applied#/app/})"

# (sed, not head: head exits after a line, and pipefail would end the script on ls's SIGPIPE;
# || true: with no archive, ls fails, and set -e ended the script silently in earlier builds)
archive="${1:-$(ls -t "$HOME"/llmodelrouter-backups/llmodelrouter-*.tgz 2>/dev/null | sed -n 1p || true)}"
[ -f "$archive" ] || { echo "no backup archive (run gw backup first)" >&2; exit 1; }
work=$(mktemp -d /tmp/mr-restore.XXXXXX)
# The status kept: Bash 3.2 ended with the trap's (0) instead, so a script
# that stopped early (set -u, set -e) seemed to pass (engineering
# audit, DEPLOY-004).
cleanup() { s=$?; rm -rf "$work"; exit "$s"; }
trap cleanup EXIT

echo "== restoring $(basename "$archive")"
tar xzf "$archive" -C "$work"
[ -f "$work/config.json" ] || { echo "the archive has no config.json" >&2; exit 1; }
envfile=()
[ -f "$work/.env" ] && envfile=(--env-file "$work/.env")
[ ${#envfile[@]} -eq 0 ] && [ -f "$MR_DIR/.env" ] && envfile=(--env-file "$MR_DIR/.env")
# The live router's time zone (the Compose file sets TZ): usage is bucketed by
# local day, so another zone would put records on other days.
tz=$(docker inspect -f '{{range .Config.Env}}{{println .}}{{end}}' llmodelrouter 2>/dev/null | sed -n 's/^TZ=//p')
# No network at all: the archive's config names real backends and alert
# targets, and its .env their credentials (env: secrets must be set for the
# config to load). inspect starts nothing that would use them; this makes
# sure nothing can. (${envfile[@]+...}: Bash 3.2 calls an empty array unset
# under set -u.)
rc=0
docker run --rm --network none --user "$(id -u):$(id -g)" -v "$work:/app" \
  -e LLMODELROUTER_CONFIG=/app/config.json -e "TZ=${tz:-UTC}" ${envfile[@]+"${envfile[@]}"} "$image" inspect \
  > "$work/drill.json" 2> "$work/drill.log" || rc=$?
if [ "$rc" = 3 ]; then
  # inspect loaded it, but the ledger's recovery (charging what the last run
  # left open) didn't complete: a start from this backup would refuse priced
  # work, and its totals may lack those charges.
  tail -5 "$work/drill.log" >&2
  echo "FAIL: the archive loads, but its ledger can't be recovered (see above)" >&2
  exit 1
elif [ "$rc" != 0 ]; then
  if grep -q 'unknown command "inspect"\|Usage:' "$work/drill.log"; then
    echo "FAIL: $image lacks the inspect command; rebuild it to run the drill" >&2
  else
    tail -5 "$work/drill.log" >&2
    echo "FAIL: the archive couldn't be loaded" >&2
  fi
  exit 1
fi
echo "  restored state loaded (no network)"

# The admin key, as config.json says (an env: reference read from .env).
adminkey() {
  python3 - "$1" "$2" <<'EOF'
import json, os, sys
cfg, envf = sys.argv[1], sys.argv[2]
v = json.load(open(cfg)).get("admin_key", "")
if v.startswith("env:"):
    name = v[4:]
    v = os.environ.get(name, "")
    if not v and os.path.exists(envf):
        for line in open(envf):
            if line.startswith(name + "="):
                v = line.split("=", 1)[1].strip().strip('"')
print(v)
EOF
}
live_key=$(adminkey "$MR_DIR/config.json" "$MR_DIR/.env")
# get BASE KEY PATH OUT [PIN] (BASE: a URL without the path): the admin API's
# answer, which must be a 200 with JSON; anything else fails the drill (a
# wrong key, an error page). pinned_get.py sends the key only to the
# certificate the live router recorded serving (PIN), never to whatever
# answers (in earlier builds, curl -k), and takes it from the environment, not
# argv.
get() {
  MR_ADMIN_KEY="$2" python3 -I "$here/pinned_get.py" "$1$3" "$4" ${5:+"$5"} || exit 1
}

echo "== comparing"
get "$live" "$live_key" "/admin/usage?days=60" "$work/live-usage.json" "$live_pin"
get "$live" "$live_key" "/admin/keys" "$work/live-keys.json" "$live_pin"
get "$live" "$live_key" "/admin/status" "$work/live-status.json" "$live_pin"
datadir=$(python3 -c 'import json,sys; print((json.load(open(sys.argv[1])).get("data_dir") or "data").replace("/app/", "", 1))' "$work/config.json")
python3 - "$work" "${tz:-UTC}" "$work/$datadir" <<'EOF'
import datetime, json, os, sys
work, tzname, datadir = sys.argv[1], sys.argv[2], sys.argv[3]
keys_file = os.path.join(datadir, "keys.json")
def load(n):
    with open(f"{work}/{n}.json") as f:
        return json.load(f)
def need(cond, what):
    if not cond:
        print(f"FAIL: {what}")
        sys.exit(1)
lu, lk, drill = load("live-usage"), load("live-keys"), load("drill")
# inspect's answer has the same by_day and keys as /admin/usage and /admin/keys.
du, dk = {"by_day": drill.get("by_day")}, {"keys": drill.get("keys")}
ok = True

# Accounting: a finding in the restored history passes only
# when the live router has the same one now (each reason): the backup then
# carries a known state. Otherwise the backup's own accounting may be
# damaged, or the finding was acknowledged on the live router since; an
# acknowledgement doesn't say which finding it cleared, so its time isn't
# taken as a match (DEPLOY-005). A new backup carries the
# acknowledged state.
acc = drill.get("accounting") or {}
lacc = (load("live-status").get("accounting") or {})
if acc.get("degraded"):
    reasons = acc.get("reasons") or []
    live_reasons = set(lacc.get("reasons") or []) if lacc.get("degraded") else set()
    if lacc.get("degraded") and all(r in live_reasons for r in reasons):
        print("  accounting: the restored history has the live router's finding (not a failure): " + "; ".join(reasons))
    else:
        ok = False
        print("  accounting: the restored history has a finding the live router doesn't  MISMATCH: " + "; ".join(r for r in reasons if r not in live_reasons))
        print("    if it was acknowledged on the live router after this backup, take a new one (gw backup) and drill that")
for name, v in (("live usage", lu), ("restored usage", du)):
    need(isinstance(v.get("by_day"), dict), f"{name} has no by_day object: {str(v)[:120]}")
for name, v in (("live keys", lk), ("restored keys", dk)):
    need(isinstance(v.get("keys"), list), f"{name} has no keys list: {str(v)[:120]}")

# Keys: the restored router must hold exactly the archive's keys (by id and
# name). The live router may differ by keys made or revoked since: shown.
try:
    archived = json.load(open(keys_file))
except FileNotFoundError:
    archived = []
archived = archived.get("keys", archived) if isinstance(archived, dict) else archived
want = {(k.get("id"), k.get("name")) for k in archived if isinstance(k, dict)}
got = {(k.get("id"), k.get("name")) for k in dk["keys"]}
live = {(k.get("id"), k.get("name")) for k in lk["keys"]}
if got != want:
    ok = False
    print(f"  keys: restored {sorted(n for _, n in got)} but the archive has {sorted(n for _, n in want)}  MISMATCH")
else:
    print(f"  keys: the restored router has the archive's {len(got)} key(s)")
if live != got:
    print(f"  keys since the backup: made {sorted(n for _, n in live - got)}, revoked {sorted(n for _, n in got - live)} (not a failure)")

# Usage: the days before the backup's boundary match exactly (requests and
# tokens); from it on, the restored router may only be behind the live one,
# except by what its ledger recovery charged (a request open when a live
# backup was taken is charged its whole hold on restore, and settled for
# what it used on the live router).
#
# The boundary (DEPLOY-006): usage is dated by when a request
# started, in the router's time zone. A request open at the backup started
# at most max_request_seconds (and a minute to record it) before, so the
# days before the day of that moment were complete in the archive.
# backup-manifest.json (gw backup) says when the backup
# started; an older archive has none, and the newest of its data files'
# times (no later than the backup) stands in: it compares fewer days, never
# a day that may legitimately differ.
try:
    from zoneinfo import ZoneInfo
    zone = ZoneInfo(tzname)
except Exception as e:
    need(False, f"the live router's time zone {tzname!r} can't be used here ({e}); python 3.9+ with time zone data is needed")
cfg = json.load(open(f"{work}/config.json"))
limit = cfg.get("max_request_seconds") or 0
note = ""
if not isinstance(limit, (int, float)) or limit <= 0:
    limit, note = 86400, ", no max_request_seconds: a day allowed"
manifest = f"{work}/backup-manifest.json"
if os.path.exists(manifest):
    t = json.load(open(manifest)).get("time_unix")
    need(isinstance(t, (int, float)) and t > 0, "backup-manifest.json has no time_unix")
    src = "its manifest"
else:
    t = 0
    for dirpath, _, files in os.walk(datadir):
        for n in files:
            t = max(t, os.path.getmtime(os.path.join(dirpath, n)))
    src = "no manifest: its newest file's time"
boundary = datetime.datetime.fromtimestamp(t - limit - 60, zone).strftime("%Y-%m-%d")
taken = datetime.datetime.fromtimestamp(t, zone).strftime("%Y-%m-%d %H:%M:%S %Z")
print(f"  backup taken {taken} ({src}); days before {boundary} must match exactly (requests up to {int(limit)}s long{note})")
recovered = drill.get("recovered_by_day") or {}
ld, dd = lu["by_day"], du["by_day"]
same = 0
for d in sorted(set(ld) | set(dd)):
    a, b = ld.get(d, {}), dd.get(d, {})
    ka = (a.get("requests", 0), a.get("total_tokens", 0))
    kb = (b.get("requests", 0), b.get("total_tokens", 0))
    if d < boundary:
        if ka != kb:
            ok = False
            print(f"  {d}: live {ka[0]} requests / {ka[1]} tokens, restored {kb[0]} / {kb[1]}  MISMATCH")
        else:
            same += 1
    else:
        r = recovered.get(d) or {}
        rr, rt = r.get("requests", 0), r.get("total_tokens", 0)
        behind = kb[0] <= ka[0] + rr and kb[1] <= ka[1] + rt
        ok = ok and behind
        extra = f" (recovery charged {rr} open request(s), {rt} tokens)" if rr or rt else ""
        print(f"  {d} (from the boundary): live {ka[0]} / {ka[1]} tokens, restored {kb[0]} / {kb[1]}{extra}  {'ok' if behind else 'restored has MORE than live  MISMATCH'}")
print(f"  {same} earlier day(s) match exactly" + ("" if ld or dd else " (no usage in either: an empty deployment)"))
print("PASS: the backup restores" if ok else "FAIL: see above")
sys.exit(0 if ok else 1)
EOF
