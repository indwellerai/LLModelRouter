#!/usr/bin/env bash
# proxy-setup.sh: Caddy (TLS) in front of the router, publishing only the
# client API and /health (docs/production.md). The router itself is
# left as it is: still on the LAN at :4000 for the dashboard, admin and tests.
#
#   deploy/proxy-setup.sh --local [NAME]  LAN test: a certificate from Caddy's own CA
#                                         for NAME (default: this host's name.local)
#   deploy/proxy-setup.sh DOMAIN          public: a Let's Encrypt certificate. DOMAIN's
#                                         DNS must point here, and ports 80 and 443
#                                         must reach this host
#   deploy/proxy-setup.sh --status        is it running, and what does it publish
#   deploy/proxy-setup.sh --stop          stop and remove it (certificates are kept)
#
# Add --apply-config to also set "trusted_proxies": ["127.0.0.1", "::1"] in
# config.json (otherwise the script only says what's missing). Also `gw proxy ...`.
set -euo pipefail
MR_DIR="${MR_DIR:-$HOME/llmodelrouter}"
MR_PORT="${MR_PORT:-4000}"
cd "$MR_DIR"
compose=(docker compose -f deploy/proxy.compose.yml -p llmodelrouter-proxy)
# The same pin as deploy/proxy.compose.yml (a test checks): validated with the
# Caddy that runs. Built with Go 1.27.3.
image=caddy:2.11.9@sha256:4851e54a46b206517c574821bb5cc67f170d2156041e9fbc4c9193b45e84a75b

die() { echo "proxy-setup: $*" >&2; exit 1; }
running() { [ -n "$(docker ps -q --filter name=^llmodelrouter-proxy$ --filter status=running)" ]; }

# check SITE: what the proxy publishes, asked through it on this host (the
# certificate isn't checked here: a local one is from Caddy's own CA, and a
# public one may still be on its way).
check() {
  local site=$1 ok=1 code
  get() { curl -sk -o /dev/null -w '%{http_code}' -m 10 --resolve "$site:443:127.0.0.1" "https://$site$1" || echo 000; }
  code=$(get /health)
  if [ "$code" = 200 ]; then echo "  https://$site/health        200 (published)"; else echo "  https://$site/health        $code (expected 200: is the router running on :$MR_PORT?)"; ok=0; fi
  code=$(get /v1/models)
  case "$code" in 200|401) echo "  https://$site/v1/models     $code (published; 401 without a key)" ;; *) echo "  https://$site/v1/models     $code (expected 401 without a key)"; ok=0 ;; esac
  code=$(get /ui/me.html)
  if [ "$code" = 200 ]; then echo "  https://$site/ui/me.html     200 (published: key holders' usage page)"; else echo "  https://$site/ui/me.html     $code (expected 200)"; ok=0; fi
  for p in / /ui/ /ui/app.js /admin/status /metrics; do
    code=$(get "$p")
    if [ "$code" = 404 ]; then printf '  https://%s%-14s 404 (not published)\n' "$site" "$p"; else printf '  https://%s%-14s %s (expected 404!)\n' "$site" "$p" "$code"; ok=0; fi
  done
  [ "$ok" = 1 ]
}

# trusted_proxies: the router must believe Caddy's X-Forwarded-For, or every
# public client looks like 127.0.0.1 to failed-auth throttling.
trusted() {
  python3 - "$1" <<'EOF'
import json, os, sys, tempfile
apply = sys.argv[1] == "1"
path = "config.json"
with open(path) as f:
    cfg = json.load(f)
have = cfg.get("trusted_proxies") or []
missing = [p for p in ("127.0.0.1", "::1") if p not in have]
if not missing:
    print("  config.json: trusted_proxies has 127.0.0.1 and ::1")
    sys.exit(0)
if not apply:
    print('  config.json: add "trusted_proxies": %s (or run again with --apply-config)' % json.dumps(have + missing))
    sys.exit(0)
cfg["trusted_proxies"] = have + missing
st = os.stat(path)
fd, tmp = tempfile.mkstemp(dir=".", prefix=".config.")
with os.fdopen(fd, "w") as f:
    json.dump(cfg, f, indent=2)
    f.write("\n")
    f.flush()
    os.fsync(f.fileno())
os.chmod(tmp, st.st_mode & 0o777)
try:
    os.chown(tmp, st.st_uid, st.st_gid)
except PermissionError:
    pass
os.replace(tmp, path)
print("  config.json: trusted_proxies set to %s (the router reloads it within 2 s)" % json.dumps(cfg["trusted_proxies"]))
EOF
}

apply=0 mode="" site=""
args=()
for a in "$@"; do
  case "$a" in
    --apply-config) apply=1 ;;
    *) args+=("$a") ;;
  esac
done
set -- "${args[@]+"${args[@]}"}"
case "${1:-}" in
  --local) mode=local; site="${2:-$(hostname -s).local}" ;;
  --status)
    if ! running; then echo "the proxy isn't running"; exit 1; fi
    site=$(sed -n 's/^\([^#{[:space:]][^[:space:]]*\) {$/\1/p' proxy/Caddyfile | head -1)
    echo "llmodelrouter-proxy is running for $site:"
    check "$site" || exit 1
    exit 0 ;;
  --stop) "${compose[@]}" down; echo "stopped (proxy/data keeps the certificates)"; exit 0 ;;
  ""|-h|--help) sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
  -*) die "unknown option $1" ;;
  *) mode=public; site=$1 ;;
esac
case "$site" in
  *[!A-Za-z0-9.-]*|.*|*.|"") die "\"$site\" isn't a host name" ;;
esac

command -v docker >/dev/null || die "docker isn't installed"
command -v curl >/dev/null || die "curl isn't installed"
command -v python3 >/dev/null || die "python3 isn't installed"
[ -f config.json ] || die "no config.json in $MR_DIR (set MR_DIR)"
[ -f deploy/Caddyfile.example ] || die "deploy/Caddyfile.example is missing (update the source)"

echo "== ports"
if ! running; then
  for port in 80 443; do
    if command -v ss >/dev/null && [ -n "$(ss -ltnH "sport = :$port" 2>/dev/null)" ]; then
      die "port $port is already in use on this host (ss -ltnp 'sport = :$port' shows by what)"
    fi
  done
fi
echo "  80 and 443 are free (or already the proxy's)"

echo "== Caddyfile for $site ($mode)"
mkdir -p -m 700 proxy proxy/data proxy/config
mkdir -p proxy/logs
tmp=$(mktemp proxy/.Caddyfile.XXXXXX)
# The template with the address (and, for a LAN test, Caddy's own CA) filled in.
# Its first line names the template it was made from (its sha256): gw
# rebuild and gw status warn when the template has changed since, as a
# router update doesn't apply it (SUPPLY-002).
python3 - "$site" "$mode" "$MR_PORT" deploy/Caddyfile.example "$tmp" <<'EOF'
import hashlib, sys
site, mode, port, src, dst = sys.argv[1:6]
raw = open(src, "rb").read()
text = raw.decode()
head = site + " {\n" + ("\ttls internal\n" if mode == "local" else "")
if text.count("{$DOMAIN} {\n") != 1 or text.count("{$UPSTREAM:127.0.0.1:4000}") != 1:
    sys.exit("deploy/Caddyfile.example isn't the expected template")
text = text.replace("{$DOMAIN} {\n", head).replace("{$UPSTREAM:127.0.0.1:4000}", "127.0.0.1:" + port)
stamp = "# rendered from deploy/Caddyfile.example sha256:" + hashlib.sha256(raw).hexdigest() + " by proxy-setup.sh (gw proxy); don't edit, rerun it\n"
open(dst, "w").write(stamp + text)
EOF
if ! out=$(docker run --rm -v "$PWD/$tmp:/etc/caddy/Caddyfile:ro" "$image" caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile 2>&1); then
  rm -f "$tmp"
  printf '%s\n' "$out" | tail -5 >&2
  die "the generated Caddyfile isn't valid"
fi
mv "$tmp" proxy/Caddyfile
echo "  proxy/Caddyfile written and validated"

echo "== router settings"
trusted "$apply"

echo "== starting Caddy"
"${compose[@]}" up -d --force-recreate >/dev/null
for i in $(seq 1 30); do
  code=$(curl -sk -o /dev/null -w '%{http_code}' -m 5 --resolve "$site:443:127.0.0.1" "https://$site/health" || true)
  [ "$code" = 200 ] && break
  sleep 2
done

echo "== what it publishes"
if ! check "$site"; then
  echo "something above isn't as expected: docker logs llmodelrouter-proxy" >&2
  exit 1
fi

echo
if [ "$mode" = local ]; then
  # Caddy keeps its CA under proxy/data as root (it runs as root in its
  # container): a readable copy of the public root for clients to trust.
  docker exec llmodelrouter-proxy cat /data/caddy/pki/authorities/local/root.crt > proxy/root.crt
  cat <<EOF
Done: https://$site/v1 is served with a certificate from Caddy's own CA.
Clients must trust that CA's root (or skip verification while testing), copied to:
  $MR_DIR/proxy/root.crt
  e.g. curl --cacert root.crt https://$site/health, or SSL_CERT_FILE=root.crt for the OpenAI SDK.
The dashboard and admin API stay at http://$(hostname -s).local:$MR_PORT on the LAN.
EOF
else
  cat <<EOF
Done: https://$site/v1 is served; Caddy is getting its Let's Encrypt certificate
(watch: docker logs -f llmodelrouter-proxy). Forward only ports 80 and 443 to this host;
keep port $MR_PORT on the LAN. Check from outside: curl https://$site/health
EOF
fi
