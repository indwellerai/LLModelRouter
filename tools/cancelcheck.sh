#!/usr/bin/env bash
# cancelcheck.sh: does a client that disconnects stop the engine's generation?
# The router cancels its upstream request when the client leaves; whether the
# engine then stops (and frees its GPU slot) is the engine's. This asks for a
# long streamed answer, hangs up after a few seconds, and watches the engine's
# own count of running requests.
#
#   tools/cancelcheck.sh [--local] [--insecure] [--cacert FILE] [--print-target] URL KEYFILE MODEL ENGINE_METRICS_URL METRIC
#     URL                 the router's base (http://127.0.0.1:4000, or https://NAME[:PORT] through a proxy)
#     ENGINE_METRICS_URL  the engine's /metrics (vLLM: vllm:num_requests_running,
#                         llama.cpp: llamacpp:requests_processing)
#     --local             connect to 127.0.0.1 for URL's host and port (a proxy on this machine, by its name)
#     --insecure, -k      don't verify the TLS certificate (--cacert FILE: verify with this CA)
#     --print-target      print what would be connected to, and exit
#
# URL is used as given (its DNS, its port, a verified certificate) unless an
# option explicitly overrides it.
#
# Pass: the count rises while the answer streams, the stream ends by this
# script hanging up (not by finishing), and the count is back to where it was
# within 10 s. A metrics answer that isn't a 200 holding METRIC fails the run,
# as does an answer that finished before the hang-up (nothing was cancelled).
# Run it when the engine is otherwise idle.
set -euo pipefail
usage() { sed -n '2,/^set -euo/p' "$0" | sed '$d' | sed 's/^# \{0,1\}//'; exit 2; }
local_=0 insecure=0 cacert="" print=0
while [ $# -gt 0 ]; do
  case "$1" in
    --local) local_=1 ;;
    --insecure|-k) insecure=1 ;;
    --cacert) [ $# -ge 2 ] || usage; cacert=$2; shift ;;
    --print-target) print=1 ;;
    --) shift; break ;;
    -*) usage ;;
    *) break ;;
  esac
  shift
done
[ $# -eq 5 ] || usage
url=${1%/} model=$3 metrics=$4 metric=$5
case "$url" in
  https://*) scheme=https port=443 ;;
  http://*) scheme=http port=80 ;;
  *) echo "FAIL: URL must start with http:// or https:// ($url)" >&2; exit 2 ;;
esac
hostport=${url#*://}; hostport=${hostport%%/*}
case "$hostport" in
  \[*\]:*) host=${hostport%:*}; port=${hostport##*:} ;;
  \[*\]) host=$hostport ;;
  *:*) host=${hostport%:*}; port=${hostport##*:} ;;
  *) host=$hostport ;;
esac
case "$port" in ''|*[!0-9]*) echo "FAIL: bad port in $url" >&2; exit 2 ;; esac
opts=()
how="as resolved by DNS"
if [ "$local_" = 1 ]; then
  opts+=(--resolve "$host:$port:127.0.0.1")
  how="at 127.0.0.1 (--local)"
fi
tls=""
if [ "$scheme" = https ]; then
  tls=", certificate verified"
  if [ "$insecure" = 1 ]; then opts+=(-k); tls=", certificate NOT verified"; fi
  if [ -n "$cacert" ]; then opts+=(--cacert "$cacert"); tls="$tls with $cacert"; fi
fi
echo "target: $url ($host port $port $how$tls)"
if [ "$print" = 1 ]; then
  echo "curl args:${opts[@]+ ${opts[*]}}"
  exit 0
fi
key=$(cat "$2")

# running prints the engine's count: METRIC's samples summed (its lines
# exactly: "METRIC value" or "METRIC{labels} value"), or "ERR" when the
# metrics can't be read or don't have it.
running() {
  local out code
  out=$(curl -s -m 3 -w '\n%{http_code}' "$metrics" 2>/dev/null) || { echo ERR; return; }
  code=${out##*$'\n'}
  [ "$code" = 200 ] || { echo ERR; return; }
  printf '%s\n' "${out%$'\n'*}" | awk -v m="$metric" '
    ($1 == m || index($1, m "{") == 1) && $NF ~ /^[0-9.eE+-]+$/ { n += $NF; seen = 1 }
    END { if (seen) printf "%d", n; else printf "ERR" }'
}
count() {
  local n
  n=$(running)
  [ "$n" != ERR ] || { echo "FAIL: $metrics didn't answer 200 with $metric" >&2; exit 1; }
  echo "$n"
}

# Transient files in a private directory of our own (fixed
# names in /tmp could be planted links), removed however the run ends.
tmpd=$(mktemp -d)
trap 'rm -rf "$tmpd"' EXIT

base=$(count)
echo "engine running before: $base"
body='{"model":"'"$model"'","stream":true,"max_tokens":4000,"messages":[{"role":"user","content":"Write a very long story about a lighthouse keeper, at least 3000 words."}]}'
# Watch the count while the answer streams (it must rise, or nothing ran).
( during=$base; for i in $(seq 1 5); do sleep 0.5; n=$(running); [ "$n" != ERR ] && [ "$n" -gt "$during" ] && during=$n; done; echo "$during" > "$tmpd/peak" ) &
watcher=$!
# Hang up after 3 s, mid-answer.
rc=0
curl -sN ${opts[@]+"${opts[@]}"} -m 3 "$url/v1/chat/completions" -H "Authorization: Bearer $key" -H 'Content-Type: application/json' -d "$body" > "$tmpd/stream" 2>/dev/null || rc=$?
chunks=$(grep -c '^data:' "$tmpd/stream" || true)
# Did it end by the hang-up? curl's own time limit (28), with no end of the
# answer in what came: a finish reason or [DONE] means it finished first.
finished=$(grep -cE '"finish_reason": *"[a-z_]+"|^data: *\[DONE\]' "$tmpd/stream" || true)
wait "$watcher" || true
during=$(cat "$tmpd/peak" 2>/dev/null || echo "$base")
echo "streamed $chunks chunk(s) (engine running while streaming: up to $during), then disconnected"
[ "$chunks" -gt 0 ] || { echo "FAIL: nothing streamed (check the key and model)"; exit 1; }
[ "$rc" = 28 ] && [ "$finished" = 0 ] || { echo "FAIL: the stream ended on its own (curl exit $rc, $finished end marker(s)), so nothing was cancelled: ask for a longer answer"; exit 1; }
[ "$during" -gt "$base" ] || { echo "FAIL: the engine's count never rose while streaming ($metric): can't tell"; exit 1; }
peak=$base
for i in $(seq 1 20); do
  n=$(count)
  [ "$n" -gt "$peak" ] && peak=$n
  printf '  +%4.1fs after disconnect: running %s\n' "$(echo "$i * 0.5" | bc)" "$n"
  if [ "$n" -le "$base" ]; then
    echo "PASS: back to $base running $(echo "$i * 0.5" | bc) s after the client left"
    exit 0
  fi
  sleep 0.5
done
echo "FAIL: still $(count) running 10 s after the client left (was $base): the engine kept generating"
exit 1
