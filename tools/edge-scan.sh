#!/usr/bin/env bash
# edge-scan.sh: scan the Caddy binary of the pinned proxy image
# (deploy/proxy.compose.yml) for known Go vulnerabilities, for each platform
# we run it on, apart from the router's own scan (tools/check.sh full, CI's
# vuln job). An advisory govulncheck finds in the binary's code fails the
# scan unless deploy/caddy-waivers.txt accepts it, with a review-by date not
# yet past; the waivers are for one digest, the one pinned. Caddy is never
# run: its binary is copied out of a created container. (the engineering audit's SUPPLY-002: the edge was pinned but not scanned.)
#
#   tools/edge-scan.sh            needs docker, tar, go, python3 and Docker Hub access
set -euo pipefail
cd "$(dirname "$0")/.."
waivers=deploy/caddy-waivers.txt
image=$(grep -o 'caddy:[0-9.]*@sha256:[0-9a-f]\{64\}' deploy/proxy.compose.yml | head -1)
[ -n "$image" ] || { echo "FAIL: no digest-pinned caddy image in deploy/proxy.compose.yml" >&2; exit 1; }
digest=${image#*@}
pinned=$(sed -n 's/^# digest: *//p' "$waivers")
if [ "$pinned" != "$digest" ]; then
  echo "FAIL: $waivers is for ${pinned:-no digest}, but the proxy pins $digest: review the waivers for the new image" >&2
  exit 1
fi
work=$(mktemp -d "${TMPDIR:-/tmp}/edge-scan.XXXXXX")
cleanup() { s=$?; rm -rf "$work"; exit "$s"; }
trap cleanup EXIT
echo "== $image"
# Pull each child digest separately. Some Docker stores cannot bind the
# same index digest to two different local platforms. Verify the raw index
# against the Compose pin before trusting any child descriptor.
python3 - "$digest" > "$work/platforms" <<'PY'
import hashlib, json, re, sys
from urllib.request import Request, urlopen

digest = sys.argv[1]
auth = "https://auth.docker.io/token?service=registry.docker.io&scope=repository:library/caddy:pull"
with urlopen(auth, timeout=30) as response:
    token = json.load(response)["token"]
request = Request("https://registry-1.docker.io/v2/library/caddy/manifests/" + digest,
                  headers={"Authorization": "Bearer " + token,
                           "Accept": "application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.list.v2+json"})
with urlopen(request, timeout=30) as response:
    data = response.read()
if "sha256:" + hashlib.sha256(data).hexdigest() != digest:
    sys.exit("FAIL: Caddy index digest mismatch")
manifests = json.loads(data)["manifests"]
for arch in ("arm64", "amd64"):
    matches = [m["digest"] for m in manifests
               if m.get("platform", {}).get("os") == "linux"
               and m["platform"].get("architecture") == arch]
    if len(matches) != 1 or not re.fullmatch(r"sha256:[a-f0-9]{64}", matches[0]):
        sys.exit(f"FAIL: expected one pinned Caddy manifest for linux/{arch}")
    print(arch, matches[0])
PY
while read -r arch child <&3; do
  platform="linux/$arch"
  echo "  $platform: $child"
  id=$(docker create --quiet --platform "$platform" "caddy@$child" </dev/null)
  # Stream just the bytes so the host need not restore Linux capability xattrs.
  docker cp "$id:/usr/bin/caddy" - | tar -xOf - > "$work/caddy-$arch" || { docker rm "$id" >/dev/null; exit 1; }
  docker rm "$id" >/dev/null
  go version -m "$work/caddy-$arch" > "$work/build-$arch"
  grep -Eq "[[:space:]]GOARCH=$arch$" "$work/build-$arch" &&
    grep -Eq '[[:space:]]GOOS=linux$' "$work/build-$arch" ||
    { echo "FAIL: unexpected Caddy binary for $platform" >&2; exit 1; }
  echo "  $platform: $(go version "$work/caddy-$arch" | sed 's/^[^:]*: //')"
  # Exit 3 is "vulnerabilities found": judged below against the waivers.
  rc=0
  go run golang.org/x/vuln/cmd/govulncheck@v1.8.0 -mode=binary -format json "$work/caddy-$arch" \
    > "$work/scan-$arch.json" || rc=$?
  [ "$rc" = 0 ] || [ "$rc" = 3 ] || { echo "FAIL: govulncheck exited $rc on $platform" >&2; exit 1; }
done 3< "$work/platforms"
python3 - "$waivers" "$work/scan-arm64.json" "$work/scan-amd64.json" <<'EOF'
import datetime, json, re, sys
waivers_file, scans = sys.argv[1], sys.argv[2:]
today = datetime.date.today()
waived, bad = {}, False
for n, line in enumerate(open(waivers_file), 1):
    line = line.strip()
    if not line or line.startswith("#"):
        continue
    m = re.match(r"(GO-\d{4}-\d+)\s+review-by\s+(\d{4}-\d\d-\d\d)\s+(\S.*)$", line)
    if not m:
        print(f"FAIL: {waivers_file}:{n}: want `GO-YYYY-N review-by YYYY-MM-DD reason`")
        sys.exit(1)
    waived[m.group(1)] = datetime.date.fromisoformat(m.group(2))
found = {}
for path in scans:
    arch = path.rsplit("scan-", 1)[1].removesuffix(".json")
    text, dec, i = open(path).read(), json.JSONDecoder(), 0
    while True:
        while i < len(text) and text[i].isspace():
            i += 1
        if i >= len(text):
            break
        obj, i = dec.raw_decode(text, i)
        f = obj.get("finding")
        # Called code only (a function in the trace), as govulncheck's text
        # output reports: a module or package merely linked isn't counted.
        if f and f.get("trace") and f["trace"][0].get("function"):
            found.setdefault(f["osv"], set()).add(arch)
for osv in sorted(found):
    archs = ",".join(sorted(found[osv]))
    if osv not in waived:
        bad = True
        print(f"  {osv} ({archs}): not waived  FAIL")
    elif waived[osv] < today:
        bad = True
        print(f"  {osv} ({archs}): waiver expired {waived[osv]}  FAIL")
    else:
        if (waived[osv] - today).days <= 30:
            print(f"  WARNING: review {osv} for {archs} by {waived[osv]}", file=sys.stderr)
        print(f"  {osv} ({archs}): waived until {waived[osv]}")
for osv in sorted(set(waived) - set(found)):
    print(f"  {osv}: waived but no longer found (remove it from {waivers_file})")
print("FAIL: the edge image has advisories without a current waiver" if bad else
      f"PASS: {len(found)} advisory(ies) found, all waived")
sys.exit(1 if bad else 0)
EOF
