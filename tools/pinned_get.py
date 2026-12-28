#!/usr/bin/env python3
"""pinned_get.py: GET an admin API path with the key in MR_ADMIN_KEY (not an
argument, so ps doesn't show it), writing the answer to OUT. Used by
restore-drill.sh (before, curl -k sent the key to whatever
answered).

    MR_ADMIN_KEY=... pinned_get.py URL OUT [PIN]

Over https the server must present the certificate whose SHA-256 (of its DER,
hex) is PIN, as the router records it in listening.json (cert_sha256): it is
checked after the handshake and before the request, so a key is never sent to
another listener. Without a PIN, https is refused. http is sent as is (the
drill's own router, and a live one serving plain HTTP, are on loopback).

Exit 0 on a 200; otherwise 1, with the reason on stderr.
"""
import hashlib
import http.client
import os
import ssl
import sys
import urllib.parse


def main():
    if len(sys.argv) not in (3, 4):
        sys.exit("usage: pinned_get.py URL OUT [PIN]")
    url, out = sys.argv[1], sys.argv[2]
    pin = sys.argv[3].strip().lower() if len(sys.argv) == 4 else ""
    key = os.environ.get("MR_ADMIN_KEY", "")
    u = urllib.parse.urlsplit(url)
    path = (u.path or "/") + ("?" + u.query if u.query else "")
    if u.scheme == "https":
        if not pin:
            sys.exit(f"FAIL: {u.netloc} serves https but no certificate pin was recorded (cert_sha256 in listening.json): not sending the key")
        # The router's certificate may name another host than the loopback
        # address it's reached on: the pin, not the name, identifies it.
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        conn = http.client.HTTPSConnection(u.hostname, u.port or 443, timeout=30, context=ctx)
        conn.connect()
        der = conn.sock.getpeercert(binary_form=True) or b""
        if hashlib.sha256(der).hexdigest() != pin:
            conn.close()
            sys.exit(f"FAIL: {u.netloc} presented a certificate other than the one the router recorded serving: not sending the key")
    elif u.scheme == "http":
        conn = http.client.HTTPConnection(u.hostname, u.port or 80, timeout=30)
    else:
        sys.exit(f"FAIL: unsupported scheme in {url}")
    try:
        conn.request("GET", path, headers={"Authorization": "Bearer " + key})
        resp = conn.getresponse()
        body = resp.read()
    except OSError as e:
        sys.exit(f"FAIL: GET {url}: {e}")
    finally:
        conn.close()
    with open(out, "wb") as f:
        f.write(body)
    if resp.status != 200:
        sys.exit(f"FAIL: GET {url} answered {resp.status}: {body[:200].decode('utf-8', 'replace')}")


if __name__ == "__main__":
    main()
