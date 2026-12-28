#!/usr/bin/env python3
"""Run bounded chat checks. Default to disposable loopback processes.

Local: python3 tools/qualify.py --binary ./llmodelrouter --concurrency 8
Staging: --url https://router.example.org --model MODEL --key-file PATH
         --concurrency 1 --engine vllm --metrics https://engine.example.org/metrics
Use only an idle, authorized test backend. Metrics are optional and unauthenticated.
The run sends two chat requests per concurrency slot per level, plus one buffered
request and, with metrics, one interrupted stream. No retries. Save stdout as JSON.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import http.client
import json
import math
import os
from pathlib import Path
import platform
import re
import socket
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit

METRICS = {"vllm": "vllm:num_requests_running", "llamacpp": "llamacpp:requests_processing"}


class CheckFailed(Exception):
    pass


def require(ok, message):
    if not ok:
        raise CheckFailed(message)


def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return "127.0.0.1:%d" % s.getsockname()[1]


@contextmanager
def process(tmp, addr, *cmd):
    p = subprocess.Popen(cmd, cwd=tmp, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        for _ in range(150):
            require(p.poll() is None, "local process exited early")
            try:
                with socket.create_connection(("127.0.0.1", int(addr.split(":")[1])), timeout=.2):
                    break
            except OSError:
                time.sleep(.04)
        else:
            raise TimeoutError("startup")
        yield
    finally:
        p.terminate()
        try:
            p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait()
            raise


@contextmanager
def request(base, path="", key=None, payload=None):
    u = urlsplit(base)
    require(not (u.username or u.password or u.query or u.fragment), "use plain endpoint URLs")
    require(u.scheme == "https" or (u.scheme == "http" and u.hostname in ("127.0.0.1", "::1", "localhost")),
            "use HTTPS or a local tunnel")
    client = http.client.HTTPSConnection if u.scheme == "https" else http.client.HTTPConnection
    c = client(u.hostname, u.port, timeout=45)
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Authorization"] = "Bearer " + key
    try:
        c.request("POST" if payload else "GET", u.path.rstrip("/") + path or "/",
                  json.dumps(payload) if payload else None, headers)
        with c.getresponse() as r:
            require(r.status == 200, "HTTP %d" % r.status)
            yield r
    finally:
        c.close()


def active(url, engine):
    with request(url) as r:
        data = r.read(4194305)
        require(len(data) <= 4194304, "metrics too large")
        pattern = "^" + re.escape(METRICS[engine]) + r"(?:\{.*\})?[ \t]+([0-9.eE+-]+)"
        samples = re.findall(pattern, data.decode(), re.M)
        require(samples, "no running-request metric")
        return sum(float(n) for n in samples)


def verify(url, key, model, metrics, engine, limit):
    with request(url, "/v1/models", key) as r:
        ids = [x["id"] for x in json.loads(r.read(4194304))["data"]]
        require(model in ids, "model missing")
    if metrics:
        require(active(metrics, engine) == 0, "backend must be idle")
    chat = dict(model=model, max_tokens=64, messages=[dict(role="user", content="Count from one to twenty in words.")])
    with request(url, "/v1/chat/completions", key, chat) as r:
        body = json.loads(r.read(1048576))
        require(body["choices"][0]["message"].get("content") and body["usage"]["total_tokens"] > 0,
                "missing buffered content or usage")

    def stream(cancel=False):
        data = dict(chat, stream=True, stream_options={"include_usage": True})
        if cancel:
            data.update(max_tokens=256, messages=[dict(role="user", content="Count to 500 in words. " * 12)])
        start = time.monotonic()
        first = finish = usage = None
        with request(url, "/v1/chat/completions", key, data) as r:
            require(r.getheader("Content-Type", "").startswith("text/event-stream"), "missing SSE")
            for _ in range(4096):
                line = r.readline(1048576)
                require(line and len(line) < 1048576, "early EOF or oversized line")
                require(time.monotonic() - start < 90, "stream deadline")
                if not line.startswith(b"data:"):
                    continue
                event = line[5:].strip()
                if event == b"[DONE]":
                    require(first and finish and usage and not cancel, "incomplete stream or missed cancellation")
                    return first, (time.monotonic() - start) * 1000
                chunk = json.loads(event)
                if chunk.get("usage"):
                    usage = chunk["usage"]["total_tokens"] > 0
                for choice in chunk.get("choices", []):
                    if choice.get("finish_reason"):
                        finish = True
                    if (choice.get("delta") or {}).get("content") and first is None:
                        first = (time.monotonic() - start) * 1000
                        if cancel:
                            require(not finish and active(metrics, engine) > 0, "generation not observed in progress")
                            return
            raise CheckFailed("event limit")

    report = {"models_visible": len(ids), "buffered_with_usage": True, "levels": []}
    for n in sorted({1, limit, *(x for x in (2, 4, 8) if x < limit)}):
        start = time.monotonic()
        with ThreadPoolExecutor(max_workers=n) as pool:
            rows = list(pool.map(lambda _: stream(), range(2*n)))
        elapsed = time.monotonic() - start
        def p95(i):
            return round(sorted(x[i] for x in rows)[math.ceil(len(rows) * .95)-1], 2)
        report["levels"].append(dict(clients=n, completed=len(rows), seconds=round(elapsed, 3),
                                     first_content_p95_ms=p95(0), total_p95_ms=p95(1)))
    if metrics:
        require(active(metrics, engine) == 0, "backend still busy")
        stream(cancel=True)
        t = time.monotonic()
        while active(metrics, engine) != 0:
            require(time.monotonic() - t < 10, "backend did not return to idle")
            time.sleep(.05)
        elapsed = time.monotonic() - t
        require(elapsed <= 10, "idle confirmation late")
        report["idle_observed_after_disconnect_ms"] = round(elapsed * 1000, 2)
    return report


def local(binary, engine, limit):
    with tempfile.TemporaryDirectory() as tmp:
        backend = port()
        with process(tmp, backend, binary, "mock", "-listen", backend, "-engine", engine,
                     "-models", "qwen", "-delay", "20ms"):
            router = port()
            init = subprocess.run([binary, "init", "-model", "qwen", "-key", "probe",
                                   "-max-concurrent", "4", "-backend", "http://" + backend + "/v1"],
                                  cwd=tmp, capture_output=True, check=True, timeout=10)
            key = re.search(rb"sk-mr-[a-f0-9]+", init.stdout)[0].decode()
            cfg = Path(tmp, "config.json")
            cfg.write_text(json.dumps(dict(json.loads(cfg.read_text()), listen=router)))
            with process(tmp, router, binary, "serve"):
                return verify("http://" + router, key, "qwen", "http://" + backend + "/metrics", engine, limit)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--binary", type=Path, default=Path("./llmodelrouter"))
    p.add_argument("--url")
    p.add_argument("--model")
    p.add_argument("--key-file", type=Path)
    p.add_argument("--engine", choices=METRICS)
    p.add_argument("--metrics")
    p.add_argument("--concurrency", type=int, default=1)
    a = p.parse_args()
    if not 1 <= a.concurrency <= 16:
        p.error("concurrency must be 1 to 16")
    result = {"client": platform.system() + "/" + platform.machine(), "mode": "staging" if a.url else "mock"}
    if a.url:
        if not (a.key_file and a.model) or (a.metrics and not a.engine):
            p.error("staging requires --key-file and --model, plus --engine when using --metrics")
        result["measurements"] = verify(a.url, a.key_file.read_text().strip(), a.model,
                                        a.metrics, a.engine, a.concurrency)
    else:
        if a.metrics or a.key_file or a.model:
            p.error("specify --url for staging")
        binary = a.binary.resolve()
        result["build"] = json.loads(subprocess.check_output([binary, "version", "--json"], timeout=10))
        for engine in ([a.engine] if a.engine else METRICS):
            result[engine] = local(binary, engine, a.concurrency)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    os.umask(0o077)
    try:
        main()
    except Exception as exc:
        # Avoid emitting provider payloads, endpoint names, headers or credentials.
        print("Qualification failed:", type(exc).__name__, file=sys.stderr)
        if isinstance(exc, CheckFailed):
            print(str(exc), file=sys.stderr)
        sys.exit(1)
