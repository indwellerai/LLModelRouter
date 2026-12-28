#!/usr/bin/env python3
"""sdkcheck: the official OpenAI Python SDK against a running router.

Checks what clients rely on, per model: listing and retrieving it, a chat
answer (buffered and streamed, with the usage chunk), a tool call (buffered and
streamed, its arguments valid JSON), JSON mode; and the error shapes SDKs map
to exceptions (bad key, unknown model, bad parameter, quota). Answers are kept
short (max_tokens), so a run costs a few thousand tokens per model.

  python3 -m venv .venv && .venv/bin/pip install openai
  SSL_CERT_FILE=root.crt .venv/bin/python tools/sdkcheck.py \\
      --base-url https://router.example.org/v1 --key-file key.txt \\
      [--quota-key-file small-quota-key.txt] MODEL [MODEL...]

Keys are read from files so they don't land in shell history. Exit status 1 if
any check failed.
"""
import argparse
import json
import sys
import time

import openai
from openai import OpenAI

WEATHER = {
    "type": "function",
    "function": {
        "name": "get_weather",
        "description": "Current weather for a city.",
        "parameters": {
            "type": "object",
            "properties": {"city": {"type": "string"}},
            "required": ["city"],
        },
    },
}
ASK = [{"role": "user", "content": "Reply with one short sentence: what is 2+2?"}]
TOOL_ASK = [{"role": "user", "content": "What's the weather in Paris? Use the tool."}]

results = []


def check(name, fn):
    t = time.time()
    try:
        detail = fn() or ""
        ok = True
    except Exception as e:  # a failed check, whatever raised
        ok, detail = False, f"{type(e).__name__}: {e}"
    results.append((name, ok))
    print(f"{'PASS' if ok else 'FAIL'}  {name:<44} {time.time() - t:5.1f}s  {str(detail)[:150]}")


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)


def per_model(c, model):
    def listed():
        ids = [m.id for m in c.models.list()]
        expect(model in ids, f"not in /v1/models: {ids}")
        expect(c.models.retrieve(model).id == model, "retrieve returned another id")
        return f"{len(ids)} model(s) listed"

    def chat():
        r = c.chat.completions.create(model=model, messages=ASK, max_tokens=400)
        ch = r.choices[0]
        text = ch.message.content or ""
        expect(text.strip() or getattr(ch.message, "reasoning_content", None), "no content")
        expect(ch.finish_reason in ("stop", "length"), f"finish_reason {ch.finish_reason}")
        expect(r.usage and r.usage.total_tokens > 0, "no usage")
        return f"finish={ch.finish_reason} usage={r.usage.prompt_tokens}+{r.usage.completion_tokens} {text.strip()[:60]!r}"

    def stream():
        parts, finish, usage, chunks = [], None, None, 0
        s = c.chat.completions.create(model=model, messages=ASK, max_tokens=400, stream=True,
                                      stream_options={"include_usage": True})
        for ev in s:
            chunks += 1
            if ev.usage:
                usage = ev.usage
            for ch in ev.choices:
                if ch.delta and ch.delta.content:
                    parts.append(ch.delta.content)
                if ch.finish_reason:
                    finish = ch.finish_reason
        expect(finish in ("stop", "length"), f"finish_reason {finish}")
        expect(usage and usage.total_tokens > 0, "no usage chunk")
        return f"{chunks} chunks finish={finish} usage={usage.total_tokens} {''.join(parts).strip()[:50]!r}"

    def tools():
        r = c.chat.completions.create(model=model, messages=TOOL_ASK, tools=[WEATHER], tool_choice="required", max_tokens=600)
        calls = r.choices[0].message.tool_calls or []
        expect(calls, f"no tool call (finish {r.choices[0].finish_reason})")
        expect(calls[0].function.name == "get_weather", f"called {calls[0].function.name}")
        args = json.loads(calls[0].function.arguments)
        expect("city" in args, f"arguments {args}")
        return f"get_weather({calls[0].function.arguments}) id={calls[0].id[:16]}"

    def tools_stream():
        calls = {}
        s = c.chat.completions.create(model=model, messages=TOOL_ASK, tools=[WEATHER], tool_choice="required", max_tokens=600, stream=True)
        for ev in s:
            for ch in ev.choices:
                for tc in (ch.delta.tool_calls or []) if ch.delta else []:
                    cur = calls.setdefault(tc.index, {"id": "", "name": "", "args": ""})
                    cur["id"] += tc.id or ""
                    if tc.function:
                        cur["name"] += tc.function.name or ""
                        cur["args"] += tc.function.arguments or ""
        expect(calls, "no tool call streamed")
        first = calls[min(calls)]
        expect(first["name"] == "get_weather" and first["id"], f"call {first}")
        args = json.loads(first["args"])
        expect("city" in args, f"arguments {args}")
        return f"get_weather({first['args']}) assembled from deltas"

    def json_mode():
        r = c.chat.completions.create(
            model=model, max_tokens=600, response_format={"type": "json_object"},
            messages=[{"role": "user", "content": 'Answer as a JSON object {"answer": <number>}: what is 2+2?'}])
        v = json.loads(r.choices[0].message.content)
        expect(isinstance(v, dict), f"not an object: {v}")
        return f"{json.dumps(v)[:60]}"

    for name, fn in [("models list/retrieve", listed), ("chat (buffered)", chat), ("chat (streamed, usage chunk)", stream),
                     ("tool call (buffered)", tools), ("tool call (streamed)", tools_stream), ("JSON mode", json_mode)]:
        check(f"{model}: {name}", fn)


def errors(base, key, model, quota_key):
    def bad_key():
        try:
            OpenAI(base_url=base, api_key="sk-not-a-real-key", max_retries=0).models.list()
        except openai.AuthenticationError as e:
            expect(e.status_code == 401, f"status {e.status_code}")
            return f"401 {e.code}"
        raise AssertionError("a bad key was accepted")

    def unknown_model():
        try:
            OpenAI(base_url=base, api_key=key, max_retries=0).chat.completions.create(model="no-such-model", messages=ASK)
        except openai.NotFoundError as e:
            return f"404 {e.code}"
        raise AssertionError("an unknown model answered")

    def bad_param():
        try:
            OpenAI(base_url=base, api_key=key, max_retries=0).chat.completions.create(model=model, messages=ASK, max_tokens="lots")
        except openai.BadRequestError as e:
            return f"400 {e.code}"
        raise AssertionError("a bad parameter was accepted")

    def quota():
        qc = OpenAI(base_url=base, api_key=quota_key, max_retries=0)
        for i in range(20):
            try:
                qc.chat.completions.create(model=model, messages=ASK, max_tokens=32)
            except openai.RateLimitError as e:
                expect(e.code == "quota_exceeded", f"code {e.code}")
                expect(e.response.headers.get("retry-after"), "no Retry-After")
                return f"429 quota_exceeded after {i} request(s), Retry-After {e.response.headers.get('retry-after')}s"
        raise AssertionError("never refused")

    check("errors: bad key -> AuthenticationError", bad_key)
    check("errors: unknown model -> NotFoundError", unknown_model)
    check("errors: bad parameter -> BadRequestError", bad_param)
    if quota_key:
        check("errors: over quota -> RateLimitError", quota)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--base-url", required=True)
    p.add_argument("--key-file", required=True)
    p.add_argument("--quota-key-file", help="a key with a small daily_tokens quota, for the 429 check")
    p.add_argument("models", nargs="+")
    a = p.parse_args()
    key = open(a.key_file).read().strip()
    quota_key = open(a.quota_key_file).read().strip() if a.quota_key_file else None
    print(f"openai SDK {openai.__version__} against {a.base_url}")
    c = OpenAI(base_url=a.base_url, api_key=key, max_retries=0, timeout=300)
    for m in a.models:
        per_model(c, m)
    errors(a.base_url, key, a.models[0], quota_key)
    failed = [n for n, ok in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} passed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
