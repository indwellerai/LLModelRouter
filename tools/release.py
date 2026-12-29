#!/usr/bin/env python3
"""Prepare local LLModelRouter candidates. No upload, tag or registry access."""
import argparse
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
TARGETS = [f"{system}-{cpu}" for system in ("linux", "darwin", "windows")
           for cpu in ("amd64", "arm64")]
DOCS = ("LICENSE", "NOTICE", "THIRD_PARTY_NOTICES.md", "README.md", "web/favicon.svg",
        "CHANGELOG.md", "SECURITY.md", "CONTRIBUTING.md", "CODE_OF_CONDUCT.md",
        "SUPPORT.md", "licenses/Unicode.txt",
        "deploy/Caddyfile.example", "deploy/config.team.example.json", "deploy/gw",
        "deploy/llmodelrouter.service")
# Local media linked from the packaged README. Keep the list explicit.
README_MEDIA = """dashboard.png architecture.svg maintenance.mp4 models.png backends.png
advisor.png usage.png requests.png playground.png replays.png""".split()
GUIDES = """advisor api architecture batches configuration development distribution
getting-started keys-and-limits observability operations production replay-and-feedback
routing security web-ui""".split()
WEB = set("app.css app.js charts.js dom.js favicon.svg index.html me.html me.js theme.js".split())


def run(*args, **env):
    return subprocess.check_output(args, env={**os.environ, **env}, text=True).strip()


def revision():
    if not (ROOT / ".git").exists():
        return "unknown"
    if run("git", "status", "--porcelain", "--untracked-files=normal"):
        return "unknown"
    return run("git", "rev-parse", "--verify", "HEAD")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def archive(path, files):
    """Normalize ordering, ownership, mode and dates. Reopen and compare every byte."""
    if path.suffix == ".zip":
        with zipfile.ZipFile(path, "x") as z:
            for name, data in sorted(files.items()):
                info = zipfile.ZipInfo(name)
                info.create_system = 3
                info.external_attr = (0o100755 if name.endswith(".exe") else 0o100644) << 16
                z.writestr(info, data, compress_type=zipfile.ZIP_DEFLATED)
        with zipfile.ZipFile(path) as z:
            ok = sorted(z.namelist()) == sorted(files) and all(
                z.read(n) == d for n, d in files.items())
    else:
        with path.open("xb") as f, gzip.GzipFile(filename="", fileobj=f, mode="wb", mtime=0) as g:
            with tarfile.open(fileobj=g, mode="w") as tar:
                for name, data in sorted(files.items()):
                    info = tarfile.TarInfo(name)
                    info.size = len(data)
                    info.mode = 0o755 if name.endswith(("/llmodelrouter", "/deploy/gw")) else 0o644
                    tar.addfile(info, io.BytesIO(data))
        with tarfile.open(path) as tar:
            ok = sorted(tar.getnames()) == sorted(files) and all(
                tar.extractfile(n).read() == d for n, d in files.items())
    if not ok:
        raise ValueError(f"archive verification failed: {path}")


def build(target, version, rev, notices, tmp, out):
    system, cpu = target.split("-")
    env = dict(GOOS=system, GOARCH=cpu)
    stem = f"llmodelrouter-v{version}-{target}"
    windows = system == "windows"
    exe = "llmodelrouter.exe" if windows else "llmodelrouter"
    binary = tmp / exe
    print("Building", stem, flush=True)
    packages = run("go", "list", "-deps", ".", **env).splitlines()
    for pkg in packages:
        if pkg.startswith("vendor/") and not re.match(r"vendor/golang.org/x/(crypto|net|sys|text)/", pkg):
            raise ValueError(f"review new vendored package {pkg}")
    run("go", "build", "-trimpath", "-buildvcs=false", "-ldflags",
        f"-s -w -X main.revision={rev}", "-o", binary, ".", **env)
    meta = run("go", "version", "-m", binary)
    for value in ("GOOS=" + system, "GOARCH=" + cpu, "CGO_ENABLED=0"):
        if value not in meta.split():
            raise ValueError(f"unexpected binary metadata, missing {value}")
    files = {**notices, exe: binary.read_bytes()}
    # Component inventory for this executable, excluding the separate container CA bundle.
    bom = {"bomFormat": "CycloneDX", "specVersion": "1.5", "version": 1,
           "metadata": {"component": {
               "type": "application", "name": "LLModelRouter", "version": version,
               "copyright": "Copyright 2026 Indweller AI",
               "hashes": [{"alg": "SHA-256", "content": digest(files[exe])}],
               "licenses": [{"license": {"id": "AGPL-3.0-only"}}],
               "properties": [{"name": "llmodelrouter:revision", "value": rev},
                              {"name": "llmodelrouter:target", "value": target}]}},
           "components": [{"type": "library", "name": "Go runtime and standard library",
                           "version": run("go", "env", "GOVERSION"),
                           "properties": [{"name": "go:package", "value": pkg}
                                          for pkg in sorted(packages)
                                          if pkg.split("/")[0] != "llmodelrouter"]}]}
    files["sbom.cdx.json"] = (json.dumps(bom, indent=2) + "\n").encode()
    archive(out / (stem + (".zip" if windows else ".tar.gz")),
            {stem + "/" + name: data for name, data in files.items()})


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", type=Path, default=ROOT / "dist")
    cli.add_argument("--require-clean", action="store_true")
    cli.add_argument("--target", choices=TARGETS, action="append")
    args = cli.parse_args()
    out = args.out.resolve()
    os.chdir(ROOT)
    if {p.name for p in Path("web").iterdir() if not p.name.startswith((".", "_"))} != WEB:
        cli.error("review the embedded web file list before packaging")
    if out.exists():
        cli.error(f"{out} already exists, choose a new output directory")
    for key in ("GOOS", "GOARCH", "GOAMD64", "GOARM64", "GOEXPERIMENT"):
        os.environ.pop(key, None)
    os.environ.update(CGO_ENABLED="0", GOFLAGS="", GOENV="off",
                      GOWORK="off", GOPROXY="off", GOTOOLCHAIN="auto")
    rev = revision()
    if args.require_clean and rev == "unknown":
        cli.error("a clean commit is required")
    if run("go", "list", "-m", "all") != "llmodelrouter":
        cli.error("review new module dependencies before packaging")
    version = json.loads(run("go", "run", "-buildvcs=false", ".", "version", "--json"))["version"]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version) or not re.search(
            rf"^## {re.escape(version)}(?: |$)", Path("CHANGELOG.md").read_text(), re.M):
        cli.error("version and changelog disagree")
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".llmr-pack-", dir=out.parent) as work:
        tmp = Path(work)
        ready = tmp / "ready"
        ready.mkdir()
        run("sh", "tools/go-notices.sh", tmp / "licenses")
        notices = {n: Path(n).read_bytes() for n in DOCS}
        for name in README_MEDIA:
            media = Path("docs/assets", name)
            notices[media.as_posix()] = media.read_bytes()
        for guide in GUIDES:
            p = Path("docs", guide + ".md")
            notices[p.as_posix()] = p.read_bytes()
        notices.update({str(p.relative_to(tmp)): p.read_bytes() for p in (tmp / "licenses").iterdir()})
        for target in args.target or TARGETS:
            build(target, version, rev, notices, tmp, ready)
        sums = [f"{digest(p.read_bytes())}  {p.name}\n" for p in sorted(ready.iterdir())]
        (ready / "SHA256SUMS").write_text("".join(sums))
        if args.require_clean and revision() != rev:
            cli.error("source changed during build")
        ready.rename(out)
    print(f"Verified {len(sums)} archive(s) for revision {rev} in {out}")


if __name__ == "__main__":
    main()
