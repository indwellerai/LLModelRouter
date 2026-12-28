"""Check the public guides, inline Markdown links and v1 setup examples offline."""
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]


def anchors(text):
    for heading in re.findall(r"^#+ (.*)$", text, re.M):
        title = re.sub(r"\[([^]]+)\]\([^)]+\)", r"\1", heading)
        yield re.sub(r"[^\w -]", "", title.strip().lower()).replace(" ", "-")


def main():
    names = "README CHANGELOG CONTRIBUTING CODE_OF_CONDUCT SECURITY SUPPORT THIRD_PARTY_NOTICES"
    paths = [ROOT / (name + ".md") for name in names.split()]
    paths.extend(sorted((ROOT / "docs").glob("*.md")))
    docs = {p: p.read_text(encoding="utf-8") for p in paths}
    errors = []
    count = 0
    for path, text in docs.items():
        for target in re.findall(r"\]\(([^\s)]+)\)", text):
            url = urlsplit(target)
            if url.scheme or url.netloc:
                continue
            count += 1
            dest = (path.parent / unquote(url.path)).resolve() if url.path else path
            if not dest.is_relative_to(ROOT) or not dest.is_file():
                errors.append(f"{path.name}: missing file {target}")
            elif url.fragment and unquote(url.fragment) not in anchors(docs.get(dest, "")):
                errors.append(f"{path.name}: missing heading {target}")

    version = re.search(r'^var version = "([^"]+)"', (ROOT / "main.go").read_text(), re.M)[1]
    for name, marker in [("README.md", "v"), ("CHANGELOG.md", "## "), ("SUPPORT.md", "v"),
                         ("docs/distribution.md", "v")]:
        if marker + version not in docs[ROOT / name]:
            errors.append(f"{name}: expected version {version}")

    readme = docs[ROOT / "README.md"]
    go_version = re.search(r"^go ([0-9.]+)$", (ROOT / "go.mod").read_text(), re.M)[1]
    for badge in (f"source-v{version}", f"Go-{go_version}%2B", "license-AGPL--3.0--only"):
        if f"https://img.shields.io/badge/{badge}" not in readme:
            errors.append(f"README.md: missing or stale badge {badge}")

    # Exact GNU text from https://www.gnu.org/licenses/agpl-3.0.txt, including final LF.
    license_text = (ROOT / "LICENSE").read_bytes().replace(b"\r\n", b"\n")
    if hashlib.sha256(license_text).hexdigest() != "0d96a4ff68ad6d4b6f1f30f713b18d5184912ba8dd389f86aa7710db079abcb0":
        errors.append("LICENSE differs from the GNU AGPLv3 text")
    for name in ("NOTICE", "README.md", "THIRD_PARTY_NOTICES.md", "Dockerfile",
                 "tools/release.py", "web/app.js", "main.go"):
        if "AGPL-3.0-only" not in (ROOT / name).read_text(encoding="utf-8"):
            errors.append(f"{name}: missing AGPL-3.0-only identifier")

    example = docs[ROOT / "docs/configuration.md"].split("## Complete example\n", 1)[1]
    json.loads(example.split("```json\n", 1)[1].split("```", 1)[0])
    recipes = docs[ROOT / "docs/routing.md"].split("## Recipes\n", 1)[1]
    for snippet in re.findall(r"```jsonc?\n(.*?)```", recipes, re.S):
        json.loads(snippet)
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Checked {len(paths)} documents, {count} local links, version {version}, license and setup JSON")


if __name__ == "__main__":
    main()
