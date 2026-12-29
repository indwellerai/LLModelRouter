# Preparing LLModelRouter packages

The source tree is a v1.0.0 candidate. No installation from a registry is required.
Check [security reporting](../SECURITY.md) before sharing diagnostics.

## Using a standalone archive

Choose the archive for the operating system and CPU. A successful cross-build alone does not qualify a platform.
The six build targets are Linux, macOS (`darwin`) and Windows, each for AMD64 and ARM64.
The archive contains one directory. Keep its license and notice files with the executable.

Compare the archive's SHA-256 digest against a trusted copy of SHA256SUMS before extracting it.
On Linux with all archives present run `sha256sum -c SHA256SUMS`. On macOS use
`shasum -a 256 -c SHA256SUMS`. For a single archive use `shasum -a 256 FILE` or PowerShell's
`Get-FileHash -Algorithm SHA256 FILE` and compare the entire digest for that file.
A checksum alone does not identify the publisher.

From the extracted directory run `./llmodelrouter version --json` or `.\llmodelrouter.exe version --json`.
Then start at [Create a config](getting-started.md#2-create-a-config) in a private, writable directory.
Keep credentials and runtime data outside the installation directory when replacing the executable.

## Downloading build candidates

The [Verify packages workflow](../.github/workflows/package.yml) runs on pushes to
`main` and can also be started manually. In GitHub Actions, open **Verify packages**,
select a successful run for the desired commit, and download `llmodelrouter-<commit>`
from **Artifacts** within 14 days.

Unzip the bundle before checking its manifest. It contains six standalone archives,
the matching source archive and `SHA256SUMS`. Each standalone archive includes its
own SBOM. The workflow checks all seven digests, runs the Linux AMD64 binary to
verify its revision and smoke-tests the container. Check the separate CI results
for that same commit before using a candidate.

## Drafting a GitHub Release

1. Review the changelog and confirm CI passed for the intended commit. Use a
   stable version tag matching the application version, for example `v1.0.0`.
2. Pushing the tag starts [Draft release](../.github/workflows/release.yml).
   It rebuilds the tagged commit using **Verify packages**. The draft job
   checks the exact filenames, digests and current tag target before creating
   a draft with release notes, six packages, corresponding source and checksums.
3. In **Releases**, review the draft, edit the linked summary to highlight
   changes and limitations, and complete the distribution review below.
   Only an authorized maintainer should select **Publish release**.

The workflow never publishes automatically. If an upload fails, check for a
partial draft before retrying. Review and remove an incomplete draft manually
if necessary. Never move a published tag. Use a new version for corrections.

## Building candidates

Use a Unix host with Python 3.9+, POSIX sh, Git and the Go toolchain required by go.mod already installed.
Run from the project root. No additional Python packages are required.

```sh
python3 tools/release.py --out dist
```

For a single target use `--target linux-arm64`. Repeat the option to select multiple targets.
Choose a new output directory for each run. The tool refuses to replace an existing directory.
It disables the Go module proxy, builds without CGO, normalizes archive metadata, reopens each
archive to compare contents, and generates SHA256SUMS. Each sbom.cdx.json identifies the application,
its executable digest, the Go distribution and the packages reported by Go. It is a build inventory.
It excludes separate inference servers, the container trust store and OS libraries.

Use `python3 tools/release.py --require-clean` from a clean committed checkout for release verification.
Local snapshots, dirty trees and ordinary Docker builds report revision `unknown` when no verified commit is injected.
Plain `version` retains its existing output. Repeat builds with the same toolchain and compression libraries and
compare manifests. Confirm the extracted executable runs on each target before advertising support.

## Distribution review

- For AGPL distribution, keep the [license](../LICENSE), [notices](../NOTICE) and
  third-party notices with the build. Verify the `AGPL-3.0-only` identifier in the standalone
  SBOM and the container license label.
- For public downloads, make the complete corresponding source for each binary and image
  available at no additional charge. Include local modifications, build and installation
  scripts and the relevant interface definitions. Provide clear directions alongside the download
  and test retrieval and rebuilding from a clean directory. Keep the matching source available
  as long as required by [section 6](../LICENSE). A revision identifier alone is insufficient.
- For a modified version that supports remote network interaction, verify that all remote users
  receive a prominent offer to obtain its corresponding source at no charge under section 13.
  Include API users in this check.
- Before offering separate commercial terms, verify rights for every included contribution.
  Preserve applicable third-party obligations under either arrangement.
- Verify that NOTICE credits Indweller AI for LLModelRouter. Review the origin of any third-party UI assets and keep their notices current.
- Check Go license files whenever the toolchain or module graph changes. Recheck Unicode and timezone data.
- The scratch image keeps the notice packet in `/usr/share/doc/llmodelrouter`. Its build checks the Alpine
  certificate package and exact bundle digest. If they change, verify the new source archive, licenses and
  origin before updating Dockerfile and licenses/CA-BUNDLE.txt together.
- Verify the exact image on each target. Test deployment and recovery separately.
- Run the repository checks and review the release contents. Branch builds save temporary Actions artifacts.
  Version tags also create drafts. Signing, publication and deployment remain separate steps.
