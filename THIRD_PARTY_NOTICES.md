# LLModelRouter distribution notices

Indweller AI licenses LLModelRouter under the GNU Affero General Public License,
version 3 only (AGPL-3.0-only). See [LICENSE](LICENSE) and [NOTICE](NOTICE).
Third-party components retain their respective licenses.

The standalone program includes the web interface
under web/ and requires no separately installed JavaScript packages. Model weights and inference servers are separate.

## Compiled programs

- Go runtime and standard library, copyright The Go Authors. See licenses/Go-LICENSE and licenses/Go-PATENTS.
  The build copies the Go distribution's vendor notices for golang.org/x/crypto, net, sys and text alongside them.
  This is a conservative set across platforms. Source and toolchain releases are available at https://go.dev/dl/.
- Unicode data used by the Go libraries. See licenses/Unicode.txt and https://www.unicode.org/license.txt.
- Go embeds IANA time zone data via time/tzdata. IANA places the data in the public domain. The exceptions for
  date.c, newstrftime.3 and strftime.c concern source files outside the embedded data.
  See https://data.iana.org/time-zones/tzdb/LICENSE.

## Container only

The scratch image also contains the unmodified CA bundle from Alpine's ca-certificates-bundle package.
See licenses/CA-BUNDLE.txt for its origin, source and applicable terms. Standalone archives use system roots.

For source checkouts, tools/go-notices.sh collects the Go license files from the selected toolchain during packaging.
