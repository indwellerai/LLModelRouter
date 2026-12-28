package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"net/netip"
	"net/url"
	"slices"
	"strings"

	"llmodelrouter/internal/rawjson"
)

// Media links clients send (an image_url, a file_url) are fetched by the
// backend, from its network, not by the router: a link to the backend's
// own host, the LAN or a cloud metadata address would have the backend
// fetch from places the client can't reach itself. media_urls says which
// links are passed on:
//
//   - "public" (the default): http and https links to public hosts only;
//     not to an address that is loopback, private, link-local, CGNAT or
//     otherwise not globally routable, nor to a name that is one label, a
//     number, localhost, or under .local, .localhost, .internal, .lan or
//     .home.arpa.
//   - "any": every link (the backend restricts its own fetching).
//   - "none": no links; media inline (data: URLs) only.
//
// media_url_hosts, when set, narrows "public" and "any" further: a link must
// name one of those hosts, or a name under one.
//
// The check reads the link as written. It can't see what the backend's
// fetcher resolves a public name to, or where a redirect leads: those are
// the backend's media settings to restrict (vLLM's allowed media domains),
// and its host's egress rules. An allowlist of hosts the operator trusts
// is the only part of that the router can enforce.

// mediaFields are the request fields media input sits in, by endpoint: the
// prompt fields that carry messages and input, and an image edit's images
// and mask. Not the schema fields (tools, functions, response_format,
// text): a link there is a default or an example the template carries as
// text, which nothing fetches.
func mediaFields(endpoint string) []string {
	if f, ok := endpointPromptFields[endpoint]; ok {
		return f // the fields measurePrompt reads
	}
	return []string{"messages", "input", "prompt", "system", "instructions"}
}

// mediaCheck is what scanning a request's media links found: a link the
// policy refuses, or that the request was too deep or too large to read in
// full (so what wasn't read can't be passed on as checked).
type mediaCheck struct {
	link       string
	incomplete bool
}

// mediaURLRefused scans req's media fields for a link policy (and the
// hosts allowlist, when set) refuses. The scan is bounded (scanMaxDepth,
// scanMaxElems); past the bound it stops and reports the request incomplete.
func mediaURLRefused(endpoint string, req map[string]json.RawMessage, policy string, hosts ...string) mediaCheck {
	var c mediaCheck
	if policy == "any" && len(hosts) == 0 {
		return c
	}
	budget := scanMaxElems
	for _, k := range mediaFields(endpoint) {
		if v, ok := req[k]; ok {
			refusedIn(v, "", policy, hosts, 0, &budget, &c)
			if c.link != "" || c.incomplete {
				return c
			}
		}
	}
	return c
}

// templateMedia checks a route's defaults or overrides as mediaURLRefused
// checks a client's request, over the media fields of every endpoint they
// apply to (paramEndpoints).
func templateMedia(p map[string]json.RawMessage, policy string, hosts []string) error {
	for _, endpoint := range slices.Sorted(maps.Keys(paramEndpoints)) {
		c := mediaURLRefused(endpoint, p, policy, hosts...)
		switch {
		case c.incomplete:
			return fmt.Errorf("too deep or too large to check its media links (media_urls)")
		case c.link != "":
			return fmt.Errorf("media link %q is refused by media_urls %q (or media_url_hosts)", safeURL(c.link), policy)
		}
	}
	return nil
}

// refusedIn walks one JSON value (under key) for media links policy
// refuses, recording the first in c. It returns false to stop the walk.
func refusedIn(raw []byte, key, policy string, hosts []string, depth int, budget *int, c *mediaCheck) bool {
	if depth > scanMaxDepth || *budget <= 0 {
		c.incomplete = true
		return false
	}
	*budget--
	i := rawjson.SkipSpace(raw, 0)
	if i >= len(raw) {
		return true
	}
	switch raw[i] {
	case '{':
		ok := true
		rawjson.EachField(raw, func(k, v []byte) bool {
			// Matched as a case-insensitive decoder (Go's encoding/json)
			// reads it: a link under "Image_URL" is one such a backend
			// fetches, and passed unchecked in earlier builds.
			name := rawjson.Fold(string(k))
			j := rawjson.SkipSpace(v, 0)
			if j < len(v) && v[j] == '"' && (mediaLinkKey(name, key) || mediaSourceKey(name, key)) {
				var s string
				if json.Unmarshal(v, &s) == nil && (mediaLinkKey(name, key) || mediaDataLink(s)) && !mediaLinkAllowed(s, policy, hosts...) {
					c.link = s
					ok = false
				}
				return ok
			}
			ok = refusedIn(v, name, policy, hosts, depth+1, budget, c)
			return ok
		})
		return ok
	case '[':
		ok := true
		rawjson.EachElem(raw, func(e []byte) bool {
			ok = refusedIn(e, key, policy, hosts, depth+1, budget, c)
			return ok
		})
		return ok
	}
	return true
}

// mediaLinkKey reports a field holding a media link: image_url.url (chat),
// a Responses image_url or file_url, video_url / audio_url (vLLM), and an
// image edit's images[].image_url and mask.image_url. The media count
// (mediaLink, estimate.go) reads the same keys.
func mediaLinkKey(key, parent string) bool {
	switch key {
	case "image_url", "file_url", "video_url", "audio_url":
		return true
	case "url":
		switch parent {
		case "image_url", "video_url", "audio_url", "file", "input_audio", "input_video":
			return true
		}
	}
	return false
}

// mediaSourceKey reports a field whose string is inline media or, for some
// engines, a source to fetch: an input_audio's or input_video's data, which
// llama.cpp also takes as a URL or a local path (before, such
// a source passed every media_urls policy). mediaDataLink tells which.
func mediaSourceKey(key, parent string) bool {
	return key == "data" && (parent == "input_audio" || parent == "input_video")
}

// mediaDataLink reports a data source that isn't inline data: one with a
// URL scheme (http:, file:, ...; data: is inline) or written as a path.
// Base64 has no ':', '.', '~' or '\', but can start with '/' (an MP3 frame
// encodes as "//uQ..."): a value starting with '/' is inline when it is
// well-formed base64 (an earlier build also required it to be longer
// than any path, which refused short clips, and before that every such
// value was a path). llama.cpp decodes data as base64 and takes local files
// as file:// links, which are checked as links.
func mediaDataLink(s string) bool {
	s = strings.TrimSpace(s)
	switch {
	case strings.HasPrefix(s, "/"):
		return !wellFormedBase64(s)
	case strings.HasPrefix(s, "./"), strings.HasPrefix(s, "../"), strings.HasPrefix(s, "~"), strings.HasPrefix(s, "\\"):
		return true
	}
	if i := strings.IndexByte(s, ':'); i > 0 {
		return mediaScheme(s) != "data"
	}
	return false
}

// wellFormedBase64 reports standard base64: its alphabet (whitespace
// apart), a length that is a multiple of 4, and '=' only as end padding.
func wellFormedBase64(s string) bool {
	n, pad := 0, 0
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == ' ' || c == '\n' || c == '\r' || c == '\t':
			continue
		case c == '=':
			pad++
		case pad > 0:
			return false
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '+', c == '/':
		default:
			return false
		}
		n++
	}
	return n > 0 && n%4 == 0 && pad <= 2
}

// mediaLinkAllowed reports whether policy, and the hosts allowlist when one
// is given, let link be passed on. Inline media (data:) always is.
func mediaLinkAllowed(link, policy string, hosts ...string) bool {
	if mediaScheme(link) == "data" {
		return true // inline: counted as media (isMedia reads the same scheme)
	}
	u, err := url.Parse(strings.TrimSpace(link))
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if policy == "none" {
		return false
	}
	if len(hosts) > 0 && ((scheme != "http" && scheme != "https") || !listedHost(u.Hostname(), hosts)) {
		return false
	}
	if policy == "any" {
		return true
	}
	if scheme != "http" && scheme != "https" {
		return false
	}
	return publicHost(u.Hostname())
}

// listedHost reports a host that is one of hosts, or a name under one
// ("cdn.images.example.com" under "images.example.com"; not
// "images.example.com.evil.net", nor "notimages.example.com").
func listedHost(host string, hosts []string) bool {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if host == "" {
		return false
	}
	for _, h := range hosts {
		if host == h || strings.HasSuffix(host, "."+h) {
			return true
		}
	}
	return false
}

// validMediaHost says what is wrong with a media_url_hosts entry ("" if
// nothing): a lowercase host name or address, without a scheme, port,
// path or wildcard (a listed host covers the names under it).
func validMediaHost(h string) string {
	switch {
	case h == "":
		return "is empty"
	case strings.Contains(h, "*"):
		return "has a wildcard (a listed host already covers the names under it)"
	case strings.Contains(h, "://"):
		return "has a scheme (list the host name only)"
	case strings.ContainsAny(h, "/?#@ "):
		return "isn't a host name (list the host name only, without a path)"
	case h != strings.ToLower(h):
		return "isn't lowercase"
	case strings.HasSuffix(h, "."):
		return "ends in a dot"
	}
	if _, err := netip.ParseAddr(h); err == nil {
		return ""
	}
	if strings.Contains(h, ":") {
		return "has a port (list the host name only)"
	}
	return ""
}

// publicHost reports a host name or address that isn't the backend's own
// host, its network, or a name only it (or its LAN) can resolve.
func publicHost(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if host == "" {
		return false
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return publicAddr(ip.Unmap())
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return false // "intranet", "2130706433": a local name, or an address as a number
	}
	numeric := true
	for _, l := range labels {
		if !numericLabel(l) {
			numeric = false
			break
		}
	}
	if numeric {
		return false // "127.1", "0x7f.0.0.1": an address in a form some resolvers accept
	}
	for _, suffix := range []string{"localhost", "local", "internal", "lan", "home.arpa"} {
		if host == suffix || strings.HasSuffix(host, "."+suffix) {
			return false
		}
	}
	return true
}

// numericLabel reports a label that is a number (decimal, octal or hex).
func numericLabel(l string) bool {
	if l == "" {
		return false
	}
	if rest, ok := strings.CutPrefix(l, "0x"); ok {
		l = rest
		for _, c := range l {
			if !strings.ContainsRune("0123456789abcdef", c) {
				return false
			}
		}
		return true
	}
	for _, c := range l {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

var nonPublicPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"), // CGNAT
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("64:ff9b::/96"), // NAT64: an IPv4 address behind it
	netip.MustParsePrefix("2002::/16"),    // 6to4: likewise
}

func publicAddr(ip netip.Addr) bool {
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return false
	}
	for _, p := range nonPublicPrefixes {
		if p.Contains(ip) {
			return false
		}
	}
	return true
}

// mediaURLNote is the startup note for a router passing media links on
// without a hosts allowlist ("" when it doesn't): the check reads links as
// written, so where they lead is the backend's (and its network's) to
// restrict.
func mediaURLNote(cfg *Config) string {
	if cfg.MediaURLs == "none" || len(cfg.MediaURLHosts) > 0 {
		return ""
	}
	return fmt.Sprintf("media_urls is %q without media_url_hosts: clients' media links are checked as written, not where their names resolve or redirect to. Restrict the backends' media fetching (DNS, redirects, egress) or list the hosts clients may link to; for callers you don't trust, set media_urls to \"none\"", cmp.Or(cfg.MediaURLs, "public"))
}
