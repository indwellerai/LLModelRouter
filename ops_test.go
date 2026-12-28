package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"
)

// M12: the certificate served is the pair loaded (and pinned) at start,
// even when the files change before the listener starts.
func TestServedCertificateIsThePinnedOne(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	writeTestCert(t, certPath, keyPath)
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	pin := certPin(pair.Certificate[0])
	writeTestCert(t, certPath, keyPath) // rotated between the pin and the listener

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})}
	serveCertificate(srv, pair)
	go srv.ServeTLS(ln, "", "")
	defer srv.Close()
	conn, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if got := certPin(conn.ConnectionState().PeerCertificates[0].Raw); got != pin {
		t.Fatalf("served %s, pinned %s", got, pin)
	}
}

// writeTestCert writes a self-signed certificate and key for 127.0.0.1.
func writeTestCert(t *testing.T, certPath, keyPath string) {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, _ := rand.Int(rand.Reader, big.NewInt(1<<62))
	tmpl := &x509.Certificate{SerialNumber: serial, Subject: pkix.Name{CommonName: "router"}, NotBefore: time.Now().Add(-time.Hour),
		NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &k.PublicKey, k)
	if err != nil {
		t.Fatal(err)
	}
	kd, _ := x509.MarshalECPrivateKey(k)
	os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kd}), 0o600)
}

// M8: the healthcheck asks the address the router listens on.
func TestA34HealthcheckAddr(t *testing.T) {
	for listen, want := range map[string]string{
		":4000":          "127.0.0.1:4000",
		"0.0.0.0:4000":   "127.0.0.1:4000",
		"[::]:4000":      "127.0.0.1:4000",
		"10.0.0.5:4000":  "10.0.0.5:4000",
		"[::1]:4000":     "[::1]:4000",
		"localhost:4000": "localhost:4000",
	} {
		if got := healthAddr(listen); got != want {
			t.Errorf("%q: %q, want %q", listen, got, want)
		}
	}
}

// M3: gw reads /health over HTTPS when plain HTTP gets an error page (a TLS
// listener's 400, which curl doesn't fail on).
func TestAudit62GwHealthTriesHTTPS(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not installed")
	}
	gw, _ := filepath.Abs("deploy/gw")
	dir, bin := t.TempDir(), t.TempDir()
	os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/usr/bin/env bash\nexit 0\n"), 0o755)
	os.WriteFile(filepath.Join(bin, "curl"), []byte(`#!/usr/bin/env bash
for a in "$@"; do
  case "$a" in
    http://*)  echo "Client sent an HTTP request to an HTTPS server."; exit 0 ;;
    https://*) echo '{"status":"ok","inflight":0}'; exit 0 ;;
  esac
done
exit 7
`), 0o755)
	cmd := exec.Command("bash", gw, "status")
	cmd.Env = append(os.Environ(), "MR_DIR="+dir, "PATH="+bin+":"+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if !strings.Contains(string(out), `"status":"ok"`) || strings.Contains(string(out), "Client sent") {
		t.Fatalf("gw status printed %q", out)
	}
}

// L2: the production default (require_limits) end to end: a complete
// config serves; one without limits doesn't start.
func TestAudit79ProductionDefaultServes(t *testing.T) {
	requireLimitsDefault = true
	defer func() { requireLimitsDefault = false }()
	s, tok := a15Server(t, `{"media_urls":"public","max_generation_seconds":600,"max_request_seconds":900,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","max_concurrent":4,"metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`); w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	if _, err := parseConfig([]byte(`{"models":[{"name":"m","backends":[{"url":"http://x:1/v1"}]}]}`)); err == nil {
		t.Fatal("a config without limits loaded")
	}
}

// H1: every pin of the build toolchain is the same patch (1.27.3 for the
// crypto/x509 security fix; 1.27.4, for GO-2026-6859;
// 1.27.5, for GO-2026-7037/7038/7039/7049/7051/7052), so none
// of them can fall behind the others.
func TestAudit100ToolchainPins(t *testing.T) {
	for file, want := range map[string]string{
		"go.mod":         "\ngo 1.27.5\n",
		"Dockerfile":     "FROM golang:1.27.5-alpine ",
		"tools/check.sh": "minGo=go1.27.5\n",
	} {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(data), want) {
			t.Fatalf("%s doesn't pin %q", file, strings.TrimSpace(want))
		}
	}
	data, _ := os.ReadFile("tools/check.sh")
	if old := regexp.MustCompile(`golang:1\.27\.[0-3]\b`).FindString(string(data)); old != "" {
		t.Fatalf("tools/check.sh still runs the Linux suite in %s", old)
	}
}

// M3: the healthcheck asks the address and scheme the running router bound,
// and that router: a listen or TLS edit waiting for a restart doesn't move
// it, and another process on the port doesn't pass.
func TestAudit114HealthcheckApplied(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	write := func(listen, extra string) {
		if err := os.WriteFile(cfgPath, []byte(`{"listen":"`+listen+`"`+extra+`,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	ts := httptest.NewUnstartedServer(nil)
	bound := ts.Listener.Addr().String()
	write(bound, "")
	s, err := newServer(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeStores(s) })
	ts.Config.Handler = s.routes()
	ts.Start()
	defer ts.Close()
	if err := writeListening(s.cfg.Load().DataDir, listening{Addr: healthAddr(bound), Scheme: "http", Instance: s.instance}); err != nil {
		t.Fatal(err)
	}
	// Edited to another port with TLS, and reloaded: both wait for restart.
	write("127.0.0.1:1", `,"tls_cert":"c.pem","tls_key":"k.pem"`)
	s.reload()
	if s.cfg.Load().Listen != bound {
		t.Fatalf("reload applied listen %q", s.cfg.Load().Listen)
	}
	if addr, scheme, _ := healthTarget(cfgPath); addr != "127.0.0.1:1" || scheme != "https" {
		t.Fatalf("the config names %s %s", scheme, addr) // what the healthcheck used to ask
	}
	l, err := appliedTarget(cfgPath)
	if err != nil || l.Addr != bound || l.Scheme != "http" || l.Instance != s.instance {
		t.Fatalf("applied target %+v %v", l, err)
	}
	if err := probeHealth(l); err != nil {
		t.Fatalf("running router unhealthy: %v", err)
	}
	// Another process on the recorded port: not this router.
	if err := probeHealth(listening{Addr: l.Addr, Scheme: l.Scheme, Instance: "0123456789abcdef"}); err == nil {
		t.Fatal("another instance passed")
	}
	// No record (a router in earlier builds): the config's address, any instance.
	os.Remove(filepath.Join(s.cfg.Load().DataDir, listeningFile))
	if l, err := appliedTarget(cfgPath); err != nil || l.Addr != "127.0.0.1:1" || l.Scheme != "https" || l.Instance != "" {
		t.Fatalf("without a record: %+v %v", l, err)
	}
}

// L2: CI and the release checks fuzz every package through one script.
func TestAudit114FuzzEveryPackage(t *testing.T) {
	for path, want := range map[string]string{
		".github/workflows/ci.yml": "tools/fuzz.sh",
		"tools/check.sh":           "tools/fuzz.sh",
		"tools/fuzz.sh":            "for d in . internal/*",
	} {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), want) {
			t.Errorf("%s doesn't run %q", path, want)
		}
	}
}

// L2: cancelcheck connects where its URL says, verified, unless told
// otherwise; --local keeps the URL's port.
func TestAudit121CancelcheckTarget(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash")
	}
	for args, want := range map[string]string{
		"https://router.local":                    "curl args:\n",
		"--local https://router.local:8443/x":     "curl args: --resolve router.local:8443:127.0.0.1\n",
		"--local -k https://router.local":         "curl args: --resolve router.local:443:127.0.0.1 -k\n",
		"--cacert /etc/ca.pem https://gw.example": "curl args: --cacert /etc/ca.pem\n",
		"http://127.0.0.1:4000":                   "curl args:\n",
	} {
		cmd := exec.Command("bash", append(append([]string{"tools/cancelcheck.sh", "--print-target"}, strings.Fields(args)...), "nokey", "m", "http://e/metrics", "x")...)
		out, err := cmd.Output()
		if err != nil || !strings.HasSuffix(string(out), want) || !strings.HasPrefix(string(out), "target: ") {
			t.Errorf("%s: %v\n%s", args, err, out)
		}
	}
}

// M5: the Caddy template publishes the API and /health, not /ready. It also publishes the key holder's page (/ui/me.html and its static
// files), never the dashboard, its code, the admin API or /metrics.
func TestAudit124CaddyLeavesReadyOnLAN(t *testing.T) {
	src, err := os.ReadFile("deploy/Caddyfile.example")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(src), "\n") {
		if l := strings.TrimSpace(line); strings.HasPrefix(l, "@public path") {
			paths := strings.Fields(strings.TrimPrefix(l, "@public path"))
			if slices.Contains(paths, "/ready") || !slices.Contains(paths, "/health") || !slices.Contains(paths, "/ui/me.html") {
				t.Fatalf("published paths: %s", l)
			}
			for _, p := range paths {
				if p == "/ui/" || p == "/ui/*" || p == "/ui/app.js" || p == "/metrics" || strings.HasPrefix(p, "/admin") || p == "/" {
					t.Fatalf("publishes %s: %s", p, l)
				}
			}
			return
		}
	}
	t.Fatal("no @public matcher")
}

// L2: healthcheck accepts an https answer only with the certificate the
// router recorded serving (an earlier build accepted any).
func TestAudit124HealthcheckPinsCertificate(t *testing.T) {
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"status":"ok","instance":"i1"}`))
	}))
	defer ts.Close()
	l := listening{Addr: ts.Listener.Addr().String(), Scheme: "https", Instance: "i1", CertSHA256: certPin(ts.Certificate().Raw)}
	if err := probeHealth(l); err != nil {
		t.Fatalf("the recorded certificate: %v", err)
	}
	wrong := l
	wrong.CertSHA256 = strings.Repeat("0", 64)
	if err := probeHealth(wrong); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Fatalf("another certificate: %v", err)
	}
	none := l
	none.CertSHA256 = ""
	if err := probeHealth(none); err == nil {
		t.Fatal("a self-signed certificate without a pin passed")
	}
	// The pin is kept in the record healthcheck reads.
	dir := t.TempDir()
	if err := writeListening(dir, l); err != nil {
		t.Fatal(err)
	}
	if got, ok := readListening(filepath.Join(dir, listeningFile)); !ok || got.CertSHA256 != l.CertSHA256 {
		t.Fatalf("record %+v", got)
	}
}

// SUPPLY-002: the proxy that runs and the one setup validates with are the
// same Caddy, pinned by digest.
func TestA128CaddyPinsMatch(t *testing.T) {
	pin := regexp.MustCompile(`caddy:[0-9.]+@sha256:[0-9a-f]{64}`)
	var pins []string
	for _, f := range []string{"deploy/proxy.compose.yml", "deploy/proxy-setup.sh"} {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		all := pin.FindAllString(string(data), -1)
		if len(all) != 1 {
			t.Fatalf("%s: want one digest-pinned caddy image, have %q", f, all)
		}
		if regexp.MustCompile(`caddy:[0-9.]+[^@0-9.]`).MatchString(strings.ReplaceAll(string(data), all[0], "")) {
			t.Fatalf("%s: a caddy image without a digest", f)
		}
		pins = append(pins, all[0])
	}
	if pins[0] != pins[1] {
		t.Fatalf("different Caddy pins: %q", pins)
	}
}

// DEPLOY-003: the production guide's restore is the offline drill, not a
// second router.
func TestA130ProductionRunbookOffline(t *testing.T) {
	data, err := os.ReadFile("docs/production.md")
	if err != nil {
		t.Fatal(err)
	}
	doc := strings.Join(strings.Fields(string(data)), " ")
	i := strings.Index(doc, "**Restore drill**")
	if i < 0 {
		t.Fatal("no restore drill in docs/production.md")
	}
	drill := doc[i:min(len(doc), i+1500)]
	if !strings.Contains(drill, "tools/restore-drill.sh") || !strings.Contains(drill, "llmodelrouter inspect") {
		t.Fatalf("the restore drill doesn't name the offline tool: %s", drill)
	}
	if strings.Contains(doc, "127.0.0.1:4100") || strings.Contains(drill, "start a second router") {
		t.Fatal("docs/production.md still tells operators to start a second router")
	}
}

// SUPPLY-002: the edge's accepted advisories are for the pinned digest, each
// with a review-by date and a reason, and check.sh and CI scan the edge.
func TestA130EdgeWaiversCover(t *testing.T) {
	compose, err := os.ReadFile("deploy/proxy.compose.yml")
	if err != nil {
		t.Fatal(err)
	}
	pin := regexp.MustCompile(`caddy:[0-9.]+@(sha256:[0-9a-f]{64})`).FindSubmatch(compose)
	if pin == nil {
		t.Fatal("no pinned caddy image")
	}
	data, err := os.ReadFile("deploy/caddy-waivers.txt")
	if err != nil {
		t.Fatal(err)
	}
	line := regexp.MustCompile(`^GO-\d{4}-\d+ review-by (\d{4}-\d\d-\d\d) \S.{20,}$`)
	var digest string
	n := 0
	for _, l := range strings.Split(string(data), "\n") {
		switch {
		case strings.HasPrefix(l, "# digest:"):
			digest = strings.TrimSpace(strings.TrimPrefix(l, "# digest:"))
		case l == "" || strings.HasPrefix(l, "#"):
		default:
			m := line.FindStringSubmatch(l)
			if m == nil {
				t.Fatalf("waiver line %q: want `GO-YYYY-N review-by YYYY-MM-DD reason`", l)
			}
			if _, err := time.Parse(time.DateOnly, m[1]); err != nil {
				t.Fatalf("waiver line %q: %v", l, err)
			}
			n++
		}
	}
	if digest != string(pin[1]) || n == 0 {
		t.Fatalf("waivers for %q (%d lines), but the proxy pins %s", digest, n, pin[1])
	}
	for _, f := range []string{"tools/check.sh", ".github/workflows/ci.yml"} {
		if b, err := os.ReadFile(f); err != nil || !strings.Contains(string(b), "tools/edge-scan.sh") {
			t.Fatalf("%s doesn't run tools/edge-scan.sh", f)
		}
	}
}

// SUPPLY-002: the Caddyfile gw proxy writes names the template it was made
// from, and gw status (and rebuild) warn when the proxy's copy is older than
// the template, or has request_body while GO-2026-6859 is waived.
func TestA132EdgeStamp(t *testing.T) {
	shell := a132Shell(t)
	setup, err := os.ReadFile("deploy/proxy-setup.sh")
	if err != nil {
		t.Fatal(err)
	}
	const open = `python3 - "$site" "$mode" "$MR_PORT" deploy/Caddyfile.example "$tmp" <<'EOF'` + "\n"
	i := strings.Index(string(setup), open)
	j := strings.Index(string(setup)[i+len(open):], "\nEOF\n")
	if i < 0 || j < 0 {
		t.Fatal("proxy-setup.sh's render step not found")
	}
	render := string(setup)[i+len(open) : i+len(open)+j]

	root := t.TempDir()
	mr, bin := filepath.Join(root, "mr"), filepath.Join(root, "bin")
	for _, d := range []string{filepath.Join(mr, "deploy"), filepath.Join(mr, "proxy"), bin} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, f := range []string{"deploy/gw", "deploy/Caddyfile.example", "deploy/caddy-waivers.txt"} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(mr, f), b, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\nexit 0\n"), 0o700)
	os.WriteFile(filepath.Join(bin, "curl"), []byte("#!/bin/sh\nexit 7\n"), 0o700)
	script := filepath.Join(root, "render.py")
	os.WriteFile(script, []byte(render), 0o600)
	caddyfile := filepath.Join(mr, "proxy", "Caddyfile")
	cmd := exec.Command("python3", script, "router.local", "local", "4000", "deploy/Caddyfile.example", caddyfile)
	cmd.Dir = mr
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("render: %v: %s", err, out)
	}
	fresh, _ := os.ReadFile(caddyfile)
	if !strings.HasPrefix(string(fresh), "# rendered from deploy/Caddyfile.example sha256:") || !strings.Contains(string(fresh), "router.local {\n\ttls internal\n") {
		t.Fatalf("rendered:\n%s", fresh)
	}
	status := func() string {
		t.Helper()
		cmd := exec.Command(shell, filepath.Join(mr, "deploy", "gw"), "status")
		cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "MR_DIR="+mr, "MR_PORT=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("gw status: %v: %s", err, out)
		}
		return string(out)
	}
	if out := status(); strings.Contains(out, "WARNING") {
		t.Fatalf("fresh Caddyfile warned:\n%s", out)
	}
	stale := strings.Replace(string(fresh), "sha256:", "sha256:0", 1)[:len(fresh)]
	os.WriteFile(caddyfile, []byte(stale), 0o600)
	if out := status(); !strings.Contains(out, "made from an older deploy/Caddyfile.example") {
		t.Fatalf("stale Caddyfile: no warning:\n%s", out)
	}
	unstamped := strings.SplitN(string(fresh), "\n", 2)[1]
	withBody := strings.Replace(unstamped, "\treverse_proxy", "\trequest_body {\n\t\t\tmax_size 64MB\n\t\t}\n\t\treverse_proxy", 1)
	os.WriteFile(caddyfile, []byte(withBody), 0o600)
	if out := status(); !strings.Contains(out, "made from an older") || !strings.Contains(out, "has request_body, which can crash this Caddy") {
		t.Fatalf("legacy Caddyfile: want both warnings:\n%s", out)
	}
}

// SUPPLY-001: the Caddy waivers added for this image hold only while the edge
// doesn't reach that code: no ACME server or PKI routes (go-jose, chi), and
// no outbound proxy for Caddy (GO-2026-7049).
func TestFix0774EdgeWaiversHold(t *testing.T) {
	waivers, err := os.ReadFile("deploy/caddy-waivers.txt")
	f774OK(t, err)
	caddyfile, err := os.ReadFile("deploy/Caddyfile.example")
	f774OK(t, err)
	compose, err := os.ReadFile("deploy/proxy.compose.yml")
	f774OK(t, err)
	waived := func(id string) bool { return strings.Contains(string(waivers), "\n"+id+" ") }
	if waived("GO-2026-6810") || waived("GO-2026-6824") {
		for i, line := range strings.Split(string(caddyfile), "\n") {
			code, _, _ := strings.Cut(line, "#")
			if strings.Contains(code, "acme_server") || strings.Contains(code, "pki") {
				t.Fatalf("deploy/Caddyfile.example:%d: %s (go-jose and chi are waived because no ACME server runs)", i+1, strings.TrimSpace(line))
			}
		}
	}
	if waived("GO-2026-7049") {
		for _, v := range []string{"HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "environment:", "env_file"} {
			if strings.Contains(string(compose), v) {
				t.Fatalf("deploy/proxy.compose.yml sets %s (GO-2026-7049 is waived because Caddy uses no proxy)", v)
			}
		}
	}
}
