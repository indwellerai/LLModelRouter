// LLModelRouter is a small, dependency-free router for OpenAI-compatible model
// servers: per-user API keys, least-busy load balancing with failover, and
// token usage tracking with a built-in dashboard.

// A form part's header lines are refused past maxPartHeaders by mime/multipart
// itself, before it builds their map (10,000 by default): the router's own
// count comes after. Kept equal to maxPartHeaders (a test checks).
//
//go:debug multipartmaxheaders=32
package main

import (
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"text/tabwriter"
	"time"
	_ "time/tzdata" // correct local day boundaries in minimal containers (set TZ)
)

var version = "1.0.0"
var revision = "unknown" // set by the packaging build when a clean commit exists

const usageText = `LLModelRouter — OpenAI-compatible model router

Usage:
  llmodelrouter init  [-config config.json] [-profile lan|internet] [-backend URL -model NAME [-upstream NAME] [-max-concurrent N] [-max-output-tokens N]] [-key NAME]
                                                    create a starter config with a fresh admin key (and, with
                                                    -backend, a working model; with -key, a first API key)
  llmodelrouter serve [-config config.json]           run the router (default command)
  llmodelrouter key add NAME [-models a,b] [-max-concurrent N] [-daily-tokens N] [-monthly-tokens N] [-rpm N] [-log-bodies] [-priority interactive|batch] [-expires 30d|DATE] [-allow-ip CIDR ...] [-batches]
  llmodelrouter key list
  llmodelrouter key revoke ID|NAME
  llmodelrouter key rotate ID|NAME [-grace 24h]   (new token; the old one works for the grace period, 0 to 7d)
  llmodelrouter mock  [-listen :9000] [-models m1,m2] [-delay 20ms] [-engine vllm|llamacpp|sglang|none]   fake backend
  llmodelrouter healthcheck [-config config.json]     exit 0 if the local router answers /health (for Docker)
  llmodelrouter datadir [-config config.json] [-pending]   print the running router's data directory (for backups)
  llmodelrouter inspect [-config config.json] [-days 60]   load a data directory as a start would and print its
                                                    usage per day, keys and accounting state as JSON, without
                                                    serving or contacting anything (the restore drill)
  llmodelrouter report [-config config.json] [-days 1|7|30] [-json]
                                                    the Advisor's usage report from the data directory, offline:
                                                    who uses the router, what fails and why, slot use per backend
  llmodelrouter version [--json]

The config path can also be set with LLMODELROUTER_CONFIG.

Copyright 2026 Indweller AI · AGPL-3.0-only · No warranty
See LICENSE and NOTICE. Commercial licensing: hello@indweller.ai
`

func main() {
	args := os.Args[1:]
	cmd := "serve"
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		cmd, args = args[0], args[1:]
	}
	switch cmd {
	case "serve":
		cmdServe(args)
	case "init":
		cmdInit(args)
	case "key", "keys":
		cmdKey(args)
	case "mock":
		cmdMock(args)
	case "healthcheck":
		cmdHealthcheck(args)
	case "datadir":
		cmdDatadir(args)
	case "inspect":
		cmdInspect(args)
	case "report":
		fs := flag.NewFlagSet("report", flag.ExitOnError)
		cfgPath := fs.String("config", defaultConfigPath(), "path to config.json")
		days := fs.Int("days", 30, "days to cover: 1, 7 or 30")
		asJSON := fs.Bool("json", false, "print the report as JSON (as GET /admin/reports/usage has it)")
		fs.Parse(args)
		if err := cmdReport(os.Stdout, *cfgPath, *days, *asJSON); err != nil {
			log.Fatal(err)
		}
	case "version":
		fs := flag.NewFlagSet("version", flag.ExitOnError)
		asJSON := fs.Bool("json", false, "print build information as JSON")
		fs.Parse(args)
		if fs.NArg() != 0 {
			fs.Usage()
			os.Exit(2)
		}
		if !*asJSON {
			fmt.Println("llmodelrouter", version)
			return
		}
		if err := json.NewEncoder(os.Stdout).Encode(map[string]string{
			"name": "LLModelRouter", "version": version, "revision": revision,
			"go_version": runtime.Version(), "os": runtime.GOOS, "architecture": runtime.GOARCH,
		}); err != nil {
			log.Fatal(err)
		}
	case "help":
		fmt.Print(usageText)
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n%s", cmd, usageText)
		os.Exit(2)
	}
}

func defaultConfigPath() string {
	if p := os.Getenv("LLMODELROUTER_CONFIG"); p != "" {
		return p
	}
	return "config.json"
}

// serveCertificate makes srv present pair, already loaded (and pinned for
// healthcheck), to ServeTLS called without file names.
func serveCertificate(srv *http.Server, pair tls.Certificate) {
	tc := &tls.Config{}
	if srv.TLSConfig != nil {
		tc = srv.TLSConfig.Clone()
	}
	tc.Certificates = []tls.Certificate{pair}
	srv.TLSConfig = tc
}

func cmdServe(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath(), "path to config.json")
	fs.Parse(args)

	s, err := newServer(*cfgPath)
	if err != nil {
		log.Fatal(err)
	}
	// From here on logging never blocks: a stuck stdout can't stall requests.
	procLog = newAsyncWriter(os.Stderr)
	procSafe = newSafeLog(procLog)
	procSafe.learn(s.cfg.Load())
	log.SetOutput(procSafe)
	cfg := s.cfg.Load()
	s.mem = planMemory(cfg, containerMemLimit(), os.Getenv("GOMEMLIMIT"))
	applyMemory(s.mem)
	// Every request context derives from base, so shutdown can end requests
	// that outlive the drain deadline.
	base, cancelBase := context.WithCancelCause(context.Background())
	cancelRequests := func() { cancelBase(errShutdown) }
	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           s.routes(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		// Headers are small for an API; max_connections bounds connections,
		// and this the requests (streams) one HTTP/2 connection can run at once.
		MaxHeaderBytes: 64 << 10,
		HTTP2:          &http.HTTP2Config{MaxConcurrentStreams: 100},
		BaseContext:    func(net.Listener) context.Context { return base },
	}

	ctx, stop := context.WithCancel(context.Background())
	s.bg = ctx // background requests (checks, discovery, alerts) end at shutdown
	s.bgWork.goBG(func() { s.watchKeys(ctx) })
	s.bgWork.goBG(func() { s.watchConfig(ctx) })
	s.bgWork.goBG(func() { s.housekeep(ctx) })
	s.bgWork.goBG(func() { s.scraper.run(ctx) })
	s.bgWork.goBG(func() { s.batches.run(ctx) })
	done := make(chan struct{})
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	var reloading atomic.Bool
	go func() {
		defer close(done)
		for sg := range sig {
			if sg == syscall.SIGHUP {
				// Off this goroutine: a reload stuck on a slow disk must not
				// keep the SIGTERM after it from starting the drain. One at a
				// time; a SIGHUP during one is covered by the watcher anyway.
				// Tracked background work, so shutdown waits for it before
				// closing the stores; none starts after that.
				if reloading.CompareAndSwap(false, true) {
					if !s.bgWork.goBG(func() {
						defer reloading.Store(false)
						if err := s.reload(); err != nil {
							log.Printf("reload failed: %v", err)
						}
					}) {
						reloading.Store(false)
					}
				}
				continue
			}
			log.Printf("shutting down (waiting up to %s for %d open requests)", drainTimeout, s.active.Load())
			s.draining.Store(true)
			stop()
			sctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
			err := srv.Shutdown(sctx)
			cancel()
			if err != nil {
				// Drain deadline passed: end what's left (streams get an error),
				// then give their handlers a moment to record usage.
				log.Printf("shutdown: %v with %d requests still open; ending them", err, s.active.Load())
				cancelRequests()
				if !waitIdle(&s.active, forceTimeout) {
					log.Printf("shutdown: %d requests did not finish; closing connections", s.active.Load())
				}
				srv.Close()
			}
			return
		}
	}()

	log.Printf("llmodelrouter %s listening on %s — %d models, %d keys, data in %s", version, cfg.Listen, len(cfg.Models), s.keys.Count(), cfg.DataDir)
	if cfg.AdminKey == "" {
		log.Printf("warning: admin_key is empty; admin API and dashboard are disabled")
	}
	if gap := limitGap(cfg); gap != "" {
		log.Printf("note: %s; GPU work is then bounded only by max_inflight. For a shared deployment set them and drop require_limits: false", gap)
	}
	switch {
	case s.mem.GoLimit > 0:
		log.Printf("memory: container limit %d MB; Go keeps its heap under %d MB", s.mem.Container>>20, s.mem.GoLimit>>20)
	case s.mem.FromEnv:
		log.Printf("memory: GOMEMLIMIT=%s (set by the environment)", os.Getenv("GOMEMLIMIT"))
	}
	if s.mem.Warning != "" {
		log.Printf("warning: %s", s.mem.Warning)
	}
	if n := weakKeys(cfg); n > 0 {
		log.Printf("warning: %d backend(s) use an api_key too short to tell apart from ordinary text (accepted by weak_key_ok): it isn't masked in answers, or ordinary words would be cut out of them. Give those servers a long random key (e.g. openssl rand -hex 24)", n)
	}
	if !cfg.strictState() && s.keys.Count() > 1 {
		log.Printf("note: strict_state is false, so a stored response or conversation the router doesn't know the owner of (made elsewhere, or forgotten past %d ids) is usable by any key. For keys that mustn't see each other's state remove it (on by default)", maxStateOwners)
	}
	if note := mediaURLNote(cfg); note != "" {
		log.Printf("note: %s", note)
	}
	if note := outputCeilingNote(cfg); note != "" {
		log.Printf("note: %s", note)
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		fatalf("%v", err)
	}
	// Connections are capped (idle keep-alives included): handlers outside
	// /v1 aren't counted by max_inflight, so without a cap clients that open
	// connections and stop reading could exhaust the process.
	ln = newLimitListener(ln, cfg.MaxConnections)
	serve := func() error { return srv.Serve(ln) }
	// What healthcheck probes: this address and scheme, as bound now. A
	// reload keeps them until restart while config.json may already name
	// others.
	applied := listening{Addr: healthAddr(ln.Addr().String()), Scheme: "http", Instance: s.instance}
	if cfg.TLSCert != "" {
		// Checked now, so a bad certificate fails at start with a clear error.
		pair, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
		if err != nil {
			fatalf("tls_cert/tls_key: %v", err)
		}
		// The pair just loaded is the one served, and the one healthcheck
		// pins: ServeTLS given the file names reads them again, so a
		// certificate rotated in between was served under the old pin,
		// and every healthcheck failed until restart
		// (principal audit, M12).
		serveCertificate(srv, pair)
		serve = func() error { return srv.ServeTLS(ln, "", "") }
		log.Printf("serving HTTPS with %s", cfg.TLSCert)
		applied.Scheme, applied.CertSHA256 = "https", certPin(pair.Certificate[0])
	}
	if err := writeListening(cfg.DataDir, applied); err != nil {
		log.Printf("warning: %v; healthcheck falls back to the address in the config file", err)
	}
	// And beside the config, with the data directory: where an edited
	// data_dir can't move it (healthcheck, llmodelrouter datadir).
	applied.DataDir = absDir(cfg.DataDir)
	if err := writeApplied(s.cfgPath, applied); err != nil {
		log.Printf("warning: %v; healthcheck and backups read data_dir's listening.json instead", err)
	}
	if err := serve(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fatalf("%v", err)
	}
	<-done
	cancelRequests()
	// Background work (checks, discovery, alerts) was canceled with ctx:
	// wait for it, so nothing logs or records after the stores close.
	if !s.bgWork.close(bgJoinTimeout) {
		log.Printf("shutdown: background work still running after %s; closing anyway", bgJoinTimeout)
	}
	// A hung disk must not keep the process from exiting: every write below
	// gets a bounded time, then shutdown goes on. The whole budget, worst
	// case: drain 60 s (drainTimeout), forced end 5 s, background join 5 s,
	// outages 5 s, ledger 10 s, the stores at once 10 s, process log 3 s:
	// 98 s, inside the 130 s stop grace of Compose and systemd.
	closeWithin("outage log", outageCloseTimeout, s.scraper.closeOutages)
	// Before the usage log: the ledger writes its last records through it.
	closeWithin("ledger", storeCloseTimeout, s.ledger.Close)
	var wg sync.WaitGroup
	for what, fn := range map[string]func(){"usage log": s.usage.Close, "request log": s.bodies.Close, "state owners": s.owners.Close} {
		wg.Add(1)
		go func() { defer wg.Done(); closeWithin(what, storeCloseTimeout, fn) }()
	}
	wg.Wait()
	if !procLog.flush(2 * time.Second) {
		writeWithin(os.Stderr, "shutdown: log lines still queued were not written\n", time.Second)
	}
	procLog.close(time.Second) // its worker stops (bounded: it may be stuck in a write)
}

// writeWithin writes msg to w unless that takes longer than d: when the
// process log is stuck (nobody reads the pipe), a last warning must not keep
// the process from exiting.
func writeWithin(w io.Writer, msg string, d time.Duration) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		io.WriteString(w, msg)
	}()
	select {
	case <-done:
	case <-time.After(d):
	}
}

// fatalf is log.Fatalf for after the log went asynchronous: queued lines
// (and this one) are written before the process exits.
func fatalf(format string, a ...any) {
	if procLog == nil {
		log.Fatalf(format, a...)
	}
	msg := time.Now().Format("2006/01/02 15:04:05 ") + fmt.Sprintf(format, a...) + "\n"
	if procLog.flush(2 * time.Second) {
		log.SetOutput(os.Stderr) // the log works: write the reason the usual way
		log.Fatalf(format, a...)
	}
	writeWithin(os.Stderr, msg, time.Second) // it's stuck: try once, briefly, then exit anyway
	os.Exit(1)
}

// bgJoinTimeout bounds waiting for background goroutines at shutdown.
const bgJoinTimeout = 5 * time.Second

// outageCloseTimeout bounds writing still-open outages at shutdown.
const outageCloseTimeout = 5 * time.Second

// storeCloseTimeout bounds how long shutdown waits for each log writer.
const storeCloseTimeout = 10 * time.Second

// closeWithin runs fn, giving up (with a log line) after d.
func closeWithin(what string, d time.Duration, fn func()) bool {
	done := make(chan struct{})
	go func() { fn(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(d):
		log.Printf("shutdown: %s did not finish writing within %s; exiting anyway", what, d)
		return false
	}
}

// forceTimeout is how long shutdown waits for handlers after cancelling them.
const forceTimeout = 5 * time.Second

// waitIdle waits until n drops to 0, giving up after d; it reports whether
// it did. (A counter rather than a WaitGroup: handlers may still be starting
// while shutdown waits, and WaitGroup.Add must not race with Wait.)
func waitIdle(n *atomic.Int64, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for n.Load() > 0 {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	return true
}

// drainTimeout bounds how long shutdown waits for open requests. Keep Docker's
// stop_grace_period above it, or Docker kills the process first. Long LLM
// answers can outlast it: `gw rebuild` waits for inflight 0 before restarting.
const drainTimeout = 60 * time.Second

// cmdHealthcheck asks the local router's /health, for Docker HEALTHCHECK (the
// scratch image has no curl).
// healthAddr is where the healthcheck finds a router listening on listen:
// the address it's bound to, or loopback when it listens on every interface
// (a router bound to one private address doesn't answer on 127.0.0.1).
func healthAddr(listen string) string {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return "127.0.0.1:4000"
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

// healthTarget is where the router configured at path listens, and its
// scheme. A config the router would refuse (a bad model, say) still names
// its address: a router running its last good config is up, and a broken
// edit mustn't make it look down. So only listen and tls_cert are read then.
// A file that can't be read or isn't JSON is an error: the address isn't
// guessed (another service could answer on it).
func healthTarget(path string) (addr, scheme string, err error) {
	var listen, cert string
	if cfg, lerr := loadConfig(path); lerr == nil {
		listen, cert = cfg.Listen, cfg.TLSCert
	} else {
		data, rerr := readConfigFile(path)
		if rerr != nil {
			return "", "", rerr
		}
		var c struct {
			Listen  string `json:"listen"`
			TLSCert string `json:"tls_cert"`
		}
		if jerr := json.Unmarshal(data, &c); jerr != nil {
			return "", "", fmt.Errorf("%s: %w", path, jerr)
		}
		listen, cert = cmp.Or(c.Listen, ":4000"), c.TLSCert // loadConfig's default listen
	}
	scheme = "http"
	if cert != "" {
		scheme = "https"
	}
	return healthAddr(listen), scheme, nil
}

// listening is what a running router has bound (data_dir/listening.json):
// where healthcheck asks, and the instance that must answer. The record
// beside the config (appliedFile) also names the data directory in use.
// CertSHA256: the served certificate, which healthcheck
// requires of an https answer.
type listening struct {
	Addr       string `json:"addr"`
	Scheme     string `json:"scheme"`
	Instance   string `json:"instance"`
	DataDir    string `json:"data_dir,omitempty"`
	CertSHA256 string `json:"cert_sha256,omitempty"`
}

// certPin is a certificate's pin: the SHA-256 of its DER, in hex.
func certPin(der []byte) string {
	h := sha256.Sum256(der)
	return hex.EncodeToString(h[:])
}

const listeningFile = "listening.json"

// appliedFile is where a router started with the config at path records what
// it applied (address, scheme, instance, data directory): beside the config,
// named after it, so an edit of data_dir that waits for a restart doesn't
// move the record (healthcheck and gw backup followed the
// edited data_dir to a directory the running router doesn't use).
func appliedFile(path string) string {
	return filepath.Join(filepath.Dir(path), "."+filepath.Base(path)+".applied")
}

// writeApplied records l, with the data directory, beside the config.
func writeApplied(path string, l listening) error {
	data, _ := json.Marshal(l)
	if err := atomicWrite(appliedFile(path), append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("recording the applied state beside the config: %w", err)
	}
	return nil
}

// readListening reads a record writeListening or writeApplied wrote; ok is
// false for a missing or unusable one.
func readListening(file string) (l listening, ok bool) {
	data, err := os.ReadFile(file)
	if err != nil || json.Unmarshal(data, &l) != nil || l.Addr == "" || (l.Scheme != "http" && l.Scheme != "https") || l.Instance == "" {
		return listening{}, false
	}
	return l, true
}

// writeListening records l in the data directory: the bound address
// (loopback for every interface, as healthAddr), its scheme, this process's
// instance and its certificate's pin.
func writeListening(dataDir string, l listening) error {
	data, _ := json.Marshal(l)
	if err := atomicWrite(filepath.Join(dataDir, listeningFile), append(data, '\n'), 0o644); err != nil {
		return fmt.Errorf("recording the listen address: %w", err)
	}
	return nil
}

// absDir is dir made absolute (as it is, if that fails).
func absDir(dir string) string {
	if a, err := filepath.Abs(dir); err == nil {
		return a
	}
	return dir
}

// appliedTarget is what healthcheck probes: the address, scheme and
// instance the router started with this config recorded (appliedFile), so a
// listen, TLS or data_dir edit that waits for a restart doesn't move the
// probe (data_dir). Without that record, the
// one in the data directory (listening.json); without either (no router
// started yet by this version) it is healthTarget's, from the config, and
// any instance answers.
func appliedTarget(path string) (listening, error) {
	addr, scheme, err := healthTarget(path)
	if err != nil {
		return listening{}, err
	}
	if l, ok := readListening(appliedFile(path)); ok {
		return l, nil
	}
	if l, ok := readListening(filepath.Join(configDataDir(path), listeningFile)); ok {
		return l, nil
	}
	return listening{Addr: addr, Scheme: scheme}, nil
}

// appliedDataDir is the data directory of the router running with the config
// at path, confirmed: its record names the directory, and the instance that
// wrote it answers /health. Read from the record beside the config, or else
// from listening.json in the configured directory (a router that couldn't
// write beside its config).
func appliedDataDir(path string) (string, error) {
	if l, ok := readListening(appliedFile(path)); ok && l.DataDir != "" {
		if err := probeHealth(l); err != nil {
			return "", err
		}
		return l.DataDir, nil
	}
	dir := configDataDir(path)
	l, ok := readListening(filepath.Join(dir, listeningFile))
	if !ok {
		return "", fmt.Errorf("no router has recorded its state for %s", path)
	}
	if err := probeHealth(l); err != nil {
		return "", err
	}
	return absDir(dir), nil
}

// cmdDatadir prints the data directory the running router uses, for
// backups (deploy/gw): exit 1 when that can't be confirmed (no router, or
// another one answers); with -pending, exit 3 when the config names another
// directory, which applies only at restart (not 2: an unknown command's, from
// a router older than this command).
func cmdDatadir(args []string) {
	fs := flag.NewFlagSet("datadir", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath(), "path to config.json")
	pending := fs.Bool("pending", false, "exit 3 when config.json's data_dir differs from the running router's")
	fs.Parse(args)
	dir, code, msg := datadirCheck(*cfgPath, *pending)
	if dir != "" {
		fmt.Println(dir)
	}
	if msg != "" {
		fmt.Fprintln(os.Stderr, msg)
	}
	os.Exit(code)
}

// cmdInspect prints inspectJSON.
func cmdInspect(args []string) {
	fs := flag.NewFlagSet("inspect", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath(), "path to config.json")
	days := fs.Int("days", 60, "days of usage to show (1-3660)")
	fs.Parse(args)
	out, err := inspectJSON(*cfgPath, *days)
	if out != nil {
		os.Stdout.Write(append(out, '\n'))
	}
	if errors.Is(err, errRecoveryIncomplete) {
		// Loaded, but not as a start that recovered: exit 3, apart from a
		// load failure's 1.
		fmt.Fprintln(os.Stderr, "inspect:", err)
		os.Exit(3)
	}
	if err != nil {
		log.Fatal(err)
	}
}

// errRecoveryIncomplete: inspectJSON loaded the data directory, but its
// ledger's recovery (what the last run left open) didn't complete, so the
// totals may lack charges a start would make (the engineering audit's DEPLOY-002: inspect and the drill passed then).
var errRecoveryIncomplete = errors.New("ledger recovery incomplete")

// inspectJSON loads the config and data directory at cfgPath as a start does
// (keys, usage replay, ledger recovery, accounting integrity) and returns what
// /admin/usage (by_day) and /admin/keys would answer, and /admin/status's
// accounting. Nothing listens and no background work starts (no checks,
// metrics, discovery or alerts), so a restored backup can be checked without
// reaching its backends or alert targets (the principal
// audit's DEPLOY-001: the restore drill ran a second full router). Also the ledger's health, and errRecoveryIncomplete with the answer
// when its recovery didn't complete.
func inspectJSON(cfgPath string, days int) ([]byte, error) {
	days = min(max(days, 1), 3660)
	s, err := newServer(cfgPath)
	if err != nil {
		return nil, err
	}
	defer closeStores(s)
	since := daysAgo(days - 1)
	// The ledger as /admin/status shows it: a recovery that failed (an
	// unreadable journal, a charge that couldn't be written) is pending, and
	// the answer is then an error too (errRecoveryIncomplete).
	lh := s.ledger.health()
	out, err := json.MarshalIndent(map[string]any{
		"version":    version,
		"data_dir":   s.cfg.Load().DataDir,
		"since":      since,
		"by_day":     s.usage.Totals(since, byDay),
		"keys":       s.keyViews(),
		"accounting": s.accountingView(),
		"ledger":     lh,
		// What this load's ledger recovery charged (open holds of the
		// last run, charged in full), per day: the restore drill allows a
		// backup taken mid-request that much more than the live router's
		// settled records.
		"recovered_by_day": s.ledger.recoveredByDay(),
	}, "", "  ")
	if err != nil {
		return nil, err
	}
	if lh.RecoveryPending || lh.Failing {
		return out, fmt.Errorf("%w: %s", errRecoveryIncomplete, lh.LastError)
	}
	return out, nil
}

// datadirCheck is cmdDatadir's answer: the confirmed directory, the exit
// code and what to say on stderr.
func datadirCheck(path string, pending bool) (dir string, code int, msg string) {
	dir, err := appliedDataDir(path)
	if err != nil {
		return "", 1, "the running router's data directory can't be confirmed: " + err.Error()
	}
	if want := absDir(configDataDir(path)); pending && want != dir {
		return dir, 3, fmt.Sprintf("data_dir in %s is %s, but the running router uses %s until it restarts", path, want, dir)
	}
	return dir, 0, ""
}

// configDataDir is the data directory the config at path names, read as
// loosely as healthTarget reads listen (a refused config still names it),
// resolved as loadConfig does.
func configDataDir(path string) string {
	if cfg, err := loadConfig(path); err == nil {
		return cfg.DataDir
	}
	var c struct {
		DataDir string `json:"data_dir"`
	}
	if data, err := readConfigFile(path); err == nil {
		json.Unmarshal(data, &c)
	}
	dir := cmp.Or(c.DataDir, "data")
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(filepath.Dir(path), dir)
	}
	return dir
}

// probeHealth asks l's /health; with an instance set, the answer must come
// from that process, not another that took the port.
func probeHealth(l listening) error {
	addr, scheme, instance := l.Addr, l.Scheme, l.Instance
	// The certificate names the public host, not the address asked here, so
	// its name can't be checked. The certificate must be the
	// one the router recorded serving (before, any was accepted); without a
	// record (no router started by this version) it is verified as usual.
	tc := &tls.Config{}
	if l.CertSHA256 != "" {
		tc.InsecureSkipVerify = true // replaced by the pin below
		tc.VerifyConnection = func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 || certPin(cs.PeerCertificates[0].Raw) != l.CertSHA256 {
				return errors.New("its certificate isn't the one the router recorded serving")
			}
			return nil
		}
	}
	c := &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{TLSClientConfig: tc}}
	resp, err := c.Get(scheme + "://" + addr + "/health")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	if instance != "" {
		var h struct {
			Instance string `json:"instance"`
		}
		if json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&h) != nil || h.Instance != instance {
			return fmt.Errorf("%s answers, but not as the router that recorded it (instance %q, want %q)", addr, h.Instance, instance)
		}
	}
	return nil
}

func cmdHealthcheck(args []string) {
	fs := flag.NewFlagSet("healthcheck", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath(), "path to config.json")
	fs.Parse(args)
	l, err := appliedTarget(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "unhealthy: config:", err)
		os.Exit(1)
	}
	if err := probeHealth(l); err != nil {
		fmt.Fprintln(os.Stderr, "unhealthy:", err)
		os.Exit(1)
	}
}

func cmdInit(args []string) {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath(), "path to write")
	var o initOptions
	fs.StringVar(&o.Profile, "profile", "lan", `"lan" (dashboard and API on your network) or "internet" (behind the TLS proxy, see docs/production.md)`)
	fs.StringVar(&o.Backend, "backend", "", "OpenAI base URL of a model server, e.g. http://gpu1:8000/v1 (adds a working model)")
	fs.StringVar(&o.Model, "model", "", "the name clients send as `model` (required with -backend)")
	fs.StringVar(&o.Upstream, "upstream", "", "the model name the server expects, when it differs from -model")
	fs.IntVar(&o.MaxConcurrent, "max-concurrent", 4, "requests the server really runs at once (vLLM --max-num-seqs, llama.cpp --parallel)")
	fs.IntVar(&o.MaxOutput, "max-output-tokens", 8192, "longest answer a request may ask for")
	keyName := fs.String("key", "", "also create a first API key with this name")
	fs.Parse(args)
	admin := "sk-admin-" + randHex(20)
	data, err := initConfigData(admin, o)
	if err != nil {
		log.Fatal(err)
	}
	// Created exclusively: a config that appears meanwhile (another init)
	// is never overwritten, nor its admin key lost.
	f, err := os.OpenFile(*cfgPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		log.Fatalf("%s already exists", *cfgPath)
	}
	if err != nil {
		log.Fatal(err)
	}
	_, err = f.Write(data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(*cfgPath) // ours, and incomplete
		log.Fatal(err)
	}
	fmt.Printf("wrote %s (profile %s)\nadmin key (dashboard password): %s\n", *cfgPath, o.Profile, admin)
	if *keyName != "" {
		cfg, err := loadConfig(*cfgPath)
		if err != nil {
			log.Fatal(err)
		}
		ks, err := openKeyStore(filepath.Join(cfg.DataDir, "keys.json"))
		if err != nil {
			log.Fatal(err)
		}
		token, k, err := ks.AddWith(Key{Name: *keyName})
		if errors.Is(err, errNotDurable) {
			fmt.Fprintln(os.Stderr, "warning: "+notDurableWarning)
		} else if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("API key %q: %s (save it now: it won't be shown again)\n", k.Name, token)
	}
	if o.Backend != "" {
		fmt.Printf("\nnext: `llmodelrouter serve`, then point any OpenAI client at http://localhost:4000/v1 with model %q.\n", o.Model)
		if *keyName == "" {
			fmt.Println("Create a key first: `llmodelrouter key add <name>`.")
		}
		return
	}
	fmt.Print("\nnext: `llmodelrouter serve`, open the web UI and add your models (each backend's max_concurrent is what its GPU really runs at once; set max_generation_seconds to your longest answer and max_request_seconds to the longest a client waits), then `llmodelrouter key add <name>`. Examples are in docs/configuration.md\n")
}

// initOptions are cmdInit's choices beyond the starter config.
type initOptions struct {
	Profile       string
	Backend       string
	Model         string
	Upstream      string
	MaxConcurrent int
	MaxOutput     int
}

// initConfigFile is the shape `init` writes, fields in the order a reader
// expects them. Its defaults come from exampleConfig.
type initConfigFile struct {
	Listen         string            `json:"listen"`
	DataDir        string            `json:"data_dir"`
	AdminKey       string            `json:"admin_key"`
	TrustedProxies []string          `json:"trusted_proxies,omitempty"`
	Cooldown       int               `json:"cooldown_seconds"`
	MaxGeneration  int               `json:"max_generation_seconds"`
	MaxRequest     int               `json:"max_request_seconds"`
	QueueSeconds   int               `json:"queue_seconds,omitempty"`
	MediaURLs      string            `json:"media_urls"`
	ErrorDetail    string            `json:"error_detail,omitempty"`
	Models         []initConfigModel `json:"models"`
}

type initConfigModel struct {
	Name            string              `json:"name"`
	MaxOutputTokens int                 `json:"max_output_tokens"`
	Backends        []initConfigBackend `json:"backends"`
}

type initConfigBackend struct {
	URL           string `json:"url"`
	Model         string `json:"model,omitempty"`
	MaxConcurrent int    `json:"max_concurrent"`
}

// initConfigData builds the config `init` writes and checks that it loads.
// With no options it is exampleConfig itself.
func initConfigData(admin string, o initOptions) ([]byte, error) {
	base := fmt.Sprintf(exampleConfig, admin)
	if o.Profile != "lan" && o.Profile != "internet" {
		return nil, fmt.Errorf("-profile must be \"lan\" or \"internet\", not %q", o.Profile)
	}
	if o.Backend == "" && (o.Model != "" || o.Upstream != "") {
		return nil, errors.New("-model and -upstream need -backend")
	}
	if o.Backend != "" && o.Model == "" {
		return nil, errors.New("-backend needs -model: the name clients will send")
	}
	if o.Profile == "lan" && o.Backend == "" {
		return []byte(base), nil
	}
	var c initConfigFile
	if err := json.Unmarshal([]byte(base), &c); err != nil {
		return nil, err
	}
	if o.Profile == "internet" {
		// Behind Caddy on the same host (deploy/proxy-setup.sh): read the
		// client's address from X-Forwarded-For, bound waiting, and don't
		// describe internals to callers.
		c.TrustedProxies = []string{"127.0.0.1", "::1"}
		c.QueueSeconds = 30
		c.ErrorDetail = "class"
	}
	if o.Backend != "" {
		c.Models = []initConfigModel{{
			Name:            o.Model,
			MaxOutputTokens: o.MaxOutput,
			Backends:        []initConfigBackend{{URL: o.Backend, Model: o.Upstream, MaxConcurrent: o.MaxConcurrent}},
		}}
	}
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return nil, err
	}
	data = append(data, '\n')
	if _, err := loadConfigData("", data); err != nil {
		return nil, err
	}
	return data, nil
}

func cmdKey(args []string) {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usageText)
		os.Exit(2)
	}
	sub, args := args[0], args[1:]
	var pos string
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		pos, args = args[0], args[1:]
	}
	fs := flag.NewFlagSet("key "+sub, flag.ExitOnError)
	cfgPath := fs.String("config", defaultConfigPath(), "path to config.json")
	models := fs.String("models", "", "comma-separated models this key may use (default: all; \"prefix*\" allowed)")
	maxc := fs.Int("max-concurrent", 0, "max simultaneous requests for this key (0 = unlimited)")
	daily := fs.Int64("daily-tokens", 0, "token quota per day (0 = unlimited)")
	monthly := fs.Int64("monthly-tokens", 0, "token quota per month (0 = unlimited)")
	rpm := fs.Int("rpm", 0, "requests per minute (0 = unlimited)")
	logBodies := fs.Bool("log-bodies", false, "keep request/response bodies for debugging (see request_log_days)")
	priority := fs.String("priority", "", `how requests wait for a busy server: "interactive" (default) or "batch"`)
	expires := fs.String("expires", "", `when the key stops working: "30d", "12h", a date ("2026-12-31", valid through that day) or "never"`)
	var allowIPs []string
	fs.Func("allow-ip", "an address or CIDR the key works from (repeat for more; default: any)", func(v string) error {
		allowIPs = append(allowIPs, strings.TrimSpace(v))
		return nil
	})
	batches := fs.Bool("batches", false, "let the key use the Batch API (/v1/files, /v1/batches)")
	grace := fs.String("grace", "24h", `key rotate: how long the old token keeps working ("0", "1h", "24h", "7d"; at most 7 days)`)
	fs.Parse(args)
	if pos == "" {
		pos = fs.Arg(0)
	}

	cfg, err := loadConfig(*cfgPath)
	if err != nil {
		log.Fatal(err)
	}
	ks, err := openKeyStore(filepath.Join(cfg.DataDir, "keys.json"))
	if err != nil {
		log.Fatal(err)
	}

	switch sub {
	case "add", "create":
		var list []string
		for _, m := range strings.Split(*models, ",") {
			if m = strings.TrimSpace(m); m != "" {
				list = append(list, m)
			}
		}
		exp, err := parseExpiry(*expires, time.Now())
		if err != nil {
			log.Fatal(err)
		}
		token, k, err := ks.AddWith(Key{Name: pos, Models: list, MaxConcurrent: *maxc, DailyTokens: *daily, MonthlyTokens: *monthly, RPM: *rpm, LogBodies: *logBodies, Priority: *priority, Expires: exp, AllowedIPs: allowIPs, Batches: *batches})
		if errors.Is(err, errNotDurable) {
			fmt.Fprintln(os.Stderr, "warning: "+notDurableWarning)
		} else if err != nil {
			log.Fatal(err)
		}
		cliAction(*cfgPath, actionEntry{Action: "key.create", Target: k.Name, Detail: keySummary(k), OK: true})
		fmt.Printf("created key %q (id %s)\n\n  %s\n\nSave it now — it won't be shown again. A running router picks it up within 2s.\n", k.Name, k.ID, token)
	case "list", "ls":
		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(tw, "ID\tNAME\tPREFIX\tMODELS\tMAX CONCURRENT\tCREATED\tEXPIRES")
		for _, k := range ks.List() {
			m := "all"
			if len(k.Models) > 0 {
				m = strings.Join(k.Models, ",")
			}
			mc := "-"
			if k.MaxConcurrent > 0 {
				mc = fmt.Sprint(k.MaxConcurrent)
			}
			exp := "never"
			if k.Expires != nil {
				exp = k.Expires.Local().Format("2006-01-02 15:04")
				if k.expired(time.Now()) {
					exp += " (expired)"
				}
			}
			fmt.Fprintf(tw, "%s\t%s\t%s…\t%s\t%s\t%s\t%s\n", k.ID, k.Name, k.Prefix, m, mc, k.Created.Local().Format("2006-01-02"), exp)
		}
		tw.Flush()
	case "revoke", "rm", "delete":
		k, err := ks.Revoke(pos)
		if errors.Is(err, errNotDurable) {
			fmt.Fprintln(os.Stderr, "warning: "+notDurableWarning)
		} else if err != nil {
			log.Fatal(err)
		}
		cliAction(*cfgPath, actionEntry{Action: "key.revoke", Target: k.Name, Detail: map[string]any{"id": k.ID}, OK: true})
		fmt.Printf("revoked key %q (id %s)\n", k.Name, k.ID)
	case "rotate":
		g, err := parseGrace(*grace)
		if err != nil {
			log.Fatal(err)
		}
		token, k, err := ks.Rotate(pos, g)
		if errors.Is(err, errNotDurable) {
			fmt.Fprintln(os.Stderr, "warning: "+notDurableWarning)
		} else if err != nil {
			log.Fatal(err)
		}
		d := map[string]any{"id": k.ID, "prefix": k.Prefix, "grace": graceText(g)}
		old := "The old token stopped working now."
		if k.PrevUntil != nil {
			d["previous_works_until"] = k.PrevUntil.Truncate(time.Second).Format(time.RFC3339)
			old = "The old token works until " + k.PrevUntil.Local().Format("2006-01-02 15:04 MST") + "."
		}
		cliAction(*cfgPath, actionEntry{Action: "key.rotate", Target: k.Name, Detail: d, OK: true})
		fmt.Printf("rotated key %q (id %s)\n\n  %s\n\nSave it now — it won't be shown again. %s A running router picks it up within 2s.\n", k.Name, k.ID, token, old)
	default:
		fmt.Fprintf(os.Stderr, "unknown key command %q\n\n%s", sub, usageText)
		os.Exit(2)
	}
}

func cmdMock(args []string) {
	fs := flag.NewFlagSet("mock", flag.ExitOnError)
	listen := fs.String("listen", ":9000", "address to listen on")
	models := fs.String("models", "mock", "comma-separated model names to list")
	delay := fs.Duration("delay", 20*time.Millisecond, "delay between streamed tokens")
	engine := fs.String("engine", "vllm", "engine metrics to imitate at /metrics: vllm, llamacpp, sglang or none")
	fs.Parse(args)
	if *engine != "vllm" && *engine != "llamacpp" && *engine != "sglang" && *engine != "none" {
		log.Fatalf("-engine must be vllm, llamacpp or none")
	}
	log.Printf("mock OpenAI backend on %s (base URL http://localhost%s/v1, %s metrics)", *listen, *listen, *engine)
	log.Fatal(http.ListenAndServe(*listen, newMockBackend(strings.Split(*models, ","), *delay, *engine).handler()))
}

// weakKeys counts enabled backends whose key isn't masked because it's weak
// (weakKey).
func weakKeys(c *Config) int {
	n := 0
	for _, m := range c.Models {
		for _, b := range m.Backends {
			if !b.Disabled && b.APIKey != "" && weakKey(b.APIKey) {
				n++
			}
		}
	}
	return n
}

// limitGap says which GPU limits a config with require_limits: false leaves
// out ("" when none): the development defaults, fine for one user, not for
// a shared GPU.
func limitGap(c *Config) string {
	if c.requireLimits() {
		return ""
	}
	open := 0
	for _, m := range c.Models {
		for _, b := range m.Backends {
			if b.MaxConcurrent <= 0 && !b.Disabled {
				open++
			}
		}
	}
	var gaps []string
	if open > 0 {
		gaps = append(gaps, fmt.Sprintf("%d backend(s) have no max_concurrent", open))
	}
	if c.MaxGenerationSecs == 0 {
		gaps = append(gaps, "max_generation_seconds is unset")
	}
	if c.MaxRequestSecs == 0 {
		gaps = append(gaps, "max_request_seconds is unset")
	}
	return strings.Join(gaps, ", ")
}
