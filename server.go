package main

import (
	"context"
	"crypto/sha256"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

//go:embed web
var webFiles embed.FS

type Server struct {
	rejects        rejectLog // rate of reject log lines (handleV1)
	cfgPath        string
	instance       string       // this process's id, in /health and listening.json (healthcheck)
	envBound       *envBindings // where each env: secret may be sent (envRefAllowed)
	tokenizeGates  sync.Map     // origin -> chan struct{}: tokenizer counts in flight (tokenizeGate)
	ready          readyCache   // /ready's last answer (readyAnswer)
	keysPolled     atomic.Int64 // when keys.json was last checked successfully (unix ns; watchKeys)
	unlockData     func()       // releases the data directory's lock (held for the process's life)
	cfg            atomic.Pointer[Config]
	router         atomic.Pointer[Router]
	keys           *KeyStore
	usage          *Usage
	client         *http.Client
	started        time.Time
	scraper        *Scraper
	fpKey          []byte // keys stored request fingerprints (reqDigest; data/fingerprint.key)
	disc           discovery
	alerts         alerter
	sessions       *sessionStore
	throttle       authThrottle
	bodies         *bodyLog
	insightStore   *insightStore
	insightCache   insightCache
	reports        *reportStore   // usage reports (report.go)
	historyErrs    atomic.Int64   // config-history versions that couldn't be listed or pruned
	actionErrs     atomic.Int64   // admin action log entries that couldn't be written (actions.go)
	actionWarn     atomic.Int64   // when the last such failure was logged (unix seconds)
	signinFails    signinFails    // failed dashboard sign-ins per address, between log entries
	shadowInflight atomic.Int64   // shadow requests running (variants.go)
	files          *fileStore     // the Files API's store (files.go)
	batches        *batchManager  // the Batch API (batches.go)
	reqIndex       *reqIndex      // recent requests, for feedback (feedback.go)
	feedback       *feedbackStore // ratings of answers (feedback.go)
	replays        *replayManager // replay jobs (replay.go)
	variants       variantCounts  // canary and shadow outcomes per model, for /metrics
	outages        *outageLog
	owners         *stateOwners // which key created each stored response/conversation
	ops            opsState
	promptCal      promptCalibration
	retries        retryBudget
	ledger         *ledger    // holds of priced work, synced before it is sent (ledger.go)
	integrity      *integrity // what starts found unreadable in the usage history (integrity.go)
	mem            memoryPlan // the memory setup at startup (memlimit.go)
	modelRetry     sync.Map   // model (route) name -> *retryBudget: each model's own share (see retryBudget)
	holds          quotaHolds // token quota reservations of requests in flight
	adm            admission
	obs            routerMetrics
	active         atomic.Int64 // client requests being proxied right now (shutdown waits for 0)
	streams        atomic.Int64 // of those, streams being relayed
	bgWork         bgTracker    // background goroutines, joined at shutdown
	draining       atomic.Bool

	// bg is the context of the router's own background work (health checks,
	// discovery, alerts); serve cancels it at shutdown.
	bg context.Context

	reloadMu sync.Mutex
	cfgMtime time.Time
	cfgSum   [32]byte // content hash of the config last loaded (see unchanged)
	// The config file last refused (its bytes as read, not the file now:
	// a valid replacement written meanwhile must still be seen as new).
	cfgRejMtime time.Time
	cfgRejSum   [32]byte
	cfgRejected atomic.Bool // the file on disk was refused; the previous config runs
	// cfgUnreadable: config.json can't be found or read; the
	// previous config runs, but a restart would fail. cfgWarned is when that
	// was last logged (once a minute while it lasts).
	cfgUnreadable atomic.Bool
	cfgWarned     atomic.Int64
}

// afterConfigRead runs between reading config.json and checking it (a test
// seam: a replacement can be written there).
var afterConfigRead func()

// beforeDrainRetire runs when a replaced snapshot's last request is done,
// before its metrics cleanup (a test seam: a reload can land there).
var beforeDrainRetire func()

func newServer(cfgPath string) (*Server, error) {
	// Read once: what is loaded is what is fingerprinted as applied (as
	// reloadLocked does). A file replaced while the stores open is then a
	// change the watcher picks up, not one marked as running already.
	st, statErr := os.Stat(cfgPath)
	data, err := readConfigFile(cfgPath)
	if err != nil {
		return nil, err
	}
	cfg, err := loadConfigData(cfgPath, data)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	// One router per data directory: a second one would overwrite the
	// first's stores with stale copies (and enforce the same limits again).
	unlock, err := tryLockFile(filepath.Join(cfg.DataDir, "router.lock"))
	if errors.Is(err, errLocked) {
		return nil, fmt.Errorf("data directory %s is in use by another llmodelrouter (one router per data directory)", cfg.DataDir)
	} else if err != nil {
		return nil, fmt.Errorf("locking data directory %s: %w", cfg.DataDir, err)
	}
	keys, err := openKeyStore(filepath.Join(cfg.DataDir, "keys.json"))
	if err != nil {
		unlock()
		return nil, err
	}
	usage, err := openUsage(filepath.Join(cfg.DataDir, "usage"))
	if err != nil {
		unlock()
		return nil, err
	}
	s := &Server{cfgPath: cfgPath, instance: randHex(8), keys: keys, usage: usage, client: newClient(), started: time.Now(), bg: context.Background(), unlockData: unlock}
	s.cfg.Store(cfg)
	s.files = newFileStore(cfg.DataDir)
	s.batches = newBatchManager(s, cfg.DataDir)
	s.reqIndex, s.feedback, s.replays = newReqIndex(), openFeedback(cfg.DataDir), newReplayManager(s, cfg.DataDir)
	keys.onExternal = func(added, removed, changed []string) {
		d := map[string]any{}
		for k, v := range map[string][]string{"added": added, "removed": removed, "changed": changed} {
			if len(v) > 0 {
				d[k] = v
			}
		}
		s.logAction(actionEntry{Actor: "keys.json edited on disk", Action: "keys.file_changed", Target: "keys.json", Detail: d, OK: true})
	}
	s.publish(buildRouter(cfg, nil))
	s.scraper = newScraper(s)
	s.sessions = openSessions(filepath.Join(cfg.DataDir, "sessions.json"))
	s.bodies = openBodyLog(filepath.Join(cfg.DataDir, "bodies"))
	s.insightStore = newInsightStore(cfg.DataDir)
	s.reports = newReportStore(cfg.DataDir)
	s.outages = openOutageLog(filepath.Join(cfg.DataDir, "outages.jsonl"))
	s.owners = openStateOwners(filepath.Join(cfg.DataDir, "state-owners.json"))
	s.envBound = openEnvBindings(cfg.DataDir)
	s.fpKey = loadFingerprintKey(cfg.DataDir)
	s.envBound.learn(rawConfig(data))
	// Integrity first: the ledger's recovery (now or retried) reports
	// unreadable journal lines to it before moving the journal aside.
	s.integrity = openIntegrity(filepath.Join(cfg.DataDir, "accounting.json"))
	s.ledger = openLedgerNoting(filepath.Join(cfg.DataDir, "ledger.jsonl"), usage, s.integrity.noteJournal)
	s.integrity.check(usage.replaySkippedCopy(), 0, time.Now())
	s.adoptStateDomains(s.router.Load())
	s.ops.startWall = s.started
	if err := s.bodies.prune(cfg.RequestLogDays); err != nil {
		log.Printf("request log retention: %v", err)
	}
	// Replay jobs and feedback hold prompts, answers and comments: past
	// their retention they're deleted now, and hourly (housekeep), not
	// only when someone opens them.
	s.replays.prune(time.Now(), s.replayKeep())
	s.feedback.prune(time.Now())
	if statErr == nil {
		s.cfgMtime = st.ModTime()
	}
	s.cfgSum = sha256.Sum256(data)
	return s, nil
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/", s.handleV1)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		status, code := "ok", http.StatusOK
		if s.draining.Load() {
			status, code = "draining", http.StatusServiceUnavailable
		}
		// Through a reverse proxy (the published /health of production.md):
		// only the status. The rest names the exact version, which the
		// changelog maps to fixed vulnerabilities, and the live load. A
		// proxy always says it forwarded (Caddy sets X-Forwarded-For, and a
		// client can't remove it); what asks the router directly (gw on the
		// host, llmodelrouter healthcheck, the LAN) gets the whole answer.
		if forwarded(r) {
			writeJSON(w, code, map[string]any{"status": status})
			return
		}
		// inflight lets deploy scripts wait for a quiet moment before restarting.
		cfg := s.cfg.Load()
		writeJSON(w, code, map[string]any{"status": status, "version": version, "instance": s.instance, "inflight": s.active.Load(), "max_inflight": cfg.MaxInflight,
			"buffered_mb": s.adm.buffered.Load() >> 20, "max_buffered_mb": cfg.MaxBufferedMB, "overload_rejections": s.adm.rejected.Load()})
	})

	// /ready is for load balancers and monitors: 200 only when some model has
	// a backend that is enabled, has passed a health check (not merely "not
	// failed one yet", as at startup), isn't cooling down after failures and,
	// for a pinned model with check_model, has been seen there (listed, or a
	// request to it succeeded); with ready_routes, only when each of those
	// models has one, directly or through a fallback model that does.
	// /health stays a liveness check (the process answers).
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		code, out := s.readyAnswer(s.router.Load(), time.Now())
		if s.draining.Load() {
			// Live, not cached: a drain is not ready at once.
			code, out = http.StatusServiceUnavailable, maps.Clone(out)
			out["status"] = "not_ready"
		}
		writeJSON(w, code, out)
	})

	ui, _ := fs.Sub(webFiles, "web")
	static := http.StripPrefix("/ui/", http.FileServerFS(ui))
	mux.HandleFunc("GET /ui/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; connect-src 'self'; frame-ancestors 'none'")
		static.ServeHTTP(w, r)
	})
	toUI := func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/ui/", http.StatusFound) }
	mux.HandleFunc("GET /{$}", toUI)
	mux.HandleFunc("GET /ui", toUI)
	mux.HandleFunc("GET /dashboard", toUI)

	mux.HandleFunc("POST /admin/session", s.handleSessionCreate)
	mux.HandleFunc("DELETE /admin/session", s.handleSessionDelete)
	mux.HandleFunc("DELETE /admin/sessions", s.admin(s.handleSessionsDeleteAll))
	mux.HandleFunc("GET /metrics", s.metricsAuth(adminLimit(promGate, s.handlePromMetrics)))
	mux.HandleFunc("GET /admin/status", s.admin(s.handleStatus))
	mux.HandleFunc("POST /admin/accounting/ack", s.admin(s.handleAccountingAck))
	mux.HandleFunc("GET /admin/usage", s.admin(adminLimit(usageGate, s.handleUsage)))
	mux.HandleFunc("GET /admin/costs", s.admin(adminLimit(usageGate, s.handleCosts)))
	mux.HandleFunc("GET /admin/requests", s.admin(adminLimit(searchGate, s.handleSearch)))
	mux.HandleFunc("GET /admin/bodies", s.admin(adminLimit(bodiesGate, s.handleBodyList)))
	mux.HandleFunc("GET /admin/bodies/{id}", s.admin(adminLimit(bodiesGate, s.handleBodyGet)))
	mux.HandleFunc("GET /admin/keys", s.admin(s.handleKeyList))
	mux.HandleFunc("POST /admin/keys", s.admin(s.handleKeyCreate))
	mux.HandleFunc("PATCH /admin/keys/{ref}", s.admin(s.handleKeyUpdate))
	mux.HandleFunc("DELETE /admin/keys/{ref}", s.admin(s.handleKeyRevoke))
	mux.HandleFunc("POST /admin/keys/{ref}/rotate", s.admin(s.handleKeyRotate))
	mux.HandleFunc("GET /admin/actions", s.admin(s.handleActions))
	mux.HandleFunc("GET /admin/experiments", s.admin(s.handleExperiments))
	mux.HandleFunc("GET /admin/batches", s.admin(s.handleAdminBatches))
	mux.HandleFunc("GET /admin/feedback", s.admin(s.handleAdminFeedback))
	mux.HandleFunc("POST /admin/replay", s.admin(s.handleReplayOne))
	mux.HandleFunc("POST /admin/replays", s.admin(s.handleReplayCreate))
	mux.HandleFunc("GET /admin/replays", s.admin(s.handleReplayList))
	mux.HandleFunc("GET /admin/replays/{id}", s.admin(s.handleReplayGet))
	mux.HandleFunc("POST /admin/replays/{id}/cancel", s.admin(s.handleReplayCancel))
	mux.HandleFunc("DELETE /admin/replays/{id}", s.admin(s.handleReplayDelete))
	mux.HandleFunc("POST /admin/batches/{id}/cancel", s.admin(s.handleAdminBatchCancel))
	mux.HandleFunc("DELETE /admin/files/{id}", s.admin(s.handleAdminFileDelete))
	mux.HandleFunc("GET /admin/config", s.admin(s.handleConfigGet))
	mux.HandleFunc("PUT /admin/config", s.admin(s.handleConfigPut))
	mux.HandleFunc("POST /admin/backends/probe", s.admin(adminLimit(probeGate, s.handleProbe)))
	mux.HandleFunc("POST /admin/reload", s.admin(s.handleReload))
	mux.HandleFunc("GET /admin/metrics", s.admin(s.handleMetrics))
	mux.HandleFunc("GET /admin/insights", s.admin(adminLimit(insightsGate, s.handleInsights)))
	mux.HandleFunc("POST /admin/insights/{id}/dismiss", s.admin(s.handleInsightDismiss))
	mux.HandleFunc("GET /admin/reports/usage", s.admin(s.handleReportGet))
	mux.HandleFunc("POST /admin/reports/usage", s.admin(s.handleReportRun))
	mux.HandleFunc("GET /admin/config/history", s.admin(s.handleHistoryList))
	mux.HandleFunc("GET /admin/config/history/{id}", s.admin(s.handleHistoryGet))
	mux.HandleFunc("POST /admin/config/restore", s.admin(s.handleHistoryRestore))
	mux.HandleFunc("GET /admin/v1/models", s.admin(s.handlePlaygroundModels))
	mux.HandleFunc("POST /admin/alerts/test", s.admin(adminLimit(alertGate, s.handleAlertTest)))
	mux.HandleFunc("POST /admin/v1/{path...}", s.admin(s.handlePlayground))
	return writeDeadlines(guardBodies(mux))
}

// guardBodies puts every request body under the rolling bodyIdle read
// deadline from the start. net/http has no deadline on a body otherwise, and
// when a handler answers without reading the body (a rejected key, an
// overloaded router), the server drains it before replying: a client that
// declares a body and stops sending would hold the connection and its
// goroutine forever. Handlers that read the body clear the deadline after it.
// writeDeadlines bounds every response's writes by writeIdle, for every
// route, by arming the deadline around each write and flush (deadlineWriter),
// never while the handler waits: under HTTP/2 an armed stream deadline resets
// the stream when it passes, even with nothing being written, so one set
// before a long prefill or between slow stream events would kill a healthy
// request. It is set again after the handler, because net/http writes what is
// still buffered only once the handler has returned, and never cleared then:
// the next request on the connection sets its own.
func writeDeadlines(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dw := &deadlineWriter{ResponseWriter: w, rc: http.NewResponseController(w), clear: r.ProtoMajor >= 2}
		defer func() {
			dw.mu.Lock()
			dw.done = true // no cut from a timer once the handler has returned
			dw.mu.Unlock()
			dw.rc.SetWriteDeadline(dw.deadline())
		}()
		h.ServeHTTP(dw, r.WithContext(context.WithValue(r.Context(), writerKey{}, dw)))
	})
}

// writerKey is the request-context key of the request's deadlineWriter.
type writerKey struct{}

// writerOf is the deadlineWriter serving a request (nil outside
// writeDeadlines: tests calling a handler directly).
func writerOf(ctx context.Context) *deadlineWriter {
	dw, _ := ctx.Value(writerKey{}).(*deadlineWriter)
	return dw
}

// writeGrace is how long a client still has to take what the router writes
// once a request's time is up (its timeout error): a client that has
// stopped reading holds the handler, and the backend's slot, no longer.
const writeGrace = 2 * time.Second

// deadlineWriter arms writeIdle before every Write and Flush, so a client
// that stops reading can't hold the handler for longer. Under HTTP/1 the
// connection's deadline only matters while writing, so it is left armed (the
// next write re-arms it first); under HTTP/2 it is cleared again once the
// call returns (see writeDeadlines). Only one goroutine writes a response.
//
// until caps every deadline it sets: the request's own time limits
// (max_request_seconds, and max_generation_seconds once it runs out: cut),
// so a client that stops reading can't keep a request past them either.
type deadlineWriter struct {
	http.ResponseWriter
	rc    *http.ResponseController
	clear bool
	until atomic.Int64 // unix nanoseconds; 0: no cap
	mu    sync.Mutex   // cut against the handler returning
	done  bool
}

// deadline is the next write's: writeIdle from now, or until if sooner.
func (d *deadlineWriter) deadline() time.Time {
	t := time.Now().Add(writeIdle)
	if u := d.until.Load(); u != 0 && u < t.UnixNano() {
		return time.Unix(0, u)
	}
	return t
}

// limit caps the deadline of every write from now on at t.
func (d *deadlineWriter) limit(t time.Time) {
	for {
		u := d.until.Load()
		if u != 0 && u <= t.UnixNano() {
			return
		}
		if d.until.CompareAndSwap(u, t.UnixNano()) {
			return
		}
	}
}

// cut caps the deadline at t and applies it at once, ending a write already
// blocked on a client that stopped reading. Called from a request's timers.
func (d *deadlineWriter) cut(t time.Time) {
	d.limit(t)
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.done {
		setWriteDeadline(d.rc, d.deadline())
	}
}

// arm sets the next write's deadline. Computed and set under mu, as cut
// does: a deadline computed before a cut can't be set after it, undoing it.
// Not held across the write itself, which cut must still be able to end.
func (d *deadlineWriter) arm() {
	d.mu.Lock()
	setWriteDeadline(d.rc, d.deadline())
	d.mu.Unlock()
}

// disarm clears the deadline after a write (HTTP/2, see writeDeadlines):
// the next write arms it again, capped by any cut since.
func (d *deadlineWriter) disarm() {
	if !d.clear {
		return
	}
	d.mu.Lock()
	setWriteDeadline(d.rc, time.Time{})
	d.mu.Unlock()
}

// setWriteDeadline is rc.SetWriteDeadline (a variable for tests).
var setWriteDeadline = func(rc *http.ResponseController, t time.Time) { rc.SetWriteDeadline(t) }

func (d *deadlineWriter) Write(p []byte) (int, error) {
	d.arm()
	n, err := d.ResponseWriter.Write(p)
	d.disarm()
	return n, err
}

func (d *deadlineWriter) FlushError() error {
	d.arm()
	err := d.rc.Flush()
	d.disarm()
	return err
}

func (d *deadlineWriter) Flush() { d.FlushError() }

// Unwrap keeps http.ResponseController (read deadlines, hijack) working.
func (d *deadlineWriter) Unwrap() http.ResponseWriter { return d.ResponseWriter }

func guardBodies(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength != 0 && r.Body != nil && r.Body != http.NoBody {
			rc := http.NewResponseController(w)
			rc.SetReadDeadline(time.Now().Add(bodyIdle))
			r.Body = guardedBody{&deadlineReader{r: r.Body, rc: rc, d: bodyIdle}, r.Body}
		}
		h.ServeHTTP(w, r)
	})
}

// rejectEarly is called before answering a request whose body won't be read:
// the connection is closed after the reply instead of draining the body, so
// the answer goes out at once even if the client stalls mid-body.
func rejectEarly(w http.ResponseWriter, r *http.Request) {
	if r.ContentLength == 0 {
		return
	}
	w.Header().Set("Connection", "close")
	http.NewResponseController(w).SetReadDeadline(time.Now())
}

// reload re-reads config.json. Listen address and data_dir changes need a restart.
func (s *Server) reload() error {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	if s.draining.Load() {
		// Shutting down: nothing is published while the stores close; the file is read again at the next start.
		return nil
	}
	return s.reloadLocked()
}

// commitConfig saves a config from the admin API and applies it, or does
// neither: when it can't be applied (a busy resource_group change), the file
// goes back to what it was, so a refused change doesn't wait on disk to take
// effect at the next reload or restart. With an error, saved reports whether
// it got past the save (the change was refused, not malformed). A save whose
// directory sync is still owed is applied, and errNotDurable returned
// with saved true: the change is in effect, not yet power-loss safe.
//
// base is the version of config.json (configTag) the change was built from:
// when the file is another by now (edited outside the API since it was
// read), nothing is saved and errConfigChanged is returned, rather than the
// edit being overwritten by a copy from before it. ("" skips the check.)
// What's left is the instant between this check and the rename: an editor
// that saves in it is overwritten (docs/configuration.md).
func (s *Server) commitConfig(c *Config, base string) (saved bool, err error) {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	prev, prevErr := os.ReadFile(s.cfgPath)
	if base != "" && (prevErr != nil || configTag(prev) != base) {
		return false, errConfigChanged
	}
	durable := saveConfig(s.cfgPath, c)
	if durable != nil && !errors.Is(durable, errNotDurable) {
		return false, durable
	}
	if err := s.reloadLocked(); err != nil {
		if prevErr == nil {
			if werr := atomicWrite(s.cfgPath, prev, 0o600); werr != nil {
				return true, fmt.Errorf("%w (and putting the previous config.json back failed: %v)", err, werr)
			}
		}
		return true, err
	}
	return true, durable // nil, or errNotDurable: applied either way
}

// errConfigChanged: config.json is no longer the version a change was built
// from.
var errConfigChanged = errors.New("config.json changed since the change was built from it")

func (s *Server) reloadLocked() error {
	// The file is read once: what's parsed is what's fingerprinted, so an
	// edit landing during the reload is still seen as a change next tick.
	// (Stat first: a replacement between stat and read only costs one more
	// reload.)
	st, statErr := os.Stat(s.cfgPath)
	data, err := readConfigFile(s.cfgPath)
	if err != nil {
		s.configSourceFailed(err)
		return err
	}
	if afterConfigRead != nil {
		afterConfigRead()
	}
	// A refused file is remembered by what was read, so the watcher retries
	// only when the file changes from it (and from the config running).
	refuse := func(err error) error {
		if statErr == nil {
			s.cfgRejMtime = st.ModTime()
		}
		s.cfgRejSum = sha256.Sum256(data)
		s.cfgRejected.Store(true)
		return err
	}
	cfg, err := loadConfigData(s.cfgPath, data)
	if err != nil {
		return refuse(err)
	}
	old := s.cfg.Load()
	if cfg.Listen != old.Listen || cfg.DataDir != old.DataDir || cfg.TLSCert != old.TLSCert || cfg.TLSKey != old.TLSKey || cfg.MaxConnections != old.MaxConnections {
		log.Printf("config: listen/data_dir/tls/max_connections changes take effect after restart")
		cfg.Listen, cfg.DataDir, cfg.TLSCert, cfg.TLSKey, cfg.MaxConnections = old.Listen, old.DataDir, old.TLSCert, old.TLSKey, old.MaxConnections
	}
	if err := regroupBusy(s.router.Load(), cfg); err != nil {
		return err
	}
	// Publish the routing snapshot (which carries its config) first, so a
	// request never pairs the new config with the old routes.
	s.publish(buildRouter(cfg, s.router.Load()))
	s.cfg.Store(cfg)
	if procSafe != nil {
		procSafe.learn(cfg) // masked in log lines from now on (the old ones stay)
	}
	// Where its env: secrets go: the admin API may reuse them only there.
	s.envBound.learn(rawConfig(data))
	s.insightCache.invalidate() // advice depends on the config (a fix applied in the UI)
	if statErr == nil {
		s.cfgMtime = st.ModTime()
	}
	s.cfgSum = sha256.Sum256(data)
	s.cfgRejected.Store(false)
	log.Printf("config reloaded: %d models", len(cfg.Models))
	if s.scraper != nil {
		s.disc.dirty.Store(true)
		s.bgWork.goBG(func() { s.scraper.tick(false) }) // check new backends right away
	}
	return nil
}

// publish makes rt the routing snapshot for new requests, then retires
// runtime state no snapshot in use needs any more.
func (s *Server) publish(rt *Router) {
	for o, p := range rt.pools {
		p.limit.Store(rt.hard[o] + 1) // binds older snapshots too, from now on
	}
	// Ownership moves to a newly named state domain before the config that
	// names it takes requests (the old name stays an alias for requests
	// still on the previous one).
	s.adoptStateDomains(rt)
	s.router.Store(rt)
	rt.reg.retire(rt)
	s.obs.retire(rt)
	// Learned prompt ratios of deployments that are gone (a request still on
	// an older snapshot may add one back; the next publish drops it again).
	live := map[string]bool{}
	for _, r := range rt.exact {
		for _, b := range r.Backends {
			up := b.Model
			if up == "" {
				up = r.Name // what planAttempts sends: the model asked for
			}
			live[calKey(attempt{route: r, backend: b, upstream: up})] = true
		}
	}
	for _, r := range rt.wild {
		for _, b := range r.Backends {
			live[r.Name+"\x00"+b.calScope()+"\x00"] = true
		}
	}
	s.promptCal.prune(live)
	// Retry budgets of models that are gone.
	names := map[string]bool{}
	for name := range rt.exact {
		names[name] = true
	}
	for _, r := range rt.wild {
		names[r.Name] = true
	}
	s.modelRetry.Range(func(k, _ any) bool {
		if !names[k.(string)] {
			s.modelRetry.Delete(k)
		}
		return true
	})
	s.retireTokenizeGates(rt)
}

// retireDrained drops the runtime state (backends, pools, the snapshot
// itself and its credentials) that only a now-drained snapshot held, rather
// than keeping it until the next publish. Under reloadMu, like publish: a
// snapshot being built isn't published yet, and retiring then would take
// its pools away. When a reload holds the lock, its publish retires instead.
func (s *Server) retireDrained() {
	if !s.reloadMu.TryLock() {
		return
	}
	defer s.reloadMu.Unlock()
	cur := s.router.Load()
	cur.reg.retire(cur)
}

// useRouter pins the current routing snapshot for one request: its runtime
// state (pools, backend counters) isn't retired while the request runs, even
// before it has taken a slot. done unpins it.
func (s *Server) useRouter() (rt *Router, done func()) {
	for {
		rt = s.router.Load()
		rt.users.Add(1)
		if s.router.Load() == rt {
			return rt, func() {
				// The last request on a replaced snapshot has recorded its
				// metrics by now, which may have put back series the
				// publish retired: retire them again. Cheap, and only when
				// an old snapshot drains.
				if rt.users.Add(-1) == 0 {
					if s.router.Load() != rt {
						if beforeDrainRetire != nil {
							beforeDrainRetire()
						}
						s.obs.retireCurrent(s.router.Load)
						s.retireDrained()
					}
				}
			}
		}
		rt.users.Add(-1) // a reload published a newer one meanwhile: pin that
	}
}

// storeConfig publishes a parsed config and its routing snapshot (tests use
// it to change settings without a file).
func (s *Server) storeConfig(cfg *Config) {
	s.reloadMu.Lock() // like a reload (see retireDrained)
	defer s.reloadMu.Unlock()
	s.publish(buildRouter(cfg, s.router.Load()))
	s.cfg.Store(cfg)
}

// watchKeys picks up edits to keys.json (another process's revocation, the
// CLI) without a restart. It has its own loop: a config reload that is slow
// or stuck (a hung mount, a busy resource_group change) mustn't keep a
// revoked key working.
func (s *Server) watchKeys(ctx context.Context) {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	s.keysPolled.Store(time.Now().UnixNano())
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if changed, err := s.keys.reloadIfChanged(); err != nil {
			log.Printf("keys reload failed (keeping previous keys): %v", err)
		} else {
			s.keysPolled.Store(time.Now().UnixNano())
			if changed {
				log.Printf("keys reloaded: %d keys", s.keys.Count())
			}
		}
	}
}

// watchConfig picks up edits to config.json without a restart.
func (s *Server) watchConfig(ctx context.Context) {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	lastBusy := "" // the reload last postponed by a busy resource_group change
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s.watchConfigOnce(&lastBusy)
	}
}

// watchConfigOnce reloads config.json if it changed: if it is neither the
// config running nor the file last refused (so a broken file isn't retried
// every tick, and a valid one written right after it still is).
func (s *Server) watchConfigOnce(lastBusy *string) {
	st, err := os.Stat(s.cfgPath)
	if err == nil {
		// Its contents, not only its metadata: a file whose permissions
		// changed still stats (before, that showed as
		// readable). It's small, and unchanged reads it each tick anyway.
		_, err = readConfigFile(s.cfgPath)
	}
	if err != nil {
		s.configSourceFailed(err)
		return
	}
	if s.cfgUnreadable.Swap(false) {
		s.cfgWarned.Store(0)
		log.Printf("config: %s can be read again", s.cfgPath)
	}
	s.reloadMu.Lock()
	changed := !unchanged(s.cfgPath, st.ModTime(), s.cfgMtime, s.cfgSum) &&
		!(s.cfgRejected.Load() && unchanged(s.cfgPath, st.ModTime(), s.cfgRejMtime, s.cfgRejSum))
	s.reloadMu.Unlock()
	if !changed {
		return
	}
	if err := s.reload(); errors.Is(err, errRegroupBusy) {
		// Applies once that server is idle: try again next tick,
		// saying so once.
		if msg := err.Error(); msg != *lastBusy {
			log.Printf("config reload waiting: %v", err)
			*lastBusy = msg
		}
	} else if err != nil {
		log.Printf("config reload failed (keeping previous config): %v", err)
	} else {
		*lastBusy = ""
	}
}

// configSourceFailed records config.json gone or unreadable (deleted, a
// volume unmounted, its permissions changed): the running config stays, as
// with a refused one, but it's loud (log once a minute, /admin/status,
// metric, Advisor), since a restart would fail. Previously, nothing said
// so. Cleared by the watcher once the file is read again.
func (s *Server) configSourceFailed(err error) {
	s.cfgUnreadable.Store(true)
	if now := time.Now().UnixNano(); now-s.cfgWarned.Load() >= int64(time.Minute) {
		s.cfgWarned.Store(now)
		log.Printf("config: %s can't be read (%v); the running config stays until it's back, but a restart would fail", s.cfgPath, err)
	}
}

// pruneEvery is how often logged request bodies past their retention are deleted.
const pruneEvery = time.Hour

// housekeep runs the slower periodic jobs (disk sampling, advice alerts,
// body-log retention) on their own schedule, so they never delay watch.
func (s *Server) housekeep(ctx context.Context) {
	t := time.NewTicker(30 * time.Second)
	defer t.Stop()
	lastAdvice, lastPrune := time.Now(), time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		now := time.Now()
		retryOwedDirSyncs() // replacements whose directory sync failed: until it works
		s.ops.sample(s.cfg.Load().DataDir, now)
		if now.Sub(lastAdvice) >= adviceAlertInterval {
			lastAdvice = now
			if a := s.cfg.Load().Alerts; a != nil && slicesContains(a.Events, "advice") {
				s.adviceAlerts()
			}
		}
		if now.Sub(lastPrune) >= pruneEvery {
			lastPrune = now
			s.usage.pruneBefore(dayOf(addMonths(now, -usageMemoryMonths)))
			s.alerts.prune(now)
			s.keys.pruneRuntime(now)
			var keepFrom time.Time // the oldest open hold's month stays (recovery reads it)
			if s.ledger != nil {
				if t := s.ledger.oldestOpen.Load(); t > 0 {
					keepFrom = time.Unix(0, t)
				}
			}
			if n, err := s.usage.pruneFiles(s.cfg.Load().UsageRetentionMonths, now, keepFrom); err != nil {
				log.Printf("usage retention: %v", err)
			} else if n > 0 {
				log.Printf("usage retention: deleted %d monthly usage file(s) older than %d months", n, s.cfg.Load().UsageRetentionMonths)
			}
			if err := s.bodies.prune(s.cfg.Load().RequestLogDays); err != nil {
				log.Printf("request log retention: %v", err)
			}
			s.replays.prune(now, s.replayKeep())
			s.feedback.prune(now)
		}
	}
}

// modelRetries is a model's own retry budget (see retryBudget). One per
// route name: configured models only, so the map stays as small as the
// config.
func (s *Server) modelRetries(route string) *retryBudget {
	if v, ok := s.modelRetry.Load(route); ok {
		return v.(*retryBudget)
	}
	v, _ := s.modelRetry.LoadOrStore(route, newModelRetries())
	return v.(*retryBudget)
}

// readyCache keeps /ready's last answer for a second: its
// work grows with the routing table, and nothing admits it, so a monitor or
// scanner calling it often doesn't make the router scan that table each time.
type readyCache struct {
	mu   sync.Mutex
	at   time.Time
	rt   *Router
	code int
	out  map[string]any
	n    atomic.Int64 // answers computed (tests)
}

// readyFor is how long a /ready answer is kept (a variable for tests).
var readyFor = time.Second

// readyAnswer is /ready's answer for rt at now: the cached one when it was
// computed for rt less than a second before, else a new one. Draining is
// the caller's (live, not cached). The map returned is shared: not changed.
func (s *Server) readyAnswer(rt *Router, at time.Time) (int, map[string]any) {
	c := &s.ready
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rt == rt && c.out != nil && at.Sub(c.at) >= 0 && at.Sub(c.at) < readyFor {
		return c.code, c.out
	}
	c.n.Add(1)
	ready, busy := 0, 0
	now := at.UnixNano()
	// A backend that answered 429 with a Retry-After past what a
	// request may queue (queue_seconds) takes nothing a client can wait
	// for: not ready. A shorter one is ordinary saturation, and doesn't
	// make readiness flap.
	wait := now + int64(time.Duration(rt.cfg.QueueSecs)*time.Second)
	up := map[string]bool{}
	storageDown, _ := s.recordingRefused(rt.cfg)
	for _, route := range rt.routes {
		if storageDown && route.Pricing.paid() {
			continue // refused while usage can't be recorded (usage_storage_failing)
		}
		healthy := false
		for _, b := range route.Backends {
			if !b.readyAt(now) {
				continue
			}
			healthy = true
			if !b.busyAt(wait) {
				ready++
				up[route.Name] = true
				break
			}
		}
		if healthy && !up[route.Name] {
			busy++
		}
	}
	// A required model whose own backends can't serve is still up when
	// one of its fallbacks can (one level, as requests are planned:
	// planAttempts): its requests are served there. Whether a given
	// key may use that fallback is the key's; readiness isn't per key.
	// Each route is judged by its own price, as planning does (durable):
	// a priced model's free fallback serves while usage storage fails
	// (before, the primary's price ruled its fallbacks out
	// too), and a priced fallback is already left out of up.
	notReady, viaFallback := []string{}, []string{}
	for _, name := range rt.cfg.ReadyRoutes {
		if up[name] {
			continue
		}
		route, fellBack := rt.exact[name], false
		if route != nil {
			for _, fb := range route.Fallbacks {
				if fr := rt.exact[fb]; fr != nil && fr != route && up[fb] {
					fellBack = true
					break
				}
			}
		}
		if fellBack {
			viaFallback = append(viaFallback, name)
		} else {
			notReady = append(notReady, name)
		}
	}
	code, status := http.StatusOK, "ready"
	if ready == 0 || len(notReady) > 0 {
		code, status = http.StatusServiceUnavailable, "not_ready"
	}
	out := map[string]any{"status": status, "models": len(rt.routes), "models_ready": ready}
	if busy > 0 {
		out["models_busy"] = busy // healthy, but busy (429) for longer than a request may queue
	}
	if len(rt.cfg.ReadyRoutes) > 0 {
		out["not_ready"] = notReady
		if len(viaFallback) > 0 {
			out["via_fallback"] = viaFallback // served only by a fallback model
		}
	}
	if storageDown {
		out["storage"] = "failing: models with a price aren't served"
	}
	c.at, c.rt, c.code, c.out = at, rt, code, out
	return code, out
}

// closeStores stops every store and writer newServer started (idempotent),
// for a server that never served: test fixtures and inspect (cmdServe closes
// its own, each within a bounded time).
func closeStores(s *Server) {
	s.ledger.Close() // first: it writes through the usage store
	s.usage.Close()
	s.bodies.Close()
	s.outages.close()
	s.owners.Close()
	if s.unlockData != nil {
		s.unlockData()
		s.unlockData = nil
	}
}
