package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"
)

// H7: a month back from a day the earlier month doesn't have is that
// month's last day, not the next month's first.
func TestAddMonthsClamped(t *testing.T) {
	d := func(s string) time.Time { v, _ := time.Parse("2006-01-02", s); return v }
	for _, c := range []struct {
		from string
		n    int
		want string
	}{
		{"2026-03-29", -1, "2026-02-28"}, {"2026-03-31", -1, "2026-02-28"}, {"2028-03-30", -1, "2028-02-29"},
		{"2026-01-31", -1, "2025-12-31"}, {"2026-03-31", 1, "2026-04-30"}, {"2028-02-29", -12, "2027-02-28"},
		{"2026-05-15", -13, "2025-04-15"},
	} {
		if got := addMonths(d(c.from), c.n).Format("2006-01-02"); got != c.want {
			t.Errorf("%s %+d: %s, want %s", c.from, c.n, got, c.want)
		}
	}
}

// H7: with one month kept, February's file stays through March 31 and goes
// on April 1 (an earlier build deleted it on March 29).
func TestRetentionKeepsMonthToItsEnd(t *testing.T) {
	dir := t.TempDir()
	write := func(names ...string) {
		for _, n := range names {
			os.WriteFile(filepath.Join(dir, n), []byte("{}\n"), 0o600)
		}
	}
	write("usage-2026-01.jsonl", "usage-2026-02.jsonl", "usage-2026-03.jsonl")
	u := &Usage{dir: dir}
	at := func(s string) time.Time { v, _ := time.Parse("2006-01-02 15:04", s); return v }
	for _, day := range []string{"2026-03-01", "2026-03-29", "2026-03-31"} {
		u.pruneFiles(1, at(day+" 12:00"), time.Time{})
		if _, err := os.Stat(filepath.Join(dir, "usage-2026-02.jsonl")); err != nil {
			t.Fatalf("February deleted on %s", day)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "usage-2026-01.jsonl")); err == nil {
		t.Fatal("January kept in March with one month of retention")
	}
	u.pruneFiles(1, at("2026-04-01 12:00"), time.Time{})
	if _, err := os.Stat(filepath.Join(dir, "usage-2026-02.jsonl")); err == nil {
		t.Fatal("February kept in April")
	}
}

// H5: a data directory whose name has glob characters is read as itself:
// its history is replayed and pruned, and a sibling the name would match
// as a pattern ("data[1]" matches "data1") is never touched. A file whose
// name isn't a month is never pruned.
func TestLiteralDataDirectory(t *testing.T) {
	root := t.TempDir()
	dir, sibling := filepath.Join(root, "data[1]"), filepath.Join(root, "data1")
	for _, d := range []string{dir, sibling} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		os.WriteFile(filepath.Join(d, "usage-2020-01.jsonl"), []byte("{}\n"), 0o600)
	}
	os.WriteFile(filepath.Join(dir, "usage-notes.jsonl"), []byte("{}\n"), 0o600)
	now := time.Now()
	rec, _ := json.Marshal(Record{Time: now, KeyID: "k", User: "u", Model: "m", Status: 200, TotalTokens: 7})
	os.WriteFile(filepath.Join(dir, "usage-"+now.UTC().Format("2006-01")+".jsonl"), append(rec, '\n'), 0o600)

	u, err := openUsage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	if day, _ := u.KeyTokens("k", now); day != 7 {
		t.Fatalf("replayed %d tokens from %s, want 7", day, dir)
	}
	if n, err := u.pruneFiles(1, now, time.Time{}); err != nil || n != 1 {
		t.Fatalf("pruned %d (%v), want 1", n, err)
	}
	for _, p := range []string{filepath.Join(sibling, "usage-2020-01.jsonl"), filepath.Join(dir, "usage-notes.jsonl")} {
		if _, err := os.Stat(p); err != nil {
			t.Errorf("%s was deleted", p)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "usage-2020-01.jsonl")); err == nil {
		t.Error("the directory's own old month wasn't pruned")
	}
	// Body-log day files the same way.
	b := &bodyLog{dir: dir}
	os.WriteFile(filepath.Join(dir, "2020-01-02.jsonl"), []byte("{}\n"), 0o600)
	os.WriteFile(filepath.Join(sibling, "2020-01-02.jsonl"), []byte("{}\n"), 0o600)
	if err := b.prune(30); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "2020-01-02.jsonl")); err == nil {
		t.Error("old body-log day kept")
	}
	if _, err := os.Stat(filepath.Join(sibling, "2020-01-02.jsonl")); err != nil {
		t.Error("the sibling's body log was deleted")
	}
}

// H6: a record keeps its end-user label in bytes of its own, bounded, not a
// slice of the request's buffer.
func TestEndUserDetached(t *testing.T) {
	big := strings.Repeat("a", 1<<16)
	r := Record{EndUser: big[:100]}
	boundRecord(&r)
	if r.EndUser != big[:100] || unsafe.StringData(r.EndUser) == unsafe.StringData(big) {
		t.Fatal("the label still shares the input's bytes")
	}
	r = Record{EndUser: big}
	boundRecord(&r)
	if len(r.EndUser) > maxEndUser {
		t.Fatalf("label of %d bytes kept", len(r.EndUser))
	}
}

// M11: a key's recent records age out with its totals; a ring left empty
// is dropped.
func TestKeyRecentAgesOut(t *testing.T) {
	u, err := openUsage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer u.Close()
	old, recent := time.Now().AddDate(-2, 0, 0), time.Now()
	u.mu.Lock()
	u.keyRecent = map[string]*keyRing{"gone": {}, "mixed": {}}
	u.keyRecent["gone"].push(Record{Time: old, KeyID: "gone"})
	for _, at := range []time.Time{old, recent, old, recent} {
		u.keyRecent["mixed"].push(Record{Time: at, KeyID: "mixed"})
	}
	u.mu.Unlock()
	u.pruneBefore(dayOf(time.Now().AddDate(-1, 0, 0)))
	if _, ok := u.keyRecent["gone"]; ok {
		t.Fatal("an aged-out key's ring kept")
	}
	got := u.KeyRecent("mixed")
	if len(got) != 2 || got[0].Time.Before(time.Now().AddDate(0, 0, -1)) || got[1].Time.Before(time.Now().AddDate(0, 0, -1)) {
		t.Fatalf("mixed ring: %d records %+v", len(got), got)
	}
}

// H7: a file ending in a partial line gets a newline before new records.
func TestUsageFileRepairsPartialLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "usage-2026-10.jsonl")
	os.WriteFile(path, []byte(`{"id":"a"}`+"\n"+`{"id":"cut`), 0o600)
	wc, err := openUsageFile(path)
	if err != nil {
		t.Fatal(err)
	}
	wc.Write([]byte(`{"id":"b"}` + "\n"))
	wc.Close()
	data, _ := os.ReadFile(path)
	if !strings.HasSuffix(string(data), `{"id":"cut`+"\n"+`{"id":"b"}`+"\n") {
		t.Fatalf("got %q", data)
	}
}

// M3: an entry written after a crash cut the last one short is readable, and
// the cut one is counted as lost.
func TestA19BodyLogPartialLine(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	path := filepath.Join(dir, now.Local().Format("2006-01-02")+".jsonl")
	if err := os.WriteFile(path, []byte(`{"id":"b-cut","ts":"2026-`), 0o600); err != nil {
		t.Fatal(err)
	}
	b := openBodyLog(dir)
	id := newBodyID(now)
	b.write(bodyEntry{ID: id, Time: now, Model: "m"})
	b.Close()
	if e, err := b.get(context.Background(), id); err != nil || e.ID != id {
		t.Fatalf("entry after the fragment: %v %v", e, err)
	}
	if b.dropped.Load() != 1 {
		t.Fatalf("dropped %d, want 1 (the cut entry)", b.dropped.Load())
	}
}

// M3: an outage recorded after a crash cut the last line short survives a
// restart, and the cut record is counted.
func TestA20OutageLogPartialLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "outages.jsonl")
	if err := os.WriteFile(path, []byte(`{"backend":"cut`), 0o600); err != nil {
		t.Fatal(err)
	}
	l := openOutageLog(path)
	now := time.Now()
	l.add(Outage{Backend: "http://gpu/v1", Start: now.Add(-time.Minute), End: now, Cause: "refused"})
	l.close()
	if l.writeErrs.Load() != 1 {
		t.Fatalf("write errors %d, want 1 (the cut record)", l.writeErrs.Load())
	}
	again := openOutageLog(path)
	defer again.close()
	if got := again.forBackend("http://gpu/v1"); len(got) != 1 {
		t.Fatalf("after a restart: %d outages", len(got))
	}
}

// H3: strict_state refuses ids the router didn't see created; a corrupt
// owners file is set aside, not silently emptied.
func TestA29StrictAndCorrupt(t *testing.T) {
	s, tok := respServer(t, `{"strict_state":true,"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, nil)
	s.scraper = nil
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","previous_response_id":"resp_never_seen"}`); w.Code != 403 {
		t.Errorf("unknown id under strict_state: %d", w.Code)
	}
	a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi"}`)
	if w := a14Request(s, tok, "/v1/responses", `{"model":"m","input":"hi","previous_response_id":"resp_1"}`); w.Code != 200 {
		t.Errorf("own id under strict_state: %d", w.Code)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "state-owners.json")
	os.WriteFile(path, []byte("{not json"), 0o600)
	openStateOwners(path)
	aside, _ := filepath.Glob(path + ".corrupt-*")
	if _, err := os.Stat(path); err == nil || len(aside) != 1 {
		t.Fatalf("corrupt file not set aside: %v %v", err, aside)
	}
}

// M6: a failed directory sync is counted and reported; an unsupported one isn't.
func TestA31DirSyncReported(t *testing.T) {
	old := syncDir
	t.Cleanup(func() { syncDir = old })
	before := dirSyncErrs.Load()
	syncDir = func(string) error { return errors.New("input/output error") }
	if err := atomicWrite(filepath.Join(t.TempDir(), "x.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	syncDir = func(string) error { return syscall.EINVAL }
	atomicWrite(filepath.Join(t.TempDir(), "y.json"), []byte("{}"), 0o600)
	if got := dirSyncErrs.Load() - before; got != 1 {
		t.Fatalf("%d sync errors counted, want 1", got)
	}
	s, _ := a15Server(t, `{"models":[]}`, a15OK)
	if s.storageHealth().DirSyncErrors == 0 {
		t.Fatal("not in storage health")
	}
}

// M7: a second router on the same data directory refuses to start.
func TestA34DataDirLocked(t *testing.T) {
	s, _ := a15Server(t, `{"models":[]}`, a15OK)
	if s2, err := newServer(s.cfgPath); err == nil {
		closeStores(s2)
		t.Fatal("a second server opened the same data directory")
	}
	closeStores(s)
	s3, err := newServer(s.cfgPath)
	if err != nil {
		t.Fatalf("after the first one closed: %v", err)
	}
	closeStores(s3)
}

// H2: a newer success after a 404 model_not_found or a 401 clears the flag
// it set: the adverse transition is one step, so the success can't land
// between its epoch change and its flag.
func TestA44AdverseTransitionAtomic(t *testing.T) {
	for _, kind := range []string{"missing", "auth"} {
		for range 2000 {
			b := &Backend{}
			e0 := b.epoch.Load()
			var wg sync.WaitGroup
			var applied atomic.Bool
			var seen atomic.Int64
			wg.Add(2)
			go func() {
				defer wg.Done()
				if kind == "missing" {
					b.markModelMissing("gone", time.Minute)
				} else {
					b.markAuthFailed(time.Minute)
				}
			}()
			go func() {
				defer wg.Done()
				for {
					if e := b.epoch.Load(); e != e0 {
						// A request sent after the failure was observed
						// succeeds: newer news.
						before := b.okAt.Load()
						b.markOKSince(e, true)
						applied.Store(b.okAt.Load() != before)
						seen.Store(e)
						return
					}
				}
			}()
			wg.Wait()
			if applied.Load() && b.epoch.Load() == seen.Load() && (b.modelMissing.Load() || b.authFailed.Load()) {
				t.Fatalf("%s: a newer success was overwritten by the older failure's flag", kind)
			}
		}
	}
}

// M2: usage storage that starts failing after the plan stops priced
// dispatch, failover included.
func TestAudit53StorageCheckedAtDispatch(t *testing.T) {
	var s *Server
	var second int
	s, tok := a15Server(t, `{"models":[{"name":"m","pricing":{"input":2,"output":8},"max_output_tokens":4096,"backends":[
		{"url":"http://first/v1","metrics":"off"},{"url":"http://second/v1","priority":1,"metrics":"off"}]}]}`,
		func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "first" {
				s.usage.sinkDown.Store(true) // the disk fails while the request is under way
				return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
			}
			second++
			return a15OK(r)
		})
	s.scraper = nil
	defer s.usage.sinkDown.Store(false)
	w := a14Request(s, tok, "/v1/chat/completions", a50Body)
	if second != 0 || w.Code == 200 {
		t.Fatalf("priced failover while usage is lost: status %d, %d calls", w.Code, second)
	}

	// Failing before the first attempt is sent: answered as the plan would.
	s.usage.sinkDown.Store(false)
	c := &proxyCall{s: s, w: httptest.NewRecorder(), model: "m"}
	c.storageFailing()
	if rw := c.w.(*httptest.ResponseRecorder); rw.Code != 503 || !strings.Contains(rw.Body.String(), "usage_storage_failing") {
		t.Fatalf("storageFailing: %d %s", rw.Code, rw.Body.String())
	}
}

// H4: creating the ledger or a usage file syncs its directory.
func TestAudit57NewFilesSyncDirectory(t *testing.T) {
	var synced atomic.Int64
	old := syncDir
	syncDir = func(dir string) error { synced.Add(1); return old(dir) }
	defer func() { syncDir = old }()
	l, u, _ := a56Ledger(t)
	before := synced.Load()
	a56Hold(t, l, "tx-1", time.Now())
	if synced.Load() == before {
		t.Fatal("the new journal's directory wasn't synced")
	}
	before = synced.Load()
	if err := u.writeDurable([]Record{{ID: "r", Tx: "tx-2", Time: time.Now().UTC()}}); err != nil {
		t.Fatal(err)
	}
	if synced.Load() == before {
		t.Fatal("the new usage file's directory wasn't synced")
	}
}

// H4: a directory sync that failed when a durable file was created is
// tried again when the file is opened again, until it works.
func TestAudit58DirSyncRetried(t *testing.T) {
	var calls atomic.Int64
	old := syncDir
	syncDir = func(dir string) error {
		if calls.Add(1) == 1 {
			return errors.New("input/output error")
		}
		return nil
	}
	defer func() { syncDir = old }()
	path := filepath.Join(t.TempDir(), "ledger.jsonl")
	if _, _, err := openAppendDurable(path); err == nil {
		t.Fatal("first open: the failed directory sync wasn't reported")
	}
	f, _, err := openAppendDurable(path)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if calls.Load() != 2 {
		t.Fatalf("directory synced %d times, want a retry on the second open", calls.Load())
	}
	f, _, _ = openAppendDurable(path)
	f.Close()
	if calls.Load() != 2 {
		t.Fatalf("directory synced again (%d) after it had worked", calls.Load())
	}
}

// H6: a consistent backup that fails after stopping the router starts it
// again: a marker it can't write, or an archive that fails.
func TestAudit58BackupRestarts(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not installed")
	}
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("curl not installed")
	}
	health := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, `{"status":"ok","inflight":0}`) }))
	defer health.Close()
	hu, _ := url.Parse(health.URL)
	gw, _ := filepath.Abs("deploy/gw")
	for name, setup := range map[string]func(dir string){
		"marker": func(dir string) { os.MkdirAll(filepath.Join(dir, "data", "last-backup.json"), 0o755) }, // can't be written
		"tar":    func(dir string) { os.Remove(filepath.Join(dir, "config.json")) },                       // archive fails
	} {
		dir, home, bin := t.TempDir(), t.TempDir(), t.TempDir()
		os.MkdirAll(filepath.Join(dir, "data"), 0o755)
		os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600)
		setup(dir)
		log := filepath.Join(bin, "docker.log")
		fake := "#!/usr/bin/env bash\necho \"$*\" >> " + log + "\n[ \"$1\" = ps ] && echo abc123\n[ \"$1 $4\" = \"exec datadir\" ] && echo /app/data\nexit 0\n"
		os.WriteFile(filepath.Join(bin, "docker"), []byte(fake), 0o755)
		cmd := exec.Command("bash", gw, "backup", "--consistent")
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "HOME="+home, "MR_DIR="+dir, "MR_PORT="+hu.Port())
		out, _ := cmd.CombinedOutput()
		data, _ := os.ReadFile(log)
		var calls []string
		for sc := bufio.NewScanner(bytes.NewReader(data)); sc.Scan(); {
			calls = append(calls, sc.Text())
		}
		joined := strings.Join(calls, "\n")
		if !strings.Contains(joined, "compose stop") || !strings.Contains(joined, "compose up -d") {
			t.Fatalf("%s failure: docker calls %q; output %s", name, calls, out)
		}
	}
}

// L2: two backups in the same second are two archives, and a failed one
// leaves no partial archive behind.
func TestAudit60BackupNames(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash not installed")
	}
	gw, _ := filepath.Abs("deploy/gw")
	dir, home := t.TempDir(), t.TempDir()
	os.MkdirAll(filepath.Join(dir, "data"), 0o755)
	os.WriteFile(filepath.Join(dir, "config.json"), []byte("{}"), 0o600)
	run := func(env ...string) error {
		cmd := exec.Command("bash", gw, "backup")
		cmd.Env = append(append(os.Environ(), "HOME="+home, "MR_DIR="+dir), env...)
		return cmd.Run()
	}
	for range 2 {
		if err := run(); err != nil {
			t.Fatal(err)
		}
	}
	archives, _ := filepath.Glob(filepath.Join(home, "llmodelrouter-backups", "llmodelrouter-*.tgz"))
	if len(archives) != 2 {
		t.Fatalf("archives %v, want two", archives)
	}
	// A tar that fails: no new archive, and no partial file left.
	bin := t.TempDir()
	os.WriteFile(filepath.Join(bin, "tar"), []byte("#!/usr/bin/env bash\necho half > \"$2\"\nexit 1\n"), 0o755)
	if err := run("PATH=" + bin + ":" + os.Getenv("PATH")); err == nil {
		t.Fatal("a failed tar reported success")
	}
	all, _ := filepath.Glob(filepath.Join(home, "llmodelrouter-backups", "*"))
	hidden, _ := filepath.Glob(filepath.Join(home, "llmodelrouter-backups", ".*"))
	if len(all) != 2 || len(hidden) != 0 {
		t.Fatalf("after a failed backup: %v %v", all, hidden)
	}
}

// H2, M4: a hold whose record took the usual way goes at a checkpoint only
// once that record is synced, and the checkpoint reads no usage file: a
// row merely in the file (unsynced, or written by hand) frees nothing.
func TestAudit61CheckpointNeedsSyncedRecord(t *testing.T) {
	var syncs atomic.Int64
	old := openUsageFile
	t.Cleanup(func() { openUsageFile = old }) // before the stores: restored after they close
	openUsageFile = func(p string) (io.WriteCloser, error) {
		f, err := old(p)
		if err != nil {
			return nil, err
		}
		return a61Sink{f.(*os.File), &syncs}, nil
	}
	l, u, dir := a56Ledger(t)
	path := filepath.Join(dir, "ledger.jsonl")
	at := time.Now().Add(-time.Hour)
	a56Hold(t, l, "tx-fallback", at)
	a56Hold(t, l, "tx-handwritten", at)

	// tx-fallback: its settlement took the usual way, synced by the writer.
	u.enqueue(Record{ID: "shared", Tx: "tx-fallback", KeyID: "k", Time: at, Status: 200, TotalTokens: 5})
	if err := u.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	if syncs.Load() == 0 {
		t.Fatal("a priced record that took the usual way wasn't synced")
	}
	// tx-handwritten: a row in the file nobody synced.
	line, _ := json.Marshal(Record{ID: "shared", Tx: "tx-handwritten", KeyID: "k", Time: at, Status: 200})
	f, _ := os.OpenFile(filepath.Join(u.dir, "usage-"+at.UTC().Format("2006-01")+".jsonl"), os.O_APPEND|os.O_WRONLY, 0o600)
	f.Write(append(line, '\n'))
	f.Close()

	var junk bytes.Buffer
	for i := 0; junk.Len() <= ledgerCompactBytes; i++ {
		fmt.Fprintf(&junk, `{"op":"hold","tx":"tx-old-%d","key":"k","tokens":100}`+"\n"+`{"op":"done","tx":"tx-old-%d"}`+"\n", i, i)
	}
	jf, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	jf.Write(junk.Bytes())
	jf.Close()
	a56Hold(t, l, "tx-new", time.Now()) // a write: compaction runs after it
	open, _, _ := readLedger(path)
	if _, ok := open["tx-fallback"]; ok {
		t.Error("the synced fallback's hold stayed open")
	}
	if _, ok := open["tx-handwritten"]; !ok {
		t.Error("a row nobody synced freed its hold")
	}
	if _, ok := open["tx-new"]; !ok || len(open) != 2 {
		t.Errorf("checkpoint holds %v", open)
	}
}

// a61Sink counts syncs of a usage file.
type a61Sink struct {
	f     *os.File
	syncs *atomic.Int64
}

func (s a61Sink) Write(p []byte) (int, error) { return s.f.Write(p) }

func (s a61Sink) Close() error { return s.f.Close() }

func (s a61Sink) Sync() error { s.syncs.Add(1); return s.f.Sync() }

// H2: a config replaced while the router starts is loaded by the watcher:
// startup fingerprints what it loaded, not the file as it is afterwards.
func TestAudit63StartupReplacementSeen(t *testing.T) {
	mkfifo, err := exec.LookPath("mkfifo")
	if err != nil {
		t.Skip("mkfifo not installed")
	}
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config.json")
	conf := func(name string) []byte {
		return []byte(`{"models":[{"name":"` + name + `","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`)
	}
	os.WriteFile(cfg, conf("old"), 0o600)
	os.MkdirAll(filepath.Join(dir, "data"), 0o755)
	keys := filepath.Join(dir, "data", "keys.json")
	if out, err := exec.Command(mkfifo, keys).CombinedOutput(); err != nil {
		t.Skipf("mkfifo: %v %s", err, out)
	}
	type result struct {
		s   *Server
		err error
	}
	started := make(chan result, 1)
	go func() { s, err := newServer(cfg); started <- result{s, err} }() // blocks reading the FIFO
	// Startup is held up once it has the FIFO open for reading: until then
	// a writer's non-blocking open fails (ENXIO). No sleep decides it.
	var f *os.File
	for deadline := time.Now().Add(10 * time.Second); f == nil; {
		if w, err := os.OpenFile(keys, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
			f = w
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("startup never opened the key store")
		}
		time.Sleep(time.Millisecond)
	}
	// Replaced while startup is held up (reading, until the writer closes),
	// with a later mtime.
	os.WriteFile(cfg, conf("new"), 0o600)
	later := time.Now().Add(2 * time.Second)
	os.Chtimes(cfg, later, later)
	f.Close() // an empty key store
	// Any later read of the FIFO gets EOF too, rather than waiting forever
	// for a writer.
	feeding := make(chan struct{})
	defer close(feeding)
	go func() {
		for {
			select {
			case <-feeding:
				return
			case <-time.After(time.Millisecond):
			}
			if w, err := os.OpenFile(keys, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
				w.Close()
			}
		}
	}()
	var res result
	select {
	case res = <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("startup didn't finish")
	}
	if res.err != nil {
		t.Fatal(res.err)
	}
	s := res.s
	t.Cleanup(func() { closeStores(s) })
	s.scraper = nil
	if _, ok := s.router.Load().exact["old"]; !ok {
		t.Skip("startup read the file after it was replaced: the window wasn't hit")
	}
	var busy string
	s.watchConfigOnce(&busy)
	if _, ok := s.router.Load().exact["new"]; !ok {
		t.Fatal("the config replaced during startup was never loaded")
	}
}

// H2: what a cut-off write left is removed before the next append, so the
// entry that append acknowledges is read back (and the journal stays clean).
func TestAudit65TornTailRepaired(t *testing.T) {
	old := ownersSaveDelay
	ownersSaveDelay = time.Hour
	t.Cleanup(func() { ownersSaveDelay = old })
	path := filepath.Join(t.TempDir(), "state-owners.json")
	o := openStateOwners(path)
	o.add("d", "c", "k")
	o.setSize("d", "c", 100)
	o.save()
	os.WriteFile(o.journalPath(), []byte(`{"d":"pri`), 0o600) // a write cut off
	ref, _, _ := o.claimTurn("d", "c", o.convState("d", "c"), true)
	if err := o.journalTurn(context.Background(), ref, time.Now().Add(5*time.Second)); err != nil {
		t.Fatal(err)
	}
	o2 := openStateOwners(path) // a crash: o never saved or closed
	defer o2.Close()
	if n, ok := o2.sizeKnown("d", "c"); ok {
		t.Fatalf("the acknowledged entry was lost behind the fragment: size %d", n)
	}
	if n := o2.loadErrs.Load(); n != 0 {
		t.Fatalf("the cut-off write was left in the journal (replay found it untrustworthy): %d", n)
	}
	o.Close()
}

// L1: an unterminated last line is torn whatever its length against the
// reader's buffer (one that fills it exactly ends with an empty read).
func TestAudit67TornAtBufferBoundary(t *testing.T) {
	for _, n := range []int{15, 16, 17, 32, 33} {
		br := bufio.NewReaderSize(strings.NewReader("ok\n"+strings.Repeat("x", n)), 16)
		if line, over, torn, err := readBoundedLine(br, 64); string(line) != "ok\n" || over || torn || err != nil {
			t.Fatalf("%d: first line %q %v %v %v", n, line, over, torn, err)
		}
		if line, over, torn, err := readBoundedLine(br, 64); len(line) != n || over || !torn || err != nil {
			t.Errorf("%d unterminated bytes: len %d over %v torn %v err %v", n, len(line), over, torn, err)
		}
		if _, _, _, err := readBoundedLine(br, 64); err == nil {
			t.Errorf("%d: no EOF after the last line", n)
		}
	}
	if line, _, torn, err := readBoundedLine(bufio.NewReader(strings.NewReader("")), 64); line != nil || torn || err == nil {
		t.Errorf("empty input: %q %v %v", line, torn, err)
	}

	// The ledger and the journal at the default buffer size (4096).
	path := filepath.Join(t.TempDir(), "ledger.jsonl")
	os.WriteFile(path, []byte(`{"op":"hold","tx":"a","tokens":1}`+"\n"+strings.Repeat("x", 4096)), 0o600)
	if open, corrupt, err := readLedger(path); len(open) != 1 || corrupt != 0 || err != nil {
		t.Errorf("ledger with a 4096-byte torn tail: open %d corrupt %d err %v", len(open), corrupt, err)
	}
	o := a65Journal(t, strings.Repeat("x", 4096), false, false)
	if _, ok := o.sizeKnown("d", "c"); !ok || o.loadErrs.Load() != 0 {
		t.Errorf("journal with a 4096-byte torn tail: conversation known %v, errors %d", ok, o.loadErrs.Load())
	}
}

// L2: a config file that can't be read is reported (status, metric), and
// cleared once it's back; the running config stays.
func TestAudit101ConfigUnreadable(t *testing.T) {
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	metric := func() string {
		w := httptest.NewRecorder()
		s.handlePromMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
		for _, l := range strings.Split(w.Body.String(), "\n") {
			if strings.HasPrefix(l, "llmodelrouter_config_unreadable ") {
				return l
			}
		}
		return ""
	}
	if err := os.Rename(s.cfgPath, s.cfgPath+".away"); err != nil {
		t.Fatal(err)
	}
	var busy string
	s.watchConfigOnce(&busy)
	if !s.storageHealth().ConfigUnreadable || metric() != "llmodelrouter_config_unreadable 1" {
		t.Fatalf("missing config: status %v, metric %q", s.storageHealth().ConfigUnreadable, metric())
	}
	if _, ok := s.router.Load().exact["m"]; !ok {
		t.Fatal("the running config was dropped")
	}
	if err := os.Rename(s.cfgPath+".away", s.cfgPath); err != nil {
		t.Fatal(err)
	}
	s.watchConfigOnce(&busy)
	if s.storageHealth().ConfigUnreadable || metric() != "llmodelrouter_config_unreadable 0" {
		t.Fatalf("restored config: status %v, metric %q", s.storageHealth().ConfigUnreadable, metric())
	}
}

// The Advisor's snoozes file, when damaged, is reported (not silently
// emptied), and kept aside before the next snooze replaces it.
func TestAudit105SnoozesFileUnreadable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "insights.json")
	damaged := []byte(`{"dismissed":{"disk_low":"2099-01-01T00:00:00Z"`) // cut off
	if err := os.WriteFile(path, damaged, 0o600); err != nil {
		t.Fatal(err)
	}
	st := newInsightStore(dir)
	if st.dismissed("disk_low", time.Now()) {
		t.Fatal("a snooze was read from a damaged file")
	}
	if st.loadError() == "" {
		t.Fatal("the damaged snoozes file wasn't reported")
	}
	if err := st.dismiss("clock", time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	kept, err := os.ReadFile(filepath.Join(dir, "insights-unreadable.json"))
	if err != nil || string(kept) != string(damaged) {
		t.Fatalf("the damaged file wasn't kept: %v %q", err, kept)
	}
	if st.loadError() != "" {
		t.Fatal("still reported once a whole file was written")
	}
	if data, _ := os.ReadFile(path); !strings.Contains(string(data), "clock") {
		t.Fatalf("new snoozes file: %s", data)
	}
	// A missing file is no error.
	if st := newInsightStore(t.TempDir()); st.dismissed("x", time.Now()) || st.loadError() != "" {
		t.Fatal("a missing snoozes file was reported")
	}
	// /admin/status shows it.
	s, _ := a15Server(t, `{"models":[{"name":"m","backends":[{"url":"http://gpu/v1","metrics":"off"}]}]}`, a15OK)
	s.scraper = nil
	msg := "unexpected end of JSON input"
	s.insightStore.loadErr.Store(&msg)
	if h := s.storageHealth(); h.SnoozesError != msg {
		t.Fatalf("status: %q", h.SnoozesError)
	}
}

// H4: the router's applied state is recorded beside its config, so an edit
// of data_dir that waits for a restart moves neither healthcheck nor the
// directory a backup takes (llmodelrouter datadir).
func TestAudit121AppliedDataDir(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	old, wanted := filepath.Join(dir, "old"), filepath.Join(dir, "new")
	for _, d := range []string{old, wanted} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	instance := "inst-live"
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"status":"ok","instance":%q}`, instance)
	}))
	defer hs.Close()
	addr := strings.TrimPrefix(hs.URL, "http://")
	writeCfg := func(dataDir string) {
		if err := os.WriteFile(cfgPath, []byte(`{"data_dir":"`+dataDir+`","models":[]}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// The running router (instance inst-live) uses old/; new/ holds a stale
	// record of another router.
	writeCfg("old")
	if err := writeApplied(cfgPath, listening{Addr: addr, Scheme: "http", Instance: instance, DataDir: old}); err != nil {
		t.Fatal(err)
	}
	if err := writeListening(wanted, listening{Addr: "127.0.0.1:1", Scheme: "http", Instance: "inst-stale"}); err != nil {
		t.Fatal(err)
	}
	if got, code, msg := datadirCheck(cfgPath, true); got != old || code != 0 {
		t.Fatalf("no change pending: %q %d %s", got, code, msg)
	}
	// The audit's scenario: data_dir edited to an existing new/, not yet
	// applied.
	writeCfg("new")
	if got, code, msg := datadirCheck(cfgPath, true); got != old || code != 3 || !strings.Contains(msg, wanted) {
		t.Fatalf("pending data_dir: %q %d %s", got, code, msg)
	}
	if got, code, _ := datadirCheck(cfgPath, false); got != old || code != 0 {
		t.Fatalf("without -pending: %q %d", got, code)
	}
	if l, err := appliedTarget(cfgPath); err != nil || l.Addr != addr || l.Instance != instance {
		t.Fatalf("healthcheck follows the edit: %s %s %v", l.Addr, l.Instance, err)
	}
	// Another process answering: not confirmed.
	instance = "someone-else"
	if _, code, _ := datadirCheck(cfgPath, true); code != 1 {
		t.Fatalf("another instance answering: %d", code)
	}
	// The record is named after the config, beside it.
	if _, err := os.Stat(filepath.Join(dir, ".config.json.applied")); err != nil {
		t.Fatal(err)
	}
}

// H4: gw backup takes the directory the running router confirms, and
// refuses (before any stop) while a data_dir edit waits for a restart.
func TestAudit121GwBackupAppliedDir(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("no bash")
	}
	if _, err := exec.LookPath("curl"); err != nil {
		t.Skip("no curl")
	}
	health := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"status":"ok","inflight":0}`)
	}))
	defer health.Close()
	port := health.URL[strings.LastIndex(health.URL, ":")+1:]
	gw, _ := filepath.Abs("deploy/gw")
	for name, c := range map[string]struct {
		datadir string // the fake router's answer to datadir -pending
		ok      bool
		archive string // a directory the archive must hold
	}{
		"applied":         {`echo /app/live; exit 0`, true, "live/"},
		"pending":         {`echo /app/live; echo "data_dir in /app/config.json is /app/new, but the running router uses /app/live until it restarts" >&2; exit 3`, false, ""},
		"unknown":         {`echo "the running router's data directory can't be confirmed: refused" >&2; exit 1`, false, ""},
		"without-datadir": {`echo 'unknown command "datadir"' >&2; exit 2`, true, "new/"},
	} {
		dir, home, bin := t.TempDir(), t.TempDir(), t.TempDir()
		for _, d := range []string{"live", "new"} {
			os.MkdirAll(filepath.Join(dir, d), 0o755)
			os.WriteFile(filepath.Join(dir, d, "keys.json"), []byte("{}"), 0o600)
		}
		os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"data_dir":"new"}`), 0o600)
		log := filepath.Join(bin, "docker.log")
		fake := "#!/usr/bin/env bash\necho \"$*\" >> " + log + "\n[ \"$1\" = ps ] && { echo abc123; exit 0; }\nif [ \"$1 $4\" = \"exec datadir\" ]; then " + c.datadir + "; fi\nexit 0\n"
		os.WriteFile(filepath.Join(bin, "docker"), []byte(fake), 0o755)
		cmd := exec.Command("bash", gw, "backup", "--consistent")
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "HOME="+home, "MR_DIR="+dir, "MR_PORT="+port)
		out, err := cmd.CombinedOutput()
		archives, _ := filepath.Glob(filepath.Join(home, "llmodelrouter-backups", "llmodelrouter-*.tgz"))
		calls, _ := os.ReadFile(log)
		if (err == nil) != c.ok || (len(archives) == 1) != c.ok {
			t.Errorf("%s: %v, archives %v\n%s", name, err, archives, out)
			continue
		}
		if !c.ok {
			if strings.Contains(string(calls), "compose stop") {
				t.Errorf("%s: stopped the router before refusing", name)
			}
			// The router's reason reaches the operator (captured
			// without a temp file), the directory line not taken for it.
			if want := map[string]string{"pending": "gw: data_dir in /app/config.json is /app/new", "unknown": "gw: the running router's data directory can't be confirmed"}[name]; !strings.Contains(string(out), want) {
				t.Errorf("%s: output lacks %q:\n%s", name, want, out)
			}
			continue
		}
		list, lerr := exec.Command("tar", "tzf", archives[0]).Output()
		if lerr != nil || !strings.Contains(string(list), c.archive) {
			t.Errorf("%s: archive holds %s, want %s", name, list, c.archive)
		}
	}
}

// M1: the operator scripts keep no transient file at a predictable /tmp
// path (one a local user could plant as a link): cancelcheck works in a
// private mktemp directory removed on exit, gw backup captures without one.
func TestAudit122NoPredictableTempFiles(t *testing.T) {
	for _, f := range []string{"deploy/gw", "tools/cancelcheck.sh", "tools/restore-drill.sh"} {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(src), "\n") {
			if code, _, _ := strings.Cut(line, "#"); strings.Contains(code, "/tmp/") && !strings.Contains(code, "mktemp") { // (a mktemp template is random and exclusive)
				t.Errorf("%s: fixed /tmp path: %s", f, strings.TrimSpace(line))
			}
		}
	}
	src, _ := os.ReadFile("tools/cancelcheck.sh")
	if !strings.Contains(string(src), `tmpd=$(mktemp -d)`) || !strings.Contains(string(src), `trap 'rm -rf "$tmpd"' EXIT`) {
		t.Fatal("cancelcheck: no private directory removed on exit")
	}
}

// M2: the restore drill's admin requests go only to the certificate the live
// router recorded; the key isn't sent to another listener.
func TestAudit125DrillPinsLiveRouter(t *testing.T) {
	src, err := os.ReadFile("tools/restore-drill.sh")
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(src), "\n") {
		code, _, _ := strings.Cut(line, "#")
		if strings.Contains(code, "curl") && (strings.Contains(code, " -k") || strings.Contains(code, "-sk") || strings.Contains(code, "Authorization")) {
			t.Errorf("restore-drill: %s", strings.TrimSpace(line))
		}
	}
	if !strings.Contains(string(src), "listening.json") || !strings.Contains(string(src), "pinned_get.py") {
		t.Fatal("restore-drill doesn't reach the live router through its record and pin")
	}
	py, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("no python3")
	}
	var authed atomic.Int32
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			authed.Add(1)
		}
		w.Write([]byte(`{"keys":[]}`))
	}))
	defer ts.Close()
	pin := certPin(ts.Certificate().Raw)
	out := t.TempDir() + "/out.json"
	run := func(args ...string) error {
		cmd := exec.Command(py, append([]string{"-I", "tools/pinned_get.py", ts.URL + "/admin/keys", out}, args...)...)
		cmd.Env = append(os.Environ(), "MR_ADMIN_KEY=sk-test")
		b, err := cmd.CombinedOutput()
		if err != nil && strings.Contains(string(b), "sk-test") {
			t.Errorf("the key in the output: %s", b)
		}
		return err
	}
	if err := run(strings.Repeat("0", 64)); err == nil || authed.Load() != 0 {
		t.Fatalf("another certificate: %v, key sent %d times", err, authed.Load())
	}
	if err := run(); err == nil || authed.Load() != 0 {
		t.Fatalf("no pin over https: %v, key sent %d times", err, authed.Load())
	}
	if err := run(pin); err != nil || authed.Load() != 1 {
		t.Fatalf("the recorded certificate: %v, key sent %d times", err, authed.Load())
	}
	if b, _ := os.ReadFile(out); string(b) != `{"keys":[]}` {
		t.Fatalf("answer %q", b)
	}
}

// M4: the restore drill finds the live router through the running router's
// confirmed data directory, not config.json's pending data_dir, and stops
// before restoring anything when that can't be confirmed.
func TestAudit126DrillUsesAppliedDir(t *testing.T) {
	for _, tool := range []string{"bash", "python3"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip("no " + tool)
		}
	}
	drill, _ := filepath.Abs("tools/restore-drill.sh")
	for name, c := range map[string]struct {
		datadir string // the fake router's answer to datadir
		want    string
	}{
		"applied":     {`echo /app/live; exit 0`, "== live router: http://127.0.0.1:4000 (data live)"},
		"unconfirmed": {`echo "the running router's data directory can't be confirmed: no router" >&2; exit 1`, "FAIL: the live router's data directory can't be confirmed"},
		"outside":     {`echo /srv/data; exit 0`, "is outside"},
	} {
		dir, home, bin := t.TempDir(), t.TempDir(), t.TempDir()
		os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"data_dir":"new"}`), 0o600)
		for sub, addr := range map[string]string{"live": "127.0.0.1:4000", "new": "127.0.0.1:9999"} { // new: a stale record
			os.MkdirAll(filepath.Join(dir, sub), 0o755)
			os.WriteFile(filepath.Join(dir, sub, "listening.json"), []byte(`{"addr":"`+addr+`","scheme":"http","instance":"i"}`), 0o644)
		}
		fake := "#!/usr/bin/env bash\nif [ \"$1 $4\" = \"exec datadir\" ]; then " + c.datadir + "; fi\nexit 0\n"
		os.WriteFile(filepath.Join(bin, "docker"), []byte(fake), 0o755)
		cmd := exec.Command("bash", drill)
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "HOME="+home, "MR_DIR="+dir)
		out, err := cmd.CombinedOutput()
		if err == nil || !strings.Contains(string(out), c.want) || strings.Contains(string(out), "9999") {
			t.Errorf("%s: %v\n%s", name, err, out)
		}
		// Applied: found, then stopped at the (absent) archive; otherwise
		// stopped before it.
		if archived := strings.Contains(string(out), "no backup archive"); archived != (name == "applied") {
			t.Errorf("%s: reached the archive step: %v\n%s", name, archived, out)
		}
	}
}

// inspect reads a data directory as a start does and prints what the drill
// compares, without contacting the backend, its metrics or the alert target.
func TestA129InspectNoOutbound(t *testing.T) {
	var conns atomic.Int32
	hs := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	hs.Config.ConnState = func(_ net.Conn, st http.ConnState) {
		if st == http.StateNew {
			conns.Add(1)
		}
	}
	hs.Start()
	defer hs.Close()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	cfg := `{"admin_key":"` + adminKey + `","data_dir":` + jsonString(filepath.Join(dir, "data")) +
		`,"alerts":{"url":"` + hs.URL + `/hook"}` +
		`,"models":[{"name":"m","backends":[{"url":"` + hs.URL + `/v1","metrics_url":"` + hs.URL + `/metrics"}]}]}`
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}

	// The archive: a key, usage on two days, and a journal with an unreadable
	// line (a finding the restored state must show).
	s, err := newServer(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	_, k, err := s.keys.Add("restored", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	today, yesterday := time.Now(), time.Now().AddDate(0, 0, -1)
	for _, r := range []Record{
		{ID: "a", RID: randHex(8), Time: yesterday.UTC(), KeyID: k.ID, User: k.Name, Model: "m", Status: 200, TotalTokens: 7},
		{ID: "b", RID: randHex(8), Time: today.UTC(), KeyID: k.ID, User: k.Name, Model: "m", Status: 200, TotalTokens: 5},
		{ID: "c", RID: randHex(8), Time: today.UTC(), KeyID: k.ID, User: k.Name, Model: "m", Status: 200, TotalTokens: 6},
	} {
		s.usage.Record(r)
	}
	closeStores(s)
	if err := os.WriteFile(filepath.Join(dir, "data", "ledger.jsonl"), []byte("unreadable fixture row\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	before := conns.Load()

	out, err := inspectJSON(cfgPath, 60)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // anything started would have connected by now
	if n := conns.Load() - before; n != 0 {
		t.Fatalf("inspect made %d connection(s) to the backend, metrics or alert target", n)
	}
	var got struct {
		Version string `json:"version"`
		ByDay   map[string]struct {
			Requests    int64 `json:"requests"`
			TotalTokens int64 `json:"total_tokens"`
		} `json:"by_day"`
		Keys []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"keys"`
		Accounting struct {
			Degraded bool `json:"degraded"`
		} `json:"accounting"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if got.Version != version || len(got.Keys) != 1 || got.Keys[0].ID != k.ID || got.Keys[0].Name != "restored" {
		t.Fatalf("version/keys: %s", out)
	}
	d0, d1 := got.ByDay[dayOf(today)], got.ByDay[dayOf(yesterday)]
	if d0.Requests != 2 || d0.TotalTokens != 11 || d1.Requests != 1 || d1.TotalTokens != 7 {
		t.Fatalf("by_day: %s", out)
	}
	if !got.Accounting.Degraded {
		t.Fatalf("the journal's unreadable line isn't a finding: %s", out)
	}
	// The stores were closed: the data directory can be opened again.
	if _, err := inspectJSON(cfgPath, 60); err != nil {
		t.Fatalf("second inspect: %v", err)
	}
}

// The drill loads the archive only through inspect, in a container without a
// network, and never starts a router of its own.
func TestA129DrillRunsNoRouter(t *testing.T) {
	src, err := os.ReadFile("tools/restore-drill.sh")
	if err != nil {
		t.Fatal(err)
	}
	var runs []string
	for _, line := range strings.Split(string(src), "\n") {
		code, _, _ := strings.Cut(line, "#")
		if strings.Contains(code, "docker run") {
			runs = append(runs, code)
		}
		if strings.Contains(code, "--network host") || strings.Contains(code, "-d --name") {
			t.Errorf("restore-drill starts a networked router: %s", strings.TrimSpace(line))
		}
	}
	if len(runs) != 1 || !strings.Contains(runs[0], "--network none") || !strings.Contains(string(src), `"$image" inspect`) {
		t.Fatalf("restore-drill's container: %q", runs)
	}
}

// DEPLOY-002: inspect answers an error with its JSON when the ledger's
// recovery didn't complete; a recovery that completes charges what the last
// run left open, and that is in the totals.
func TestA130InspectRecoveryIncomplete(t *testing.T) {
	dir := t.TempDir()
	cfgPath := a130Config(t, dir)
	if err := os.MkdirAll(filepath.Join(dir, "data", "ledger.jsonl"), 0o700); err != nil {
		t.Fatal(err) // a journal that can't be read
	}
	out, err := inspectJSON(cfgPath, 60)
	if !errors.Is(err, errRecoveryIncomplete) {
		t.Fatalf("err = %v, want errRecoveryIncomplete; %s", err, out)
	}
	var got struct {
		Ledger struct {
			RecoveryPending bool `json:"recovery_pending"`
		} `json:"ledger"`
	}
	if json.Unmarshal(out, &got) != nil || !got.Ledger.RecoveryPending {
		t.Fatalf("the answer doesn't show the pending recovery: %s", out)
	}

	// Healthy, with a hold the last run left open: charged, and counted.
	dir = t.TempDir()
	cfgPath = a130Config(t, dir)
	s, err := newServer(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	_, k, err := s.keys.AddWith(Key{Name: "q", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	closeStores(s)
	hold := fmt.Sprintf(`{"op":"hold","tx":"tx-open","id":"r-open","key":%q,"user":"q","model":"m","tokens":40,"ts":%q}`+"\n",
		k.ID, time.Now().UTC().Format(time.RFC3339Nano))
	if err := os.WriteFile(filepath.Join(dir, "data", "ledger.jsonl"), []byte(hold), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err = inspectJSON(cfgPath, 60)
	if err != nil {
		t.Fatalf("healthy archive: %v: %s", err, out)
	}
	var ok struct {
		ByDay map[string]struct {
			TotalTokens int64 `json:"total_tokens"`
		} `json:"by_day"`
	}
	if json.Unmarshal(out, &ok) != nil || ok.ByDay[dayOf(time.Now())].TotalTokens != 40 {
		t.Fatalf("the open hold isn't charged in the totals: %s", out)
	}
}

// DEPLOY-002 and DEPLOY-004: the drill passes only a complete recovery, and
// a finding in the restored accounting only when the live router has it now;
// it runs on Bash 3.2 without a .env, and its exit
// status is its result.
func TestA130DrillResults(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a shell script")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not found")
	}
	clean := `{"degraded":false,"reasons":[],"since":null,"acknowledged_at":null}`
	restoredBad := `{"degraded":true,"reasons":[` + jsonString(a130Reason) + `],"since":"2026-11-30T10:00:00.123456789Z","acknowledged_at":null}`
	shells := []string{"/bin/bash"}
	if p, err := exec.LookPath("bash"); err == nil && p != "/bin/bash" {
		shells = append(shells, p)
	}
	for _, shell := range shells {
		if _, err := os.Stat(shell); err != nil {
			continue
		}
		for _, c := range []struct {
			name  string
			drill a130Drill
			code  int
			want  string
		}{
			{"healthy", a130Drill{a130Inspect(clean), 0, clean}, 0, "PASS: the backup restores"},
			{"recovery incomplete", a130Drill{a130Inspect(clean), 3, clean}, 1, "its ledger can't be recovered"},
			{"finding the live router has", a130Drill{a130Inspect(restoredBad), 0, restoredBad}, 0, "has the live router's finding"},
			{"finding only restored", a130Drill{a130Inspect(restoredBad), 0, clean}, 1, "the live router doesn't  MISMATCH"},
			// An acknowledgement's time isn't a match (it
			// doesn't say which finding it cleared: engineering
			// audit, DEPLOY-005).
			{"acknowledged since", a130Drill{a130Inspect(restoredBad), 0,
				`{"degraded":false,"reasons":[],"since":null,"acknowledged_at":"2026-11-30T12:00:00+01:00"}`}, 1, "take a new one (gw backup)"},
			{"acknowledged before", a130Drill{a130Inspect(restoredBad), 0,
				`{"degraded":false,"reasons":[],"since":null,"acknowledged_at":"2026-11-30T10:30:00+01:00"}`}, 1, "MISMATCH"},
		} {
			out, code := a130RunDrill(t, shell, c.drill)
			if code != c.code || !strings.Contains(out, c.want) {
				t.Errorf("%s, %s: exit %d (want %d), want %q in:\n%s", shell, c.name, code, c.code, c.want, out)
			}
			if c.code != 0 && strings.Contains(out, "PASS") {
				t.Errorf("%s, %s: PASS printed on a failure:\n%s", shell, c.name, out)
			}
		}
	}
}

// a130Config writes a config whose data directory is dir/data.
func a130Config(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "config.json")
	cfg := `{"admin_key":"` + adminKey + `","data_dir":` + jsonString(filepath.Join(dir, "data")) +
		`,"models":[{"name":"m","backends":[{"url":"http://127.0.0.1:1/v1"}]}]}`
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// a130Drill is one run of tools/restore-drill.sh with docker stubbed (inspect
// answers drillJSON, exiting drillRC) and a fake live router answering the
// admin API (liveAccounting: its /admin/status accounting).
type a130Drill struct {
	drillJSON      string
	drillRC        int
	liveAccounting string
}

func a130RunDrill(t *testing.T, shell string, c a130Drill) (string, int) {
	t.Helper()
	return a132RunDrill(t, shell, a132Drill{drillJSON: c.drillJSON, drillRC: c.drillRC, liveAccounting: c.liveAccounting})
}

const a130Reason = "ledger journal: 2 unreadable lines (moved aside to ledger-corrupt-*.jsonl); holds in them weren't recovered"

func a130Inspect(acc string) string {
	return `{"version":"1.0.0","by_day":{},"keys":[{"id":"k1","name":"a"}],"accounting":` + acc + `,"ledger":{"open_holds":0}}`
}

// DEPLOY-005: an acknowledgement's time isn't evidence that the restored
// finding is the one acknowledged; only the same finding, live now, is.
func TestA132DrillAckIdentity(t *testing.T) {
	shell := a132Shell(t)
	restored := `{"degraded":true,"reasons":["archived usage row unreadable"],"since":"2026-11-30T10:00:00Z","acknowledged_at":null}`
	for _, tc := range []struct {
		name, live string
		code       int
		want       string
	}{
		{"another finding live, acknowledged later", `{"degraded":true,"reasons":["different live integrity finding"],"since":"2026-12-01T10:00:00Z","acknowledged_at":"2026-11-30T12:00:00Z"}`, 1, "the live router doesn't  MISMATCH: archived usage row unreadable"},
		{"acknowledged later, nothing live", `{"degraded":false,"reasons":[],"since":null,"acknowledged_at":"2026-12-01T12:00:00Z"}`, 1, "take a new one (gw backup)"},
		{"the same finding live", `{"degraded":true,"reasons":["archived usage row unreadable","another"],"since":"2026-11-30T10:00:00Z","acknowledged_at":null}`, 0, "has the live router's finding"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, code := a132RunDrill(t, shell, a132Drill{drillJSON: a130Inspect(restored), liveAccounting: tc.live})
			if code != tc.code || !strings.Contains(out, tc.want) || (code != 0 && strings.Contains(out, "PASS")) {
				t.Fatalf("exit %d (want %d), want %q in:\n%s", code, tc.code, tc.want, out)
			}
		})
	}
}

// DEPLOY-006: the days compared exactly are those before the backup's time
// (its manifest, or for an older archive its newest file), in the live
// router's time zone, less max_request_seconds; not before the host's date
// in the file name.
func TestA132DrillBackupDay(t *testing.T) {
	shell := a132Shell(t)
	inspect := func(byDay, recovered string) string {
		if recovered == "" {
			recovered = "null"
		}
		return `{"version":"1.0.0","by_day":` + byDay + `,"keys":[{"id":"k1","name":"a"}],"accounting":` + a132Clean + `,"ledger":{"open_holds":0},"recovered_by_day":` + recovered + `}`
	}
	manifest := func(t time.Time) string {
		return fmt.Sprintf(`{"time_unix":%d,"time":%q,"mode":"live"}`, t.Unix(), t.UTC().Format(time.RFC3339))
	}
	limits := `{"data_dir":"/app/data","max_request_seconds":1800}`
	at := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)        // 2026-12-02 17:00 in Los Angeles
	straddle := time.Date(2026, 12, 3, 8, 10, 0, 0, time.UTC) // 2026-12-03 00:10 in Los Angeles
	liveTwo := `{"by_day":{"2026-12-01":{"requests":1,"total_tokens":10},"2026-12-02":{"requests":2,"total_tokens":20}}}`
	restoredOne := `{"2026-12-01":{"requests":1,"total_tokens":10},"2026-12-02":{"requests":1,"total_tokens":10}}`
	for _, tc := range []struct {
		name string
		d    a132Drill
		code int
		want string
	}{
		{"host date ahead of the router's (UTC name, LA router)", a132Drill{drillJSON: inspect(restoredOne, ""), liveUsage: liveTwo, config: limits, manifest: manifest(at)}, 0, "days before 2026-12-02 must match exactly"},
		{"an earlier day's difference is still caught", a132Drill{drillJSON: inspect(`{"2026-12-01":{"requests":0,"total_tokens":0},"2026-12-02":{"requests":1,"total_tokens":10}}`, ""), liveUsage: liveTwo, config: limits, manifest: manifest(at)}, 1, "2026-12-01: live 1 requests / 10 tokens, restored 0 / 0  MISMATCH"},
		{"a request open across midnight", a132Drill{drillJSON: inspect(restoredOne, ""), liveUsage: liveTwo, config: limits, manifest: manifest(straddle)}, 0, "days before 2026-12-02 must match exactly"},
		{"an older archive without a manifest", a132Drill{drillJSON: inspect(restoredOne, ""), liveUsage: liveTwo, config: limits, fileTime: at}, 0, "no manifest: its newest file's time"},
		{"recovery charged an open hold", a132Drill{drillJSON: inspect(`{"2026-12-01":{"requests":1,"total_tokens":10},"2026-12-02":{"requests":2,"total_tokens":50}}`, `{"2026-12-02":{"requests":1,"total_tokens":40}}`), liveUsage: liveTwo, config: limits, manifest: manifest(at)}, 0, "recovery charged 1 open request(s), 40 tokens"},
		{"more than recovery charged", a132Drill{drillJSON: inspect(`{"2026-12-01":{"requests":1,"total_tokens":10},"2026-12-02":{"requests":2,"total_tokens":50}}`, ""), liveUsage: liveTwo, config: limits, manifest: manifest(at)}, 1, "restored has MORE than live  MISMATCH"},
		{"no request limit", a132Drill{drillJSON: inspect(restoredOne, ""), liveUsage: liveTwo, manifest: manifest(at)}, 0, "no max_request_seconds: a day allowed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.d.liveAccounting, tc.d.tz = a132Clean, "America/Los_Angeles"
			tc.d.name = "llmodelrouter-" + at.UTC().Format("2006-01-02-150405") + "-1-live.tgz" // the host's (UTC) date
			out, code := a132RunDrill(t, shell, tc.d)
			if code != tc.code || !strings.Contains(out, tc.want) || (code != 0 && strings.Contains(out, "PASS")) {
				t.Fatalf("exit %d (want %d), want %q in:\n%s", code, tc.code, tc.want, out)
			}
		})
	}
}

// DEPLOY-006: gw backup puts a manifest in the archive saying when it began.
func TestA132BackupManifest(t *testing.T) {
	shell := a132Shell(t)
	root := t.TempDir()
	mr, bin := filepath.Join(root, "mr"), filepath.Join(root, "bin")
	for _, d := range []string{filepath.Join(mr, "data"), filepath.Join(mr, "deploy"), bin} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	src, err := os.ReadFile("deploy/gw")
	if err != nil {
		t.Fatal(err)
	}
	for path, body := range map[string]string{
		filepath.Join(mr, "deploy", "gw"):  string(src),
		filepath.Join(mr, "config.json"):   `{"admin_key":"x"}`,
		filepath.Join(mr, "data", "u.txt"): "usage",
		filepath.Join(bin, "docker"):       "#!/bin/sh\nexit 0\n",
	} {
		if err := os.WriteFile(path, []byte(body), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	before := time.Now().Unix()
	cmd := exec.Command(shell, filepath.Join(mr, "deploy", "gw"), "backup")
	cmd.Dir = mr
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "MR_DIR="+mr, "HOME="+root, "GW_BACKUP_KEEP=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("gw backup: %v: %s", err, out)
	}
	archives, _ := filepath.Glob(filepath.Join(root, "llmodelrouter-backups", "llmodelrouter-*-live.tgz"))
	if len(archives) != 1 {
		t.Fatalf("archives: %v", archives)
	}
	if left, _ := filepath.Glob(filepath.Join(root, "llmodelrouter-backups", ".manifest.*")); len(left) != 0 {
		t.Fatalf("temp manifest directory left behind: %v", left)
	}
	f, err := os.Open(archives[0])
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	var names []string
	var m struct {
		TimeUnix int64  `json:"time_unix"`
		Mode     string `json:"mode"`
	}
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, h.Name)
		if h.Name == "backup-manifest.json" {
			if err := json.NewDecoder(tr).Decode(&m); err != nil {
				t.Fatal(err)
			}
		}
	}
	if m.TimeUnix < before-1 || m.TimeUnix > time.Now().Unix()+1 || m.Mode != "live" {
		t.Fatalf("manifest %+v (backup began at about %d); archive has %v", m, before, names)
	}
}

// DEPLOY-006: inspect says what its ledger recovery charged, per day, so the
// drill allows a backup taken mid-request that much more than the live
// router settled; a second load (nothing left open) charges nothing.
func TestA132InspectRecoveredByDay(t *testing.T) {
	dir := t.TempDir()
	cfgPath := a130Config(t, dir)
	s, err := newServer(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	_, k, err := s.keys.AddWith(Key{Name: "q", DailyTokens: 100000})
	if err != nil {
		t.Fatal(err)
	}
	closeStores(s)
	hold := fmt.Sprintf(`{"op":"hold","tx":"tx-open","id":"r-open","key":%q,"user":"q","model":"m","tokens":40,"ts":%q}`+"\n",
		k.ID, time.Now().UTC().Format(time.RFC3339Nano))
	if err := os.WriteFile(filepath.Join(dir, "data", "ledger.jsonl"), []byte(hold), 0o600); err != nil {
		t.Fatal(err)
	}
	type answer struct {
		Recovered map[string]recoveredDay `json:"recovered_by_day"`
	}
	out, err := inspectJSON(cfgPath, 60)
	var got answer
	if err != nil || json.Unmarshal(out, &got) != nil {
		t.Fatalf("inspect: %v: %s", err, out)
	}
	if r := got.Recovered[dayOf(time.Now())]; r.Requests != 1 || r.Tokens != 40 || len(got.Recovered) != 1 {
		t.Fatalf("recovered_by_day %v, want today: 1 request, 40 tokens", got.Recovered)
	}
	out, err = inspectJSON(cfgPath, 60)
	got = answer{}
	if err != nil || json.Unmarshal(out, &got) != nil || len(got.Recovered) != 0 {
		t.Fatalf("second load: %v, recovered %v: %s", err, got.Recovered, out)
	}
}

// a132Drill is one run of tools/restore-drill.sh with docker stubbed: inspect
// answers drillJSON (exiting drillRC) for the archive, and a fake live router
// answers the admin API.
type a132Drill struct {
	drillJSON      string
	drillRC        int
	liveAccounting string    // its /admin/status accounting
	liveUsage      string    // its /admin/usage answer (default: no days)
	tz             string    // the live router's TZ (default UTC)
	config         string    // the archive's config.json
	manifest       string    // the archive's backup-manifest.json ("": none)
	fileTime       time.Time // the archive's data files' time
	name           string    // the archive's file name
}

func a132RunDrill(t *testing.T, shell string, c a132Drill) (string, int) {
	t.Helper()
	if c.liveUsage == "" {
		c.liveUsage = `{"by_day":{}}`
	}
	if c.tz == "" {
		c.tz = "UTC"
	}
	if c.config == "" {
		c.config = `{"data_dir":"/app/data"}`
	}
	if c.name == "" {
		c.name = "llmodelrouter-2026-01-02-000000.tgz"
	}
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer drill-admin" {
			http.Error(w, "no", 401)
			return
		}
		switch r.URL.Path {
		case "/admin/usage":
			io.WriteString(w, c.liveUsage)
		case "/admin/keys":
			io.WriteString(w, `{"keys":[{"id":"k1","name":"a"}]}`)
		case "/admin/status":
			io.WriteString(w, `{"accounting":`+c.liveAccounting+`}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer live.Close()
	root := t.TempDir()
	mr := filepath.Join(root, "mr")
	bin := filepath.Join(root, "bin")
	for _, d := range []string{filepath.Join(mr, "data"), bin} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	write := func(path, s string, mode os.FileMode) {
		if err := os.WriteFile(path, []byte(s), mode); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(mr, "config.json"), `{"admin_key":"drill-admin"}`, 0o600)
	write(filepath.Join(mr, "data", "listening.json"), `{"scheme":"http","addr":"`+strings.TrimPrefix(live.URL, "http://")+`"}`, 0o600)
	write(filepath.Join(root, "drill.json"), c.drillJSON, 0o600)
	write(filepath.Join(bin, "docker"), `#!/bin/sh
case "$1" in
  exec) echo /app/data ;;
  inspect) echo "TZ=$DRILL_TZ" ;;
  run)
    for arg do
      [ "$arg" = "TZ=$DRILL_TZ" ] && { cat "$DRILL_JSON"; echo "inspect: fixture" >&2; exit "$DRILL_RC"; }
    done
    echo "inspect ran without the live router's TZ" >&2; exit 1 ;;
  *) exit 1 ;;
esac
`, 0o700)
	// The archive (no .env in it or in MR_DIR: DEPLOY-004).
	archive := filepath.Join(root, c.name)
	f, err := os.Create(archive)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	files := [][2]string{{"config.json", c.config}, {"data/keys.json", `[{"id":"k1","name":"a"}]`}}
	if c.manifest != "" {
		files = append(files, [2]string{"backup-manifest.json", c.manifest})
	}
	for _, nb := range files {
		tw.WriteHeader(&tar.Header{Name: nb[0], Mode: 0o600, Size: int64(len(nb[1])), ModTime: c.fileTime})
		io.WriteString(tw, nb[1])
	}
	tw.Close()
	gz.Close()
	f.Close()

	cmd := exec.Command(shell, "tools/restore-drill.sh", archive)
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "MR_DIR="+mr,
		"DRILL_JSON="+filepath.Join(root, "drill.json"), fmt.Sprintf("DRILL_RC=%d", c.drillRC), "DRILL_TZ="+c.tz)
	out, err := cmd.CombinedOutput()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return string(out), code
}

const a132Clean = `{"degraded":false,"reasons":[],"since":null,"acknowledged_at":null}`

// CAPACITY-007: uploads reserve their bytes, so two can't both fit in room
// for one; results count too, and a batch stops at the key's limit.
func TestFix0771StorageLimit(t *testing.T) {
	fs := newFileStore(t.TempDir())
	if !fs.reserve("k", 600<<10, 1<<20) || fs.reserve("k", 600<<10, 1<<20) {
		t.Fatal("two reservations over the limit both succeeded")
	}
	fs.release("k", 600<<10)
	if !fs.reserve("k", 600<<10, 1<<20) {
		t.Fatal("released bytes still held")
	}

	be := &f76Backend{block: make(chan struct{})}
	s, _ := f76Server(t, `"batches":{"max_inflight":1,"key_storage_mb":1},`, be)
	tok, k, _ := s.keys.AddWith(Key{Name: "b", Batches: true})
	// Another upload in progress holds most of the room: this one is refused.
	s.files.reserve(k.ID, 1<<20-100, -1)
	if w := f76Upload(t, s, tok, "batch", f76Lines(3, func(int) string { return "m" })); w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("upload past a reservation: %d %s", w.Code, w.Body)
	}
	s.files.release(k.ID, 1<<20-100)

	id := f76Batch(t, s, tok, f76Lines(3, func(int) string { return "m" }))
	deadline := time.Now().Add(3 * time.Second)
	for be.inside.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	s.files.reserve(k.ID, 1<<20, -1) // the key's files reach the limit meanwhile
	defer s.files.release(k.ID, 1<<20)
	close(be.block)
	b := f76Wait(t, s, tok, id, terminalStatus)
	if b.Status != "failed" || b.Errors == nil || b.Errors.Data[0].Code != "storage_limit" || b.RequestCounts != (batchCounts{Total: 3, Completed: 1, Failed: 2}) {
		t.Fatalf("at the limit: %+v (errors %+v)", b, b.Errors)
	}
	// The results are the key's files, counted.
	s.files.mu.Lock()
	used := s.files.used[k.ID]
	s.files.mu.Unlock()
	var want int64
	for _, f := range s.files.list(k.ID) {
		want += f.Bytes
	}
	if used != want || want == 0 {
		t.Fatalf("counted %d bytes, files take %d", used, want)
	}
}
