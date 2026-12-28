package main

// The Files API, as far as the Batch API needs it: a key's
// uploaded batch inputs and the outputs its batches wrote, stored in
// data_dir/files and only ever visible to that key. A file is <id> with its
// metadata beside it (<id>.json). Files hold prompts and answers: 0600, and
// deleted after batches.retention_days.

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// fileObj is a file as the OpenAI API describes it.
type fileObj struct {
	ID        string `json:"id"`
	Object    string `json:"object"` // "file"
	Bytes     int64  `json:"bytes"`
	CreatedAt int64  `json:"created_at"`
	ExpiresAt int64  `json:"expires_at,omitempty"`
	Filename  string `json:"filename"`
	Purpose   string `json:"purpose"`            // batch, batch_output
	Status    string `json:"status"`             // "processed" (the SDK still reads it)
	KeyID     string `json:"key_id,omitempty"`   // the owner (stripped from what clients see)
	BatchID   string `json:"batch_id,omitempty"` // an output's batch
}

// public is what a client sees: no owner.
func (f fileObj) public() fileObj {
	f.KeyID, f.BatchID = "", ""
	return f
}

var fileIDRe = regexp.MustCompile(`^file-[0-9a-f]{24}$`)

var errFileNotFound = errors.New("no such file")

// fileStore is data_dir/files.
type fileStore struct {
	dir string
	mu  sync.Mutex // serializes metadata writes and deletes, and guards the byte counts
	// The bytes each key's files take (counted from the metadata on first
	// use, then kept up to date), and the bytes reserved for files on their
	// way: an upload being stored, a running batch's partial results. Both
	// count against key_storage_mb.
	used     map[string]int64
	reserved map[string]int64
}

func newFileStore(dataDir string) *fileStore { return &fileStore{dir: filepath.Join(dataDir, "files")} }

func (fs *fileStore) path(id string) string     { return filepath.Join(fs.dir, id) }
func (fs *fileStore) metaPath(id string) string { return filepath.Join(fs.dir, id+".json") }

func (fs *fileStore) ensure() error { return os.MkdirAll(fs.dir, 0o700) }

// get returns a file's metadata (any owner; callers check it).
func (fs *fileStore) get(id string) (fileObj, error) {
	if !fileIDRe.MatchString(id) {
		return fileObj{}, errFileNotFound
	}
	data, err := os.ReadFile(fs.metaPath(id))
	if errors.Is(err, os.ErrNotExist) {
		return fileObj{}, errFileNotFound
	}
	if err != nil {
		return fileObj{}, err
	}
	var f fileObj
	if err := json.Unmarshal(data, &f); err != nil {
		return fileObj{}, fmt.Errorf("file %s: %w", id, err)
	}
	return f, nil
}

// owned returns key's file id, or errFileNotFound (also for another key's:
// an id isn't confirmed to anyone else).
func (fs *fileStore) owned(id, keyID string) (fileObj, error) {
	f, err := fs.get(id)
	if err == nil && f.KeyID != keyID {
		return fileObj{}, errFileNotFound
	}
	return f, err
}

// list returns every file (keyID "": all owners), newest first.
func (fs *fileStore) list(keyID string) []fileObj {
	ents, _ := os.ReadDir(fs.dir)
	var out []fileObj
	for _, e := range ents {
		id, ok := strings.CutSuffix(e.Name(), ".json")
		if !ok || !fileIDRe.MatchString(id) {
			continue
		}
		f, err := fs.get(id)
		if err != nil || (keyID != "" && f.KeyID != keyID) {
			continue
		}
		out = append(out, f)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt > out[j].CreatedAt
		}
		return out[i].ID > out[j].ID
	})
	return out
}

// countLocked counts each key's bytes from the metadata, once (fs.mu held).
func (fs *fileStore) countLocked() {
	if fs.used != nil {
		return
	}
	fs.used, fs.reserved = map[string]int64{}, map[string]int64{}
	for _, f := range fs.list("") {
		fs.used[f.KeyID] += f.Bytes
	}
}

// totalBytes is the bytes of every key's files, as counted (countLocked,
// then kept by place and remove).
func (fs *fileStore) totalBytes() int64 {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.countLocked()
	var n int64
	for _, b := range fs.used {
		n += b
	}
	return n
}

// reserve sets n bytes aside for key's files: false (and nothing reserved)
// if its files and reservations would then pass limit (limit < 0: never).
func (fs *fileStore) reserve(keyID string, n, limit int64) bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.countLocked()
	if limit >= 0 && fs.used[keyID]+fs.reserved[keyID]+n > limit {
		return false
	}
	fs.reserved[keyID] += n
	return true
}

// release gives back bytes reserve set aside.
func (fs *fileStore) release(keyID string, n int64) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.countLocked()
	if fs.reserved[keyID] -= n; fs.reserved[keyID] <= 0 {
		delete(fs.reserved, keyID)
	}
}

// over reports whether key's files and reservations take limit or more.
func (fs *fileStore) over(keyID string, limit int64) bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.countLocked()
	return fs.used[keyID]+fs.reserved[keyID] >= limit
}

// add registers the file at tmp (in fs.dir) as a new file of key: moved to
// its id, its metadata written after (a file without metadata is unseen,
// and removed by the janitor).
func (fs *fileStore) add(tmp string, f fileObj) (fileObj, error) {
	return fs.place("file-"+randHex(12), tmp, f)
}

// place registers the file at src as file id of f.KeyID: moved there, then
// its metadata written. Done before (a restart midway), it does what's
// left: errFileNotFound if neither src nor the file exists.
func (fs *fileStore) place(id, src string, f fileObj) (fileObj, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.countLocked()
	if g, err := fs.get(id); err == nil {
		if _, err := os.Stat(fs.path(id)); errors.Is(err, os.ErrNotExist) {
			// Its metadata without its content (before, taken
			// as published): the content is gone.
			if err := os.Remove(fs.metaPath(id)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fileObj{}, err
			}
			if fs.used[g.KeyID] -= g.Bytes; fs.used[g.KeyID] <= 0 {
				delete(fs.used, g.KeyID)
			}
			return fileObj{}, errFileNotFound
		}
		return g, nil
	}
	if err := os.Rename(src, fs.path(id)); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fileObj{}, err
		}
		if _, err := os.Stat(fs.path(id)); err != nil {
			return fileObj{}, errFileNotFound
		}
	}
	st, err := os.Stat(fs.path(id))
	if err != nil {
		return fileObj{}, err
	}
	f.ID, f.Object, f.Status, f.Bytes = id, "file", "processed", st.Size()
	data, _ := json.Marshal(f)
	if err := atomicWriteDurable(fs.metaPath(f.ID), data, 0o600); err != nil && !errors.Is(err, errNotDurable) {
		return fileObj{}, err // its content stays: the next try writes the metadata
	}
	fs.used[f.KeyID] += f.Bytes
	return f, nil
}

// remove deletes a file and its metadata (the metadata first: a file whose
// content is left is cleaned up by the janitor).
func (fs *fileStore) remove(id string) error {
	if !fileIDRe.MatchString(id) {
		return errFileNotFound
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	fs.countLocked()
	f, ferr := fs.get(id)
	if err := os.Remove(fs.metaPath(id)); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errFileNotFound
		}
		return err
	}
	os.Remove(fs.path(id))
	if ferr == nil {
		if fs.used[f.KeyID] -= f.Bytes; fs.used[f.KeyID] <= 0 {
			delete(fs.used, f.KeyID)
		}
	}
	return nil
}

// janitor deletes files older than retention, except those an active batch
// uses (inUse: its input, or a finalizing batch's results), and stray
// contents without metadata older than an hour. The batch manager runs it
// holding its mu, so no batch claims a file it is deleting.
func (fs *fileStore) janitor(now time.Time, retention time.Duration, inUse func(id string) bool) (removed int) {
	ents, _ := os.ReadDir(fs.dir)
	have := map[string]bool{}
	for _, e := range ents {
		have[e.Name()] = true
	}
	for _, e := range ents {
		name := e.Name()
		if id, ok := strings.CutSuffix(name, ".json"); ok && fileIDRe.MatchString(id) {
			f, err := fs.get(id)
			if err != nil {
				continue
			}
			if time.Unix(f.CreatedAt, 0).Add(retention).Before(now) && !inUse(id) {
				if fs.remove(id) == nil {
					removed++
				}
			}
			continue
		}
		// Contents without metadata (an interrupted upload or delete), and
		// temp files: an hour later.
		if fileIDRe.MatchString(name) && (have[name+".json"] || inUse(name)) {
			continue
		}
		if strings.HasPrefix(name, ".upload-") || fileIDRe.MatchString(name) {
			if info, err := e.Info(); err == nil && now.Sub(info.ModTime()) > time.Hour {
				os.Remove(filepath.Join(fs.dir, name))
			}
		}
	}
	return removed
}

// batchesAllowed answers 403 for a key without the Batch API.
func batchesAllowed(w http.ResponseWriter, key *Key) bool {
	if key.Batches {
		return true
	}
	apiError(w, http.StatusForbidden, "permission_error", "batches_not_enabled",
		"This API key can't use the Batch API (/v1/files, /v1/batches). Ask the operator to turn on batches for it.")
	return false
}

// keyAPI admits a Files or Batches API call like a model list: router-wide
// (max_inflight), the key's concurrency and its requests per minute.
func (s *Server) keyAPI(w http.ResponseWriter, r *http.Request, key *Key, cfg *Config) (func(), bool) {
	done, ok := s.admitInflight(w, r, cfg)
	if !ok {
		done()
		return nil, false
	}
	release, ok := s.keys.acquire(key, keyShareLimit(cfg))
	if !ok {
		done()
		apiError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", "Too many concurrent requests for this key.")
		return nil, false
	}
	if ok, wait := s.keys.allowRate(key, time.Now()); !ok {
		release()
		done()
		w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds()+0.999)))
		apiError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded", fmt.Sprintf("Rate limit reached for this key (%d requests per minute).", key.RPM))
		return nil, false
	}
	return func() { release(); done() }, true
}

// handleFiles serves /v1/files and /v1/files/{id}[/content] for key.
func (s *Server) handleFiles(w http.ResponseWriter, r *http.Request, key *Key, cfg *Config) {
	if !batchesAllowed(w, key) {
		return
	}
	done, ok := s.keyAPI(w, r, key, cfg)
	if !ok {
		return
	}
	defer done()
	rest := strings.TrimPrefix(strings.TrimPrefix(r.URL.Path, "/v1/files"), "/")
	id, sub, _ := strings.Cut(rest, "/")
	switch {
	case rest == "" && r.Method == http.MethodPost:
		s.uploadFile(w, r, key, cfg)
	case rest == "" && r.Method == http.MethodGet:
		s.listFiles(w, r, key)
	case id != "" && sub == "" && r.Method == http.MethodGet:
		f, err := s.files.owned(id, key.ID)
		if fileErr(w, err, id) {
			return
		}
		writeJSON(w, http.StatusOK, f.public())
	case id != "" && sub == "content" && r.Method == http.MethodGet:
		s.fileContent(w, key.ID, id)
	case id != "" && sub == "" && r.Method == http.MethodDelete:
		s.deleteFile(w, key.ID, id)
	default:
		apiError(w, http.StatusNotFound, "invalid_request_error", "not_found", fmt.Sprintf("Unknown endpoint %s %s.", r.Method, r.URL.Path))
	}
}

func fileErr(w http.ResponseWriter, err error, id string) bool {
	switch {
	case err == nil:
		return false
	case errors.Is(err, errFileNotFound):
		apiError(w, http.StatusNotFound, "invalid_request_error", "file_not_found", fmt.Sprintf("No file with id %q.", id))
	default:
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", "The file store couldn't be read: "+err.Error())
	}
	return true
}

// diskLow reports whether free space where dir is would be under its floor
// (5% of the disk, at least 1 GB) after need more bytes.
func diskLow(dir string, need int64) bool {
	free, total, ok := diskSpace(dir)
	if !ok {
		return false
	}
	floor := max(total/20, 1<<30)
	return int64(free)-need < int64(floor)
}

// uploadFile stores a multipart upload (purpose "batch") as key's file,
// streamed to disk and bounded by batches.max_file_mb, the key's
// key_storage_mb and the disk's free space.
func (s *Server) uploadFile(w http.ResponseWriter, r *http.Request, key *Key, cfg *Config) {
	lim := cfg.batchLimits()
	maxFile := int64(lim.MaxFileMB) << 20
	if err := s.files.ensure(); err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", err.Error())
		return
	}
	// The room is reserved before a byte is written: the
	// upload's length (its Content-Length, or max_file_mb when not sent),
	// against the key's key_storage_mb and the disk's free space. Two
	// uploads at once can't both fit in the room left for one.
	want := maxFile
	if r.ContentLength > 0 && r.ContentLength < want {
		want = r.ContentLength
	}
	if !s.files.reserve(key.ID, want, int64(lim.KeyStorageMB)<<20) {
		apiError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "storage_limit",
			fmt.Sprintf("This key's files would take more than %d MB (batches.key_storage_mb). Delete some first.", lim.KeyStorageMB))
		return
	}
	defer s.files.release(key.ID, want)
	if diskLow(s.files.dir, want) {
		apiError(w, http.StatusInsufficientStorage, "api_error", "insufficient_storage", "The router's disk is nearly full; files can't be stored now.")
		return
	}
	// Like any request body: bodyIdle between reads and max_upload_seconds
	// in total (before, only the idle limit), so a client
	// trickling a large file can't hold its slots indefinitely.
	until := time.Now().Add(time.Duration(cfg.MaxUploadSecs) * time.Second)
	brc := http.NewResponseController(w)
	if g, ok := r.Body.(guardedBody); ok {
		g.until = until
	}
	r.Body = http.MaxBytesReader(w, struct {
		io.Reader
		io.Closer
	}{&deadlineReader{r: r.Body, rc: brc, d: bodyIdle, until: until}, r.Body}, maxFile+1<<20) // the file plus the form around it
	timedOut := func(err error) bool {
		if !errors.Is(err, os.ErrDeadlineExceeded) {
			return false
		}
		w.Header().Set("Connection", "close") // don't wait for the rest of the body
		msg := fmt.Sprintf("The upload stopped arriving for %s.", bodyIdle)
		if !time.Now().Before(until) {
			msg = fmt.Sprintf("The upload took longer than %ds to arrive (max_upload_seconds).", cfg.MaxUploadSecs)
		}
		apiError(w, http.StatusRequestTimeout, "invalid_request_error", "request_timeout", msg)
		return true
	}
	mr, err := r.MultipartReader()
	if err != nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_upload", "Send the file as multipart/form-data with fields file and purpose.")
		return
	}
	var purpose, filename, tmp string
	var size int64
	defer func() {
		if tmp != "" {
			os.Remove(tmp)
		}
	}()
	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if timedOut(err) {
			return
		}
		if err != nil {
			apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_upload", "The upload couldn't be read: "+err.Error())
			return
		}
		switch part.FormName() {
		case "purpose":
			b, _ := io.ReadAll(io.LimitReader(part, 64))
			purpose = strings.TrimSpace(string(b))
		case "file":
			if tmp != "" {
				apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_upload", "Send one file per upload.")
				return
			}
			filename = part.FileName()
			if _, params, err := mime.ParseMediaType(part.Header.Get("Content-Disposition")); err == nil && params["filename"] != "" {
				filename = params["filename"]
			}
			f, err := os.CreateTemp(s.files.dir, ".upload-*")
			if err != nil {
				apiError(w, http.StatusInternalServerError, "api_error", "storage_error", err.Error())
				return
			}
			tmp = f.Name()
			size, err = io.Copy(f, io.LimitReader(part, maxFile+1))
			cerr := f.Close()
			if err != nil {
				var mbe *http.MaxBytesError
				if errors.As(err, &mbe) {
					size = maxFile + 1
				} else if timedOut(err) {
					return
				} else {
					apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_upload", "The upload couldn't be read: "+err.Error())
					return
				}
			} else if cerr != nil {
				apiError(w, http.StatusInternalServerError, "api_error", "storage_error", cerr.Error())
				return
			}
			if size > maxFile {
				apiError(w, http.StatusRequestEntityTooLarge, "invalid_request_error", "file_too_large",
					fmt.Sprintf("A file can be at most %d MB (batches.max_file_mb).", lim.MaxFileMB))
				return
			}
		default:
			io.Copy(io.Discard, io.LimitReader(part, 1<<20))
		}
	}
	brc.SetReadDeadline(time.Time{})
	switch {
	case tmp == "":
		apiError(w, http.StatusBadRequest, "invalid_request_error", "missing_file", "No file was sent (the multipart field is file).")
		return
	case purpose != "batch":
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_purpose", fmt.Sprintf("purpose must be \"batch\" (the router keeps files for the Batch API only), not %q.", purpose))
		return
	case size > want:
		// More than its Content-Length said: not what was reserved.
		apiError(w, http.StatusBadRequest, "invalid_request_error", "invalid_upload", "The upload was longer than its Content-Length.")
		return
	}
	if len(filename) > 255 || strings.ContainsAny(filename, "/\\\x00\r\n") {
		filename = "upload.jsonl"
	}
	now := time.Now()
	f, err := s.files.add(tmp, fileObj{Bytes: size, CreatedAt: now.Unix(), ExpiresAt: now.Add(retention(cfg)).Unix(),
		Filename: filename, Purpose: "batch", KeyID: key.ID})
	if err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "storage_error", err.Error())
		return
	}
	tmp = ""
	writeJSON(w, http.StatusOK, f.public())
}

func retention(cfg *Config) time.Duration {
	return time.Duration(cfg.batchLimits().RetentionDays) * 24 * time.Hour
}

// listFiles answers GET /v1/files: key's files, newest first (order=asc:
// oldest), optionally of one purpose, after an id, at most limit (10000).
func (s *Server) listFiles(w http.ResponseWriter, r *http.Request, key *Key) {
	q := r.URL.Query()
	limit := 10000
	if v := q.Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = min(n, 10000)
		}
	}
	all := s.files.list(key.ID)
	if q.Get("order") == "asc" {
		for i, j := 0, len(all)-1; i < j; i, j = i+1, j-1 {
			all[i], all[j] = all[j], all[i]
		}
	}
	purpose, after := q.Get("purpose"), q.Get("after")
	data := []fileObj{}
	seen := after == ""
	more := false
	for _, f := range all {
		if !seen {
			seen = f.ID == after
			continue
		}
		if purpose != "" && f.Purpose != purpose {
			continue
		}
		if len(data) == limit {
			more = true
			break
		}
		data = append(data, f.public())
	}
	out := map[string]any{"object": "list", "data": data, "has_more": more}
	if len(data) > 0 {
		out["first_id"], out["last_id"] = data[0].ID, data[len(data)-1].ID
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) fileContent(w http.ResponseWriter, keyID, id string) {
	f, err := s.files.owned(id, keyID)
	if fileErr(w, err, id) {
		return
	}
	src, err := os.Open(s.files.path(f.ID))
	if err != nil {
		fileErr(w, errFileNotFound, id)
		return
	}
	defer src.Close()
	w.Header().Set("Content-Type", "application/jsonl")
	w.Header().Set("Content-Length", strconv.FormatInt(f.Bytes, 10))
	w.WriteHeader(http.StatusOK)
	io.Copy(w, src)
}

func (s *Server) deleteFile(w http.ResponseWriter, keyID, id string) {
	f, err := s.files.owned(id, keyID)
	if fileErr(w, err, id) {
		return
	}
	b, err := s.batches.removeFile(f.ID)
	if b != "" {
		apiError(w, http.StatusConflict, "invalid_request_error", "file_in_use", fmt.Sprintf("File %s is the input of batch %s, which hasn't finished. Cancel the batch first.", f.ID, b))
		return
	}
	if fileErr(w, err, id) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": f.ID, "object": "file", "deleted": true})
}
