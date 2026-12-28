package main

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"
)

// Config history: every save from the admin UI first copies the current
// config.json to data/config-history/, keeping the last 20 versions.

const historyKeep = 20

// historyRemove deletes a pruned version (a variable for tests).
var historyRemove = os.Remove

var historyName = regexp.MustCompile(`^config-\d{8}-\d{6}(-\d+)?\.json$`)

func (s *Server) historyDir() string { return filepath.Join(s.cfg.Load().DataDir, "config-history") }

// snapshotConfig copies the current config file into the history directory.
func (s *Server) snapshotConfig() error {
	data, err := os.ReadFile(s.cfgPath)
	if err != nil {
		return err
	}
	dir := s.historyDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	base := "config-" + time.Now().Format("20060102-150405")
	name := base + ".json"
	for i := 2; ; i++ { // two saves in the same second
		_, err := os.Stat(filepath.Join(dir, name))
		if os.IsNotExist(err) {
			break
		}
		if err != nil {
			return fmt.Errorf("config history: %w", err)
		}
		if i > 1000 {
			return fmt.Errorf("config history: too many versions saved within one second")
		}
		name = fmt.Sprintf("%s-%d.json", base, i)
	}
	// Written and synced like config.json itself: a version the router says
	// it saved is still there after a power loss.
	if err := atomicWriteDurable(filepath.Join(dir, name), data, 0o600); err != nil {
		if !errors.Is(err, errNotDurable) {
			return err
		}
		s.historyErrs.Add(1) // in place, its directory sync owed (retried)
	}
	// The version is saved; old ones that can't be pruned (they hold old
	// credentials too) are reported, not hidden, and tried again next save.
	entries, err := s.historyList()
	if err != nil {
		s.historyErrs.Add(1)
		log.Printf("config history: can't list versions to prune: %v", err)
		return nil
	}
	for i := historyKeep; i < len(entries); i++ {
		if err := historyRemove(filepath.Join(dir, entries[i].ID)); err != nil && !os.IsNotExist(err) {
			s.historyErrs.Add(1)
			log.Printf("config history: can't remove old version %s: %v", entries[i].ID, err)
		}
	}
	return nil
}

type historyEntry struct {
	ID      string    `json:"id"`
	Time    time.Time `json:"time"`
	Models  []string  `json:"models"`
	Added   []string  `json:"added"`   // in current config, not in this version
	Removed []string  `json:"removed"` // in this version, not in current config
	Valid   bool      `json:"valid"`
}

// historyList returns versions newest first, with a model diff against the current config.
func (s *Server) historyList() ([]historyEntry, error) {
	files, err := os.ReadDir(s.historyDir())
	if err != nil {
		if os.IsNotExist(err) {
			return []historyEntry{}, nil
		}
		return nil, err
	}
	current := map[string]bool{}
	for _, m := range s.cfg.Load().Models {
		current[m.Name] = true
	}
	out := []historyEntry{}
	for _, f := range files {
		if f.IsDir() || !historyName.MatchString(f.Name()) {
			continue
		}
		e := historyEntry{ID: f.Name(), Models: []string{}, Added: []string{}, Removed: []string{}}
		if t, err := time.ParseInLocation("20060102-150405", strings.TrimPrefix(f.Name(), "config-")[:15], time.Local); err == nil {
			e.Time = t
		}
		if data, err := os.ReadFile(filepath.Join(s.historyDir(), f.Name())); err == nil {
			if c, err := parseConfig(data); err == nil {
				e.Valid = true
				had := map[string]bool{}
				for _, m := range c.Models {
					e.Models = append(e.Models, m.Name)
					had[m.Name] = true
					if !current[m.Name] {
						e.Removed = append(e.Removed, m.Name)
					}
				}
				for name := range current {
					if !had[name] {
						e.Added = append(e.Added, name)
					}
				}
				sort.Strings(e.Added)
			}
		}
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		ti, tj := out[i].ID[:22], out[j].ID[:22] // "config-YYYYMMDD-HHMMSS"
		if ti != tj {
			return ti > tj
		}
		return historySeq(out[i].ID) > historySeq(out[j].ID)
	})
	return out, nil
}

// historySeq is the same-second counter: config-...-150405.json is 1, -2.json is 2.
func historySeq(id string) int {
	rest := strings.TrimSuffix(id[22:], ".json")
	if rest == "" {
		return 1
	}
	n := 0
	fmt.Sscanf(rest, "-%d", &n)
	return n
}

func (s *Server) handleHistoryList(w http.ResponseWriter, r *http.Request) {
	list, err := s.historyList()
	if err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "history_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"versions": list, "keep": historyKeep})
}

func (s *Server) readHistory(id string) (*Config, error) {
	if !historyName.MatchString(id) {
		return nil, fmt.Errorf("no such version")
	}
	data, err := os.ReadFile(filepath.Join(s.historyDir(), id))
	if err != nil {
		return nil, fmt.Errorf("no such version")
	}
	return parseConfig(data)
}

// handleHistoryGet returns one version with secrets masked.
func (s *Server) handleHistoryGet(w http.ResponseWriter, r *http.Request) {
	c, err := s.readHistory(r.PathValue("id"))
	if err != nil {
		apiError(w, http.StatusNotFound, "invalid_request_error", "version_not_found", err.Error())
		return
	}
	if c.AdminKey != "" && !strings.HasPrefix(c.AdminKey, "env:") {
		c.AdminKey = savedKey
	}
	if c.MetricsKey != "" && !strings.HasPrefix(c.MetricsKey, "env:") {
		c.MetricsKey = savedKey
	}
	if c.ViewerKey != "" && !strings.HasPrefix(c.ViewerKey, "env:") {
		c.ViewerKey = savedKey
	}
	for i := range c.Models {
		for j := range c.Models[i].Backends {
			if b := &c.Models[i].Backends[j]; b.APIKey != "" && !strings.HasPrefix(b.APIKey, "env:") {
				b.APIKey = savedKey
			}
		}
	}
	if a := c.Alerts; a != nil {
		if a.URL != "" && !strings.HasPrefix(a.URL, "env:") {
			a.URL = savedKey
		}
		if a.TelegramToken != "" && !strings.HasPrefix(a.TelegramToken, "env:") {
			a.TelegramToken = savedKey
		}
	}
	writeJSON(w, http.StatusOK, c)
}

// handleHistoryRestore brings back a version's models and settings. The
// current admin key, listen address and data directory are kept so a restore
// can never lock you out.
func (s *Server) handleHistoryRestore(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ID string `json:"id"`
	}
	noteAction(r, "config.restore", "config.json")
	if !decodeBody(w, r, &in) {
		return
	}
	setActionDetail(r, "version", in.ID)
	old, err := s.readHistory(in.ID)
	if err != nil {
		apiError(w, http.StatusNotFound, "invalid_request_error", "version_not_found", err.Error())
		return
	}
	configMu.Lock()
	defer configMu.Unlock()
	cur, base, err := readRawConfigTag(s.cfgPath)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "config_read_failed", err.Error())
		return
	}
	if s.staleConfig(w, r, base) {
		return
	}
	old.AdminKey, old.MetricsKey, old.ViewerKey, old.Listen, old.DataDir = cur.AdminKey, cur.MetricsKey, cur.ViewerKey, cur.Listen, cur.DataDir
	// A restored version's env references are held to the same rules as an
	// edit's: each may go only where it is bound (envBindings, which keep
	// the servers older versions used), and a variable that now holds the
	// admin key goes nowhere.
	if !s.adminConfigOK(w, old) {
		return
	}
	if err := s.snapshotConfig(); err != nil {
		apiError(w, http.StatusInternalServerError, "api_error", "snapshot_failed", err.Error())
		return
	}
	for k, v := range configChanges(cur, old) {
		setActionDetail(r, k, v)
	}
	if ok, saveErr := s.applyConfig(w, old, base); ok {
		s.writeConfig(w, saveErr)
	}
}
