package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

// envBindings records where each "env:NAME" secret has been used: the
// server origins a backend key went to, and alerts. Every config the router
// loads adds to it (an operator's edit is how a name gets a destination);
// nothing is ever taken out, so removing a backend through the admin API
// doesn't free its key for another server. The admin API may only reuse a
// name with what it is bound to (envRefAllowed). Kept in data_dir, names and
// origins only, never values.
type envBindings struct {
	mu     sync.Mutex
	path   string
	broken bool // the file couldn't be read: nothing is allowed until it can be
	names  map[string]*envBinding
}

type envBinding struct {
	Origins []string `json:"origins,omitempty"`
	Alerts  bool     `json:"alerts,omitempty"`
}

const envBindingsFile = "env_bindings.json"

// openEnvBindings loads the bindings kept in dir (none yet: a fresh start,
// filled by the config being loaded).
func openEnvBindings(dir string) *envBindings {
	e := &envBindings{path: filepath.Join(dir, envBindingsFile), names: map[string]*envBinding{}}
	data, err := os.ReadFile(e.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		e.broken = true
		log.Printf("env bindings: can't read %s (%v): env: secrets can't be set through the admin API until it can", e.path, err)
	default:
		if err := json.Unmarshal(data, &e.names); err != nil || e.names == nil {
			e.names = map[string]*envBinding{}
			e.broken = true
			log.Printf("env bindings: %s isn't valid (%v): env: secrets can't be set through the admin API until it is fixed or removed", e.path, err)
		}
	}
	return e
}

// learn binds the env references of c, a config as written (not resolved),
// to their destinations, and saves the bindings if any is new.
func (e *envBindings) learn(c *Config) {
	if e == nil || c == nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	changed := false
	bind := func(name string) *envBinding {
		b := e.names[name]
		if b == nil {
			b = &envBinding{}
			e.names[name] = b
			changed = true
		}
		return b
	}
	for _, m := range c.Models {
		for _, b := range m.Backends {
			name, ok := envRef(b.APIKey)
			if !ok {
				continue
			}
			o := originOf(b.URL)
			if o == "" {
				continue
			}
			if eb := bind(name); !slices.Contains(eb.Origins, o) {
				eb.Origins = append(eb.Origins, o)
				changed = true
			}
		}
	}
	if a := c.Alerts; a != nil {
		for _, v := range []string{a.URL, a.TelegramToken, a.TelegramChat} {
			if name, ok := envRef(v); ok {
				if eb := bind(name); !eb.Alerts {
					eb.Alerts = true
					changed = true
				}
			}
		}
	}
	if !changed || e.broken {
		return // a file that couldn't be read isn't overwritten: what it held would be lost
	}
	data, _ := json.MarshalIndent(e.names, "", "  ")
	if err := atomicWrite(e.path, data, 0o600); err != nil {
		log.Printf("env bindings: can't save %s: %v (kept in memory)", e.path, err)
	}
}

// rawConfig is data parsed as written (env: references unresolved), or nil.
func rawConfig(data []byte) *Config {
	c, err := parseConfig(data)
	if err != nil {
		return nil
	}
	return c
}

// allowed reports whether name is bound to url's origin (a backend key), or
// to alerts (url "").
func (e *envBindings) allowed(name, url string) bool {
	if e == nil {
		return false
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.broken {
		return false
	}
	b := e.names[name]
	if b == nil {
		return false
	}
	if url == "" {
		return b.Alerts
	}
	o := originOf(url)
	return o != "" && slices.Contains(b.Origins, o)
}
