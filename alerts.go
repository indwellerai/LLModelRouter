package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Alerts post to a webhook when a backend goes down or recovers and when a
// key hits its token quota. Formats: json (generic), ntfy, slack, discord,
// telegram.

type AlertsConfig struct {
	Format        string   `json:"format,omitempty"`         // json (default), ntfy, slack, discord, telegram
	URL           string   `json:"url,omitempty"`            // webhook URL (not used for telegram)
	TelegramToken string   `json:"telegram_token,omitempty"` // bot token; "env:NAME" allowed
	TelegramChat  string   `json:"telegram_chat,omitempty"`  // chat id
	Events        []string `json:"events,omitempty"`         // default: all
}

// alertEvents are the valid event names; "advice" is opt-in (not part of the
// default "all" when events is empty).
var alertEvents = []string{"backend_down", "backend_up", "quota_reached", "advice", "key_ip_refused"}

func slicesContains(s []string, v string) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

var downAlertAfter = 15 * time.Second // ignore blips shorter than this (a var for tests)

func validateAlerts(a *AlertsConfig) error {
	if a == nil {
		return nil
	}
	switch a.Format {
	case "", "json", "ntfy", "slack", "discord":
		if a.URL == "" {
			return fmt.Errorf("alerts: url is required")
		}
		if !strings.HasPrefix(a.URL, "env:") {
			if err := checkURL(a.URL); err != nil {
				return fmt.Errorf("alerts: %w", err)
			}
		}
	case "telegram":
		if a.TelegramToken == "" || a.TelegramChat == "" {
			return fmt.Errorf("alerts: telegram needs telegram_token and telegram_chat")
		}
	default:
		return fmt.Errorf("alerts: format must be json, ntfy, slack, discord or telegram")
	}
	for _, e := range a.Events {
		ok := false
		for _, k := range alertEvents {
			ok = ok || e == k
		}
		if !ok {
			return fmt.Errorf("alerts: unknown event %q", e)
		}
	}
	return nil
}

type alerter struct {
	mu   sync.Mutex
	sent map[string]time.Time // dedupe key -> last sent

	queue chan alertJob // waiting to be sent; workers start with the first alert
	start sync.Once
	// What became of alerts, by event, for llmodelrouter_alerts_total.
	counts map[string]*[3]int64 // event -> sent, failed, dropped (under mu)
}

type alertJob struct {
	cfg                   AlertsConfig
	event, title, message string
	onFail                func() // after the last try failed (nil = nothing to undo)
}

// Alert delivery: a queue of alertQueue, alertWorkers senders, alertTries
// tries each with a growing, jittered pause. A burst (several backends down
// at once) waits in the queue instead of being dropped; a full queue drops,
// and then nothing is recorded as sent, so the caller can try again.
const (
	alertQueue   = 64
	alertWorkers = 4
	alertTries   = 3
)

// alertRetryHold is how long a key whose alert couldn't be delivered waits
// before it may be sent again: a dead webhook isn't hammered every check.
var (
	alertRetryHold = 5 * time.Minute
	alertBackoff   = 2 * time.Second // the first pause; then 4x (a var for tests)
)

func (a *alerter) count(event string, result int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.counts == nil {
		a.counts = map[string]*[3]int64{}
	}
	if a.counts[event] == nil {
		a.counts[event] = &[3]int64{}
	}
	a.counts[event][result]++
}

const (
	alertSent = iota
	alertFailed
	alertDropped
)

// alertMemory is how long a dedupe entry is kept: longer than any dedupe
// window used (the longest is a day), so dropping it changes nothing.
const alertMemory = 7 * 24 * time.Hour

// prune forgets dedupe entries older than alertMemory (daily keys such as
// quota:<key>:<day> would otherwise pile up for as long as the router runs).
func (a *alerter) prune(now time.Time) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for k, t := range a.sent {
		if now.Sub(t) > alertMemory {
			delete(a.sent, k)
		}
	}
}

// alert queues an alert and reports whether it was queued (or isn't wanted:
// no alerts configured, event not selected, or a repeat within the dedupe
// window). false means it was dropped (queue full, shutting down): nothing
// is recorded, so the caller may try again later. onFail runs if every try
// to deliver it fails.
func (s *Server) alert(event, title, message, dedupe string, window time.Duration, onFail ...func()) bool {
	cfg := s.cfg.Load().Alerts
	if cfg == nil {
		return true
	}
	if len(cfg.Events) > 0 || event == "advice" {
		if !slicesContains(cfg.Events, event) {
			return true
		}
	}
	al := &s.alerts
	al.start.Do(func() {
		al.queue = make(chan alertJob, alertQueue)
		for range alertWorkers {
			s.bgWork.goBG(s.alertWorker)
		}
	})
	al.mu.Lock()
	if dedupe != "" && window > 0 {
		if al.sent == nil {
			al.sent = map[string]time.Time{}
		}
		if last, ok := al.sent[dedupe]; ok && time.Since(last) < window {
			al.mu.Unlock()
			return true
		}
	}
	j := alertJob{cfg: *cfg, event: event, title: title, message: message}
	var undo []func()
	if dedupe != "" && window > 0 {
		undo = append(undo, func() {
			// Not delivered: allowed again after alertRetryHold.
			al.mu.Lock()
			al.sent[dedupe] = time.Now().Add(alertRetryHold - window)
			al.mu.Unlock()
		})
	}
	undo = append(undo, onFail...)
	if len(undo) > 0 {
		j.onFail = func() {
			for _, f := range undo {
				f()
			}
		}
	}
	select {
	case al.queue <- j:
		if dedupe != "" && window > 0 {
			al.sent[dedupe] = time.Now()
		}
		al.mu.Unlock()
		return true
	default:
		al.mu.Unlock()
		al.count(event, alertDropped)
		log.Printf("alert %s dropped: %d alerts already waiting", event, alertQueue)
		return false
	}
}

// alertWorker delivers queued alerts until shutdown, retrying each a few
// times with a growing pause (jittered, so several routers or alerts don't
// retry in step).
func (s *Server) alertWorker() {
	ctx := s.bg
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		var j alertJob
		select {
		case <-ctx.Done():
			return
		case j = <-s.alerts.queue:
		}
		var err error
		pause := alertBackoff
		for try := 1; try <= alertTries; try++ {
			if err = s.sendAlert(&j.cfg, j.event, j.title, j.message); err == nil {
				break
			}
			if try == alertTries {
				break
			}
			jitter := time.Duration(rand.Int64N(int64(pause)/2+1)) - pause/4 // ±25%
			select {
			case <-ctx.Done():
				return
			case <-time.After(pause + jitter):
			}
			pause *= 4
		}
		if err == nil {
			s.alerts.count(j.event, alertSent)
			continue
		}
		s.alerts.count(j.event, alertFailed)
		log.Printf("alert %s failed after %d tries: %v", j.event, alertTries, err)
		if j.onFail != nil {
			j.onFail()
		}
	}
}

func (s *Server) sendAlert(a *AlertsConfig, event, title, message string) error {
	url, ctype := secret(a.URL), "application/json"
	var body []byte
	headers := map[string]string{}
	text := title + "\n" + message
	switch a.Format {
	case "ntfy":
		body, ctype = []byte(message), "text/plain; charset=utf-8"
		headers["Title"] = title
		headers["Tags"] = map[string]string{"backend_down": "rotating_light", "backend_up": "white_check_mark", "quota_reached": "warning", "advice": "bulb", "key_ip_refused": "lock"}[event]
	case "slack":
		body, _ = json.Marshal(map[string]string{"text": "*" + title + "*\n" + message})
	case "discord":
		body, _ = json.Marshal(map[string]string{"content": "**" + title + "**\n" + message})
	case "telegram":
		url = "https://api.telegram.org/bot" + secret(a.TelegramToken) + "/sendMessage"
		body, _ = json.Marshal(map[string]string{"chat_id": secret(a.TelegramChat), "text": text})
	default:
		body, _ = json.Marshal(map[string]any{"event": event, "title": title, "message": message, "time": time.Now().UTC(), "source": "llmodelrouter"})
	}
	ctx, cancel := context.WithTimeout(s.bg, 8*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return errors.New(safeErr(err, secret(a.URL), secret(a.TelegramToken)))
	}
	req.Header.Set("Content-Type", ctype)
	for k, v := range headers {
		if v != "" {
			req.Header.Set(k, v)
		}
	}
	resp, err := s.client.Do(req)
	if err != nil {
		// Transport errors quote the URL, which carries the webhook or bot token.
		return errors.New(safeErr(err, secret(a.URL), secret(a.TelegramToken)))
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("webhook answered HTTP %d", resp.StatusCode)
	}
	return nil
}

// handleAlertTest sends a test alert with the saved (or posted) settings.
func (s *Server) handleAlertTest(w http.ResponseWriter, r *http.Request) {
	noteAction(r, "alerts.test", "alerts")
	cfg := s.cfg.Load().Alerts
	if cfg == nil {
		apiError(w, http.StatusBadRequest, "invalid_request_error", "alerts_not_configured", "Save an alert destination first.")
		return
	}
	if err := s.sendAlert(cfg, "test", "LLModelRouter test alert", "Alerts are working. You'll hear from me when a backend goes down or comes back, or a key hits its quota."); err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"ok": false, "error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}
