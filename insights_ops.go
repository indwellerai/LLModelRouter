package main

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// Advisor rules about keeping the router's own house in order: backups,
// clocks, disk space, and keys that can starve everyone else.

const (
	backupMaxAge     = 7 * 24 * time.Hour
	skewWarn         = 30.0 // seconds
	clockJumpWarn    = time.Minute
	diskLowShare     = 0.10
	diskCritShare    = 0.03
	diskLowBytes     = 5 << 30
	diskFullSoonDays = 14
	keyHogShare      = 0.90
)

func opsRules(in adviceInput) []Insight {
	var out []Insight
	for _, rule := range []func(adviceInput) *Insight{ruleNoBackup, ruleClock, ruleDisk, ruleKeyLimits, ruleStorage, ruleKeysMissing, ruleConfigUnreadable, ruleReplaySkipped, ruleDeprecated} {
		if ins := rule(in); ins != nil {
			out = append(out, *ins)
		}
	}
	return out
}

func ruleNoBackup(in adviceInput) *Insight {
	if len(in.recs) == 0 || (!in.ops.BackupAt.IsZero() && in.now.Sub(in.ops.BackupAt) < backupMaxAge) {
		return nil
	}
	ins := &Insight{ID: "no_backup", Rule: "no_backup", Severity: "info",
		Title:      "No recent backup",
		Suggestion: "Run `gw backup` (it archives config.json and the data directory: keys, usage history, outage log) and schedule it, e.g. a weekly cron entry: 0 3 * * 0 $HOME/.local/bin/gw backup. Copy the archives off the machine now and then."}
	if in.ops.BackupAt.IsZero() {
		ins.Detail = "No backup of the router's config and data has been recorded. Losing the disk would lose every API key (clients would all need new ones), the usage history and the configuration."
	} else {
		age := in.now.Sub(in.ops.BackupAt)
		ins.Detail = fmt.Sprintf("The last backup is %s old. Keys, usage history and configuration changed since then are not in it.", humanDur(age))
		ins.Evidence = []string{"Last backup: " + in.ops.BackupAt.Local().Format("Jan 2 15:04")}
		if in.ops.BackupFile != "" {
			ins.Evidence = append(ins.Evidence, "File: "+in.ops.BackupFile)
		}
	}
	return ins
}

func ruleClock(in adviceInput) *Insight {
	var ev []string
	worst := 0.0
	for _, name := range sortedEngineModels(in.engines) {
		for _, e := range in.engines[name] {
			if e.Snap.ClockSkew != nil && math.Abs(*e.Snap.ClockSkew) >= skewWarn {
				line := fmt.Sprintf("%s's clock is %+.0fs from the router's", hostOf(e.URL), *e.Snap.ClockSkew)
				if !slicesContains(ev, line) {
					ev = append(ev, line)
				}
				worst = max(worst, math.Abs(*e.Snap.ClockSkew))
			}
		}
	}
	jump := in.ops.ClockJump
	if jump.Abs() >= clockJumpWarn {
		ev = append(ev, fmt.Sprintf("The router's clock jumped %+v while it was running (set after it started)", jump))
	}
	if len(ev) == 0 {
		return nil
	}
	ins := &Insight{ID: "clock", Rule: "clock", Severity: "info", Evidence: ev,
		Title:      "Clocks are off",
		Suggestion: "Keep every machine on NTP (timedatectl set-ntp true; check with timedatectl status). On a device without a battery-backed clock, delay services until the time is synced: enable systemd-time-wait-sync and order the router's service (or Docker) after time-sync.target."}
	if worst > 0 {
		ins.Severity = "warn"
		ins.Detail = fmt.Sprintf("A backend's clock differs from the router's by up to %.0f seconds. Times in the backend's logs won't line up with the router's, which makes outages hard to trace, and one of the two clocks is wrong.", worst)
	} else {
		ins.Detail = "The router's clock was changed while it was running, most likely NTP correcting a wrong clock after boot. Usage records and logs written before the correction carry wrong times."
	}
	return ins
}

func sortedEngineModels(m map[string][]engineFacts) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func ruleDisk(in adviceInput) *Insight {
	o := in.ops
	if !o.DiskOK || o.DiskTotal == 0 {
		return nil
	}
	share := float64(o.DiskFree) / float64(o.DiskTotal)
	daysLeft := math.Inf(1)
	if o.GrowthPerDay > 0 {
		daysLeft = float64(o.DiskFree) / o.GrowthPerDay
	}
	low := share < diskLowShare || o.DiskFree < diskLowBytes
	if !low && daysLeft >= diskFullSoonDays {
		return nil
	}
	sev := "warn"
	if share < diskCritShare || daysLeft < 2 {
		sev = "crit"
	}
	ev := []string{fmt.Sprintf("Free: %s of %s (%.0f%%)", humanBytes(int64(o.DiskFree)), humanBytes(int64(o.DiskTotal)), 100*share),
		"Router data: " + humanBytes(o.DataBytes)}
	if o.GrowthPerDay > 0 {
		ev = append(ev, fmt.Sprintf("Router data grows %s/day", humanBytes(int64(o.GrowthPerDay))))
	}
	detail := "The disk holding the router's data is nearly full. When it fills, usage records and logs can't be written and the model servers on the same disk may fail too."
	if !low {
		detail = fmt.Sprintf("At the current rate the router's data fills the remaining space in about %.0f days.", daysLeft)
	}
	sug := "Free space on the disk (Docker images and old model files are the usual suspects: docker system df)."
	if len(in.bodyKeys) > 0 {
		sug += fmt.Sprintf(" Request logging is on for %s and is usually what grows fastest: turn it off when done, or lower request_log_days (now %d).", strings.Join(in.bodyKeys, ", "), max(in.logDays, 1))
	}
	sug += " Old monthly usage files (data/usage) can be archived elsewhere; the router only needs them for history."
	return &Insight{ID: "disk", Rule: "disk", Severity: sev, Evidence: ev, Title: "Disk space is running out", Detail: detail, Suggestion: sug}
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %cB", float64(n)/float64(div), "KMGTPE"[exp])
}

// ruleKeyLimits: one key uses nearly all the tokens and has no limits, so
// a runaway agent behind it can starve every other client.
func ruleKeyLimits(in adviceInput) *Insight {
	tokens := map[string]int64{}
	var total int64
	for _, r := range in.recs {
		if r.KeyID == "" || r.KeyID == "playground" {
			continue
		}
		tokens[r.KeyID] += r.TotalTokens
		total += r.TotalTokens
	}
	if len(tokens) < 2 || total == 0 {
		return nil
	}
	for _, k := range in.keys {
		share := float64(tokens[k.ID]) / float64(total)
		if share <= keyHogShare || k.DailyTokens > 0 || k.MonthlyTokens > 0 || k.RPM > 0 || k.MaxConcurrent > 0 {
			continue
		}
		return &Insight{ID: "key_limits:" + k.ID, Rule: "key_limits", Severity: "info", User: k.Name, Link: "#/keys",
			Title:      "One key without limits uses nearly everything",
			Detail:     fmt.Sprintf("%s used %.0f%% of all tokens in 24h and has no limits. If its client loops or fans out, it takes every slot and the other %d key%s wait or time out.", k.Name, 100*share, len(tokens)-1, plural(len(tokens)-1)),
			Suggestion: "Give it a max_concurrent (leave a slot or two for others) and/or an rpm or daily token limit in Keys → edit. Limits only bite when it misbehaves.",
			Evidence:   []string{fmt.Sprintf("%s of %s tokens", humanInt(tokens[k.ID]), humanInt(total))}}
	}
	return nil
}

// ruleKeysMissing: keys.json disappeared while the router runs.
func ruleKeysMissing(in adviceInput) *Insight {
	if !in.ops.Storage.KeysMissing {
		return nil
	}
	return &Insight{ID: "keys_missing", Rule: "keys_missing", Severity: "crit",
		Title:      "The API key file is missing",
		Detail:     "data/keys.json has disappeared. The keys loaded before keep working, so clients aren't locked out, but a restart now would start with no keys at all.",
		Suggestion: "Restore keys.json from a backup (gw backup keeps one), or create or revoke any key in the Keys page, which writes the current keys back to disk."}
}

// ruleReplaySkipped: rows of a usage file the start couldn't read: their usage is in no total or quota.
func ruleReplaySkipped(in adviceInput) *Insight {
	skipped := in.ops.Storage.ReplaySkipped
	if len(skipped) == 0 {
		return nil
	}
	var rows int64
	var files []string
	for f, n := range skipped {
		files = append(files, f)
		rows += n
	}
	sort.Strings(files)
	return &Insight{ID: "replay_skipped", Rule: "replay_skipped", Severity: "warn",
		Title:      "Some usage records couldn't be read",
		Detail:     fmt.Sprintf("%d row(s) in %s couldn't be read at the last start (cut off by a crash, or damaged). Their usage isn't in the totals or in any key's quota, so keys near their limit may have more left than they really do.", rows, strings.Join(files, ", ")),
		Suggestion: "The rows are still in the file (the router never rewrites it). One cut-off line after a crash is expected; more than that, restore the file from a backup (gw backup keeps one) or repair the lines, then restart."}
}

// ruleDeprecated: a setting that still loads but does nothing (before, only the load's log line said so): someone reading the
// config may expect it to apply. Info, so it raises no advice alert.
func ruleDeprecated(in adviceInput) *Insight {
	if in.withheldText == "" {
		return nil
	}
	return &Insight{ID: "deprecated_setting:withheld_text", Rule: "deprecated_setting", Severity: "info",
		Title:      "withheld_text does nothing",
		Detail:     fmt.Sprintf("The config sets withheld_text (%q), which has no effect. The router filters complete backend keys without trimming partial matches from streams. Older configurations still load.", in.withheldText),
		Suggestion: "Remove withheld_text from config.json; nothing else changes, and the router picks the edit up within 2 seconds."}
}

// ruleConfigUnreadable: config.json can't be found or read while the router
// runs.
func ruleConfigUnreadable(in adviceInput) *Insight {
	if !in.ops.Storage.ConfigUnreadable {
		return nil
	}
	return &Insight{ID: "config_unreadable", Rule: "config_unreadable", Severity: "crit",
		Title:      "The config file can't be read",
		Detail:     "config.json is missing or unreadable (deleted, its volume unmounted, or its permissions changed). The router keeps running the config it loaded, but a restart now would fail to start.",
		Suggestion: "Restore config.json (gw backup keeps one) or fix its mount or permissions; the router picks it up again within 2 seconds."}
}

// ruleStorage: usage records or request logs failed to reach disk since the
// router started. Totals on screen stay right until a restart, which then
// rebuilds them from the files without the lost records.
func ruleStorage(in adviceInput) *Insight {
	h := in.ops.Storage
	lg := h.Ledger
	if h.Dropped == 0 && h.WriteErrors == 0 && h.BodyDropped == 0 && h.OutagesDropped == 0 && h.OutagesWriteErrors == 0 && h.OwnersErrors == 0 && h.DirSyncErrors == 0 && h.HistoryErrors == 0 &&
		!lg.Failing && !lg.RecoveryPending && !lg.SettleFailing && lg.CorruptLines == 0 {
		return nil
	}
	var ev []string
	if lg.Failing || lg.RecoveryPending {
		ev = append(ev, "data/ledger.jsonl can't be written (or a recovery from the last run is pending): models with a price are refused until it can; retried every few seconds. "+lg.LastError)
	}
	if lg.SettleFailing {
		ev = append(ev, fmt.Sprintf("the usage files aren't taking priced requests' records (%d waiting, the oldest %.0fs): models with a price are refused until they do. %s", lg.SettlePending, lg.SettleOldestSecs, lg.LastError))
	}
	if lg.CorruptLines > 0 {
		ev = append(ev, fmt.Sprintf("%d unreadable lines in the priced-work ledger at start: the file was kept as data/ledger-corrupt-*.jsonl", lg.CorruptLines))
	}
	if h.WriteErrors > 0 {
		ev = append(ev, fmt.Sprintf("%d failed writes to data/usage", h.WriteErrors))
	}
	if h.Dropped > 0 {
		ev = append(ev, fmt.Sprintf("%d usage records dropped", h.Dropped))
	}
	if h.BodyDropped > 0 {
		ev = append(ev, fmt.Sprintf("%d request-log entries dropped", h.BodyDropped))
	}
	if h.OutagesDropped > 0 {
		ev = append(ev, fmt.Sprintf("%d outage records dropped", h.OutagesDropped))
	}
	if h.OutagesWriteErrors > 0 {
		ev = append(ev, fmt.Sprintf("%d failed writes to data/outages.jsonl", h.OutagesWriteErrors))
	}
	if h.DirSyncErrors > 0 {
		ev = append(ev, fmt.Sprintf("%d saves (config, keys, sessions, owners) whose directory couldn't be synced: the files are written, but a power loss could undo them", h.DirSyncErrors))
	}
	if h.DirSyncsOwed > 0 {
		ev = append(ev, fmt.Sprintf("%d data directories still need a sync that works (retried every 30s): until then, their latest changes (a revoked key, a sign-out) could be undone by a power loss", h.DirSyncsOwed))
	}
	if h.HistoryErrors > 0 {
		ev = append(ev, fmt.Sprintf("%d old config versions in data/config-history that couldn't be pruned: they keep old credentials longer than the 20 versions kept", h.HistoryErrors))
	}
	if h.OwnersErrors > 0 {
		ev = append(ev, fmt.Sprintf("%d problems with data/state-owners.json or data/state-owners.turns (which key owns which stored response, and conversation sizes): an unreadable file is set aside, ids it held are unknown, and failed turn journal writes refuse conversation turns", h.OwnersErrors))
	}
	if h.LastError != "" {
		ev = append(ev, "Last error: "+h.LastError)
	}
	sev := "warn"
	if h.WriteErrors > 0 || lg.Failing || lg.RecoveryPending {
		sev = "crit"
	}
	return &Insight{ID: "storage_errors", Rule: "storage_errors", Severity: sev, Evidence: ev,
		Title:      "Usage records aren't all reaching disk",
		Detail:     "Since the router started, some usage records or request logs could not be written. The numbers on screen still include them, but after a restart the usage history (and token quotas) will be missing them.",
		Suggestion: "Check free disk space and the permissions of the data directory; the router log has the exact errors."}
}
