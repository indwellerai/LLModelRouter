package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"llmodelrouter/internal/rawjson"
)

// Config is loaded from config.json. Secret fields accept "env:NAME" to read
// the value from an environment variable instead of the file.
type Config struct {
	Listen     string `json:"listen,omitempty"`
	DataDir    string `json:"data_dir,omitempty"`
	AdminKey   string `json:"admin_key,omitempty"`
	MetricsKey string `json:"metrics_key,omitempty"` // opens GET /metrics only (Prometheus); file-only like admin_key
	// ViewerKey signs in to the dashboard read-only: every page, nothing
	// changed, no logged bodies, no Playground. File-only like admin_key
	ViewerKey         string        `json:"viewer_key,omitempty"`
	CooldownSeconds   int           `json:"cooldown_seconds,omitempty"`
	MaxBodyMB         int           `json:"max_body_mb,omitempty"`
	Alerts            *AlertsConfig `json:"alerts,omitempty"`
	RequestLogDays    int           `json:"request_log_days,omitempty"`        // retention for logged bodies (default 7)
	StreamIdleSecs    int           `json:"stream_idle_seconds,omitempty"`     // abort a stream after this long without data (default 300)
	HeaderSecs        int           `json:"response_header_seconds,omitempty"` // give up when a backend hasn't started answering (default 600)
	ExtraEndpoints    []string      `json:"extra_endpoints,omitempty"`         // more POST paths below /v1 to forward, e.g. "/tokenize"
	QueueSecs         int           `json:"queue_seconds,omitempty"`           // wait this long for a backend under max_concurrent (default 30)
	MaxBusySecs       int           `json:"max_busy_seconds,omitempty"`        // longest Retry-After from a 429 that is honoured (default 600)
	MaxAttempts       int           `json:"max_attempts,omitempty"`            // upstream tries per request, failover included (default 3)
	TrustedProxies    []string      `json:"trusted_proxies,omitempty"`         // reverse proxies whose X-Forwarded-For is believed (CIDR or IP)
	MaxInflight       int           `json:"max_inflight,omitempty"`            // requests proxied at once, router-wide (default 256)
	ShadowMaxInflight int           `json:"shadow_max_inflight,omitempty"`     // shadow requests at once (default 2): more are dropped, never queued
	// Batches are the Batch API's limits (batches.go). Keys
	// use it only with their own batches setting.
	Batches              *BatchesConfig `json:"batches,omitempty"`
	MaxConnections       int            `json:"max_connections,omitempty"`        // client connections open at once, idle keep-alives included (default 1024; restart to change)
	MaxBufferedMB        int            `json:"max_buffered_mb,omitempty"`        // request and response bodies held in memory at once (default 512)
	MaxResponseMB        int            `json:"max_response_mb,omitempty"`        // largest non-streamed answer relayed (default 64)
	MaxUploadSecs        int            `json:"max_upload_seconds,omitempty"`     // a request body must arrive within this long in total (default 300)
	KeyShare             float64        `json:"key_share,omitempty"`              // share of max_inflight one key without max_concurrent may hold (default 0.75)
	ErrorDetail          string         `json:"error_detail,omitempty"`           // backend error text kept in records: "class" (default) or "summary"
	ModerationModel      string         `json:"moderation_model,omitempty"`       // model for /v1/moderations requests that name none
	MaxGenerationSecs    int            `json:"max_generation_seconds,omitempty"` // end an answer still running after this long, even while it streams (0 = no limit)
	MaxRequestSecs       int            `json:"max_request_seconds,omitempty"`    // end a request still running after this long, queueing and failovers included (0 = no limit)
	UsageRetentionMonths int            `json:"usage_retention_months,omitempty"` // delete monthly usage files older than this (0 = keep them all)
	LogFormat            string         `json:"log_format,omitempty"`             // per-request log line on stderr: "text" (default) or "json"
	StrictState          *bool          `json:"strict_state,omitempty"`           // refuse stored-state references (previous_response_id, conversation, item_reference) the router didn't see this key create (default true; see strictState)
	WithheldText         string         `json:"withheld_text,omitempty"`          // deprecated, no effect (nothing is cut from a stream's text any more): "trim" or "error" still load
	MediaURLs            string         `json:"media_urls,omitempty"`             // image/file links clients may send: "public" (default: not to loopback, private, link-local or local names), "any", or "none" (inline data only)
	MediaURLHosts        []string       `json:"media_url_hosts,omitempty"`        // when set, media links must name one of these hosts (or a name under one), on top of media_urls
	ReadyRoutes          []string       `json:"ready_routes,omitempty"`           // models that must each have a usable backend for /ready to pass (empty: any one)
	RequireLimits        *bool          `json:"require_limits,omitempty"`         // refuse a config without max_concurrent on every backend, max_generation_seconds and max_request_seconds (default true; false for a single-user setup)
	MaxQueuePerServer    int            `json:"max_queue_per_server,omitempty"`   // requests waiting for one full server at once (default 64)
	MaxBatchInputs       *int           `json:"max_batch_inputs,omitempty"`       // most inputs one embeddings, moderations, rerank or score request may send (default 2048; 0: no limit); a model's own overrides it
	TLSCert              string         `json:"tls_cert,omitempty"`               // PEM certificate (chain) file: serve HTTPS instead of HTTP
	TLSKey               string         `json:"tls_key,omitempty"`                // PEM private key file for tls_cert
	Models               []ModelConfig  `json:"models"`
	// Machines are the computers behind self-hosted backends, with what
	// each costs an hour, for the Costs page.
	Machines []Machine `json:"machines,omitempty"`
	// Accounting: "soft" (default) reports usage history found unreadable
	// at a start; "strict" also refuses priced models and keys with token
	// quotas until an admin acknowledges it (integrity.go).
	Accounting string `json:"accounting,omitempty"`

	trusted []netip.Prefix // parsed TrustedProxies
}

// ModelConfig maps a public model name to one or more backends. A name ending
// in "*" is a prefix route: "local/*" matches "local/qwen3" and forwards
// "qwen3" upstream (unless the backend pins its own model name).
type ModelConfig struct {
	Name      string                     `json:"name"`
	Backends  []BackendConfig            `json:"backends"`
	Defaults  map[string]json.RawMessage `json:"defaults,omitempty"`  // used when the client omits a field
	Overrides map[string]json.RawMessage `json:"overrides,omitempty"` // always applied; null removes a field
	Fallbacks []string                   `json:"fallbacks,omitempty"` // other models to try when every backend fails
	Pricing   *Pricing                   `json:"pricing,omitempty"`   // USD per 1M tokens, for cost tracking
	// ReferencePricing is what a comparable cloud model charges, USD per 1M
	// tokens: what this model's traffic would have cost there, for the
	// Costs page's savings. It charges nothing.
	ReferencePricing *Pricing `json:"reference_pricing,omitempty"`
	// ReferenceModel names a configured, priced model whose pricing is this
	// model's cloud price: one price, kept where the model that charges it
	// is. reference_pricing is for a price no configured
	// model charges; a model sets one or the other.
	ReferenceModel string `json:"reference_model,omitempty"`
	// StrictTokenCount: for keys with token quotas, a request is admitted
	// only on a prompt its backend's tokenizer counted exactly, so the
	// quota hold is an upper bound rather than an estimate
	// (the principal audit's M2). Every backend needs a tokenizer.
	StrictTokenCount bool `json:"strict_token_count,omitempty"`
	// MaxOutputTokens is a ceiling on answer length: larger client caps are
	// lowered to it and requests without a cap get it (0 = no ceiling).
	MaxOutputTokens int `json:"max_output_tokens,omitempty"`
	// RequestTokens is what one result (an image, a transcription) of this
	// model counts against token quotas when the backend reports no usage,
	// and what is held for it beforehand: media work isn't measured in text
	// tokens, so the operator names the unit (0: none; keys with token
	// quotas then can't use it for images or transcriptions).
	RequestTokens int `json:"request_tokens,omitempty"`
	// MediaTokens is what each image, audio clip or file in a prompt counts
	// as, in tokens, for the prompt limit, the context check and quota
	// holds: an allowance, since the router can't see an image's size or a
	// clip's length (omitted: 1,000). 0: a key with token quotas is refused
	// requests carrying media (media_unmeasured), rather than count them as
	// nothing.
	MediaTokens *int64 `json:"media_tokens,omitempty"`
	// MaxBatchInputs is the most inputs (embeddings and moderation inputs,
	// rerank documents, score pairs) one request may send this model:
	// each is a sequence its engine runs, while the request takes at most
	// max_concurrent of the server. Omitted: the top-level max_batch_inputs
	// (default 2048); 0: no limit.
	MaxBatchInputs *int `json:"max_batch_inputs,omitempty"`
	// MaxPromptTokens rejects requests whose prompt is estimated above it with
	// a context_length_exceeded error, before they reach a backend that can't
	// take them (0 = no limit).
	MaxPromptTokens int `json:"max_prompt_tokens,omitempty"`
	// CapField is the output-cap field the router adds to chat requests:
	// "max_tokens" (llama.cpp, vLLM) or "max_completion_tokens" (OpenAI's
	// reasoning models). Default: the latter for OpenAI/Azure backends.
	CapField string `json:"cap_field,omitempty"`
	// StreamUsage false stops the router asking streamed chat/completions for
	// a usage chunk (stream_options.include_usage), for engines that reject it.
	StreamUsage *bool `json:"stream_usage,omitempty"`
	// Affinity keeps related requests on one deployment so the engine's
	// prefix cache serves them: "session" (X-Session-ID, prompt_cache_key or
	// user), "prefix" (the first message), or "off"/omitted.
	Affinity string `json:"affinity,omitempty"`
	// AffinitySlack: the preferred deployment is used while its load is at
	// most the least-loaded one's plus this (omitted: 2).
	AffinitySlack *int `json:"affinity_slack,omitempty"`
	// Canary sends a share of this model's chat and completions requests
	// to another model, which serves them (this one is its fallback). Shadow
	// sends a copy of a share to another model after this one has answered,
	// and throws its answer away: to compare them on real traffic.
	Canary *VariantConfig `json:"canary,omitempty"`
	Shadow *VariantConfig `json:"shadow,omitempty"`
}

// BatchesConfig bounds the Batch API (/v1/files, /v1/batches). Zero fields
// take their defaults (batchLimits).
type BatchesConfig struct {
	MaxInflight     int `json:"max_inflight,omitempty"`       // batch requests running at once, router-wide (default 4)
	MaxFileMB       int `json:"max_file_mb,omitempty"`        // one uploaded file (default 200)
	MaxRequests     int `json:"max_requests,omitempty"`       // requests in one batch (default 50000)
	KeyStorageMB    int `json:"key_storage_mb,omitempty"`     // a key's files, all together (default 1024)
	MaxActivePerKey int `json:"max_active_per_key,omitempty"` // a key's batches not finished yet (default 10)
	MaxResponseMB   int `json:"max_response_mb,omitempty"`    // one request's answer (default 16)
	RetentionDays   int `json:"retention_days,omitempty"`     // files and finished batches are deleted after (default 7)
}

// batchLimits are the Batch API's limits with defaults filled in.
func (c *Config) batchLimits() BatchesConfig {
	b := BatchesConfig{}
	if c != nil && c.Batches != nil {
		b = *c.Batches
	}
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&b.MaxInflight, 4)
	def(&b.MaxFileMB, 200)
	def(&b.MaxRequests, 50000)
	def(&b.KeyStorageMB, 1024)
	def(&b.MaxActivePerKey, 10)
	def(&b.MaxResponseMB, 16)
	def(&b.RetentionDays, 7)
	return b
}

// checkBatches bounds the batches settings.
func checkBatches(b *BatchesConfig) error {
	if b == nil {
		return nil
	}
	for _, f := range []struct {
		name    string
		v, a, z int
	}{
		{"max_inflight", b.MaxInflight, 1, 64}, {"max_file_mb", b.MaxFileMB, 1, 2048}, {"max_requests", b.MaxRequests, 1, 1000000},
		{"key_storage_mb", b.KeyStorageMB, 1, 1 << 20}, {"max_active_per_key", b.MaxActivePerKey, 1, 1000},
		{"max_response_mb", b.MaxResponseMB, 1, 256}, {"retention_days", b.RetentionDays, 1, 365},
	} {
		if f.v != 0 && (f.v < f.a || f.v > f.z) {
			return fmt.Errorf("batches.%s must be between %d and %d", f.name, f.a, f.z)
		}
	}
	return nil
}

// VariantConfig is a canary's or a shadow's target: a configured model,
// the share of requests (percent, sticky per session or conversation), and
// optionally only those of some keys (by name).
type VariantConfig struct {
	Model   string   `json:"model"`
	Percent float64  `json:"percent"`
	Keys    []string `json:"keys,omitempty"`
}

// variantEndpoints are the endpoints canaries and shadows apply to: a
// generation's answer can be compared, and nothing is stored upstream
// (embeddings from another model aren't comparable with stored vectors, and
// Responses state lives on one backend).
var variantEndpoints = map[string]bool{"/chat/completions": true, "/completions": true}

// Pricing is in US dollars per million tokens.
type Pricing struct {
	Input  float64 `json:"input"`
	Output float64 `json:"output"`
	// CachedInput prices prompt tokens served from the provider's cache;
	// absent means the input price (0 is free, as some providers charge).
	CachedInput *float64 `json:"cached_input,omitempty"`
}

// Machine is a computer that self-hosted backends run on. Its cost is fixed:
// hourly_cost accrues whether it is busy or not (depreciation and power).
type Machine struct {
	Name string `json:"name"`
	// Hosts are the hostnames or IPs of its backends' URLs (any port).
	Hosts      []string `json:"hosts"`
	HourlyCost float64  `json:"hourly_cost"`
	// Since (YYYY-MM-DD): it costs nothing before that day.
	Since string `json:"since,omitempty"`
}

// maxMachines bounds the machines one config may list.
const maxMachines = 256

// validateMachines checks c.Machines and lowercases their hosts.
func validateMachines(c *Config) error {
	if len(c.Machines) > maxMachines {
		return fmt.Errorf("machines: at most %d", maxMachines)
	}
	names := map[string]bool{}
	hostOf := map[string]string{}
	for i := range c.Machines {
		m := &c.Machines[i]
		m.Name = strings.TrimSpace(m.Name)
		switch {
		case m.Name == "" || !validGroupName(m.Name):
			return fmt.Errorf("machines[%d]: name must be 1-64 letters, digits, '.', '_' or '-'", i)
		case names[m.Name]:
			return fmt.Errorf("machines: %q is listed twice", m.Name)
		case len(m.Hosts) == 0 || len(m.Hosts) > 32:
			return fmt.Errorf("machine %q: hosts must list 1-32 hostnames or IPs", m.Name)
		case math.IsNaN(m.HourlyCost) || m.HourlyCost < 0 || m.HourlyCost > 1000:
			return fmt.Errorf("machine %q: hourly_cost must be between 0 and 1000 dollars", m.Name)
		}
		if m.Since != "" {
			if _, err := time.Parse("2006-01-02", m.Since); err != nil {
				return fmt.Errorf("machine %q: since must be a date (YYYY-MM-DD)", m.Name)
			}
		}
		names[m.Name] = true
		for j, h := range m.Hosts {
			h = strings.ToLower(strings.TrimSpace(h))
			h = strings.TrimSuffix(strings.TrimPrefix(h, "["), "]")
			if h == "" || len(h) > 253 || strings.ContainsAny(h, "/:@?#\\ \t") && !isIPv6(h) {
				return fmt.Errorf("machine %q: %q isn't a hostname or IP (no scheme, port or path)", m.Name, m.Hosts[j])
			}
			if other, ok := hostOf[h]; ok {
				return fmt.Errorf("machine %q: host %s already belongs to machine %q", m.Name, h, other)
			}
			hostOf[h] = m.Name
			m.Hosts[j] = h
		}
	}
	return nil
}

func isIPv6(h string) bool {
	a, err := netip.ParseAddr(h)
	return err == nil && a.Is6()
}

// validPricing reports prices within 0-10000 dollars per 1M tokens.
func validPricing(p *Pricing) bool {
	ok := func(v float64) bool { return !math.IsNaN(v) && v >= 0 && v <= 10000 }
	return p == nil || ok(p.Input) && ok(p.Output) && (p.CachedInput == nil || ok(*p.CachedInput))
}

// referencePricing is the cloud price m's traffic is compared with: its
// reference_model's pricing, or its own reference_pricing (nil: none).
func (c *Config) referencePricing(m *ModelConfig) *Pricing {
	if m.ReferenceModel == "" {
		return m.ReferencePricing
	}
	for i := range c.Models {
		if c.Models[i].Name == m.ReferenceModel {
			return c.Models[i].Pricing
		}
	}
	return nil
}

// paid reports a model whose tokens cost money.
func (p *Pricing) paid() bool {
	return p != nil && (p.Input > 0 || p.Output > 0 || (p.CachedInput != nil && *p.CachedInput > 0))
}

// cost is the USD cost of a request's tokens.
func (p *Pricing) cost(r *Record) float64 {
	in := float64(r.PromptTokens) * p.Input
	if p.CachedInput != nil && r.CachedTokens != nil {
		c := float64(min(max(*r.CachedTokens, 0), r.PromptTokens))
		in += c * (*p.CachedInput - p.Input)
	}
	return (in + float64(r.CompletionTokens)*p.Output) / 1e6
}

// BackendConfig is an OpenAI-compatible server. URL is the base URL including
// the /v1 suffix, exactly as you would give it to an OpenAI SDK.
type BackendConfig struct {
	URL        string `json:"url"`
	APIKey     string `json:"api_key,omitempty"`
	Model      string `json:"model,omitempty"`
	Metrics    string `json:"metrics,omitempty"`     // "auto" (default) or "off"
	MetricsURL string `json:"metrics_url,omitempty"` // default: URL without /v1, plus /metrics
	Priority   int    `json:"priority,omitempty"`    // lower tiers are tried first (default 0)
	MaxLoad    int    `json:"max_load,omitempty"`    // spill to other backends at this many in-flight + queued requests
	// MaxConcurrent is a hard limit on requests in flight to this deployment
	// (shared by every model using it); more wait up to queue_seconds, then get 503.
	MaxConcurrent int  `json:"max_concurrent,omitempty"`
	Disabled      bool `json:"disabled,omitempty"` // drained: gets no new requests
	// CapField overrides the model's cap_field for this backend: on a route
	// mixing a local engine and OpenAI, each gets the field it reads.
	CapField string `json:"cap_field,omitempty"`
	// Unsupported lists request features this deployment can't serve
	// ("tools", "vision", "structured_output"): requests using them skip it
	// (a fallback that can serve them is tried instead).
	Unsupported []string `json:"unsupported,omitempty"`
	// Endpoints lists the endpoints this deployment serves ("/chat/completions",
	// "/responses", ...; empty = all): requests to others skip it, so a route
	// can mix a chat-only server with one that also serves Responses.
	Endpoints []string `json:"endpoints,omitempty"`
	// ContextTokens is the deployment's context window: a request whose
	// estimated prompt plus output cap doesn't fit skips it (0 = unknown).
	ContextTokens int `json:"context_tokens,omitempty"`
	// EngineFields lets these engine-only request fields (engineOnlyFields:
	// priority, chat_template, lora, ...) through to this backend; any other
	// is removed from requests sent to it.
	EngineFields []string `json:"engine_fields,omitempty"`
	// LenientFinish: this engine leaves finish_reason out of whole buffered
	// answers; accept them as finished. Without it such an
	// answer is relayed but recorded partial (missing_finish).
	LenientFinish bool `json:"lenient_finish,omitempty"`
	// ResourceGroup names the GPU (or machine) behind the URL when several
	// URLs share it: max_concurrent and the queue then count per group, not
	// per URL origin.
	ResourceGroup string `json:"resource_group,omitempty"`
	// Organization and Project are sent as OpenAI-Organization and
	// OpenAI-Project with this backend's key (a cloud key that belongs to
	// several). Clients can't choose them: their own such headers are ignored.
	Organization string `json:"organization,omitempty"`
	Project      string `json:"project,omitempty"`
	// StateDomain names the provider account this backend's stored
	// Responses state lives in. Without it, the account is identified by URL,
	// key and scope, so rotating the key makes its stored state unknown to
	// the ownership check. Set it (then reload) before rotating; backends of
	// one account may share it, different accounts must not.
	StateDomain string `json:"state_domain,omitempty"`
	// WeakKeyOK accepts an api_key too weak to mask in answers (weakKey: a
	// local server's short password): what that server echoes reaches
	// clients as it is. Without it such a key is refused.
	WeakKeyOK bool `json:"weak_key_ok,omitempty"`
	// HostedResources lets requests to this backend name the provider
	// account's hosted files and vector stores (file_id, vector_store_ids):
	// every router key reaches the same account, so the router can't keep
	// one key's files from another, and refuses such references by default.
	HostedResources bool `json:"hosted_resources,omitempty"`
	// ProviderTools lets Responses requests to this backend ask the provider
	// to run tools itself (MCP servers, web search, code interpreter: any
	// tool not of type function or custom). Such a tool connects wherever
	// the request says, from the provider's network, which the router can't
	// check (media_urls doesn't reach it), so they are refused by default.
	ProviderTools bool `json:"provider_tools,omitempty"`
	// AuthProbe: once a refused credential's cooldown is over and the
	// server's model list can't say whether the key is accepted (a provider
	// that refuses listing), a 1-token chat request tests it about once a
	// minute (authProbeEvery), so /ready recovers without client traffic.
	// Off by default: on a paid provider each try costs a token.
	AuthProbe bool `json:"auth_probe,omitempty"`
	// Tokenizer: the engine whose tokenizer endpoint counts a chat or
	// completions prompt exactly before it is admitted ("vllm": POST
	// /tokenize; "llamacpp": POST /apply-template, then /tokenize), in place
	// of the learned estimate, for context checks and quota holds. "" (the
	// default) estimates. A failed count falls back to the estimate.
	Tokenizer string `json:"tokenizer,omitempty"`
	// CheckModel: a pinned model must be in the server's /models list for
	// /ready (default true; false for a server whose list is incomplete).
	CheckModel *bool `json:"check_model,omitempty"`
}

// capabilities are the request features a backend can be marked as not
// supporting (BackendConfig.Unsupported).
var capabilities = []string{"tools", "vision", "structured_output", "strict_tools"}

// loadConfig reads config.json for running: defaults applied, data_dir made
// absolute and "env:" secrets resolved.
func loadConfig(path string) (*Config, error) {
	data, err := readConfigFile(path)
	if err != nil {
		return nil, err
	}
	return loadConfigData(path, data)
}

// loadConfigData is loadConfig for bytes already read from path, so a caller
// can fingerprint exactly what it loaded.
func loadConfigData(path string, data []byte) (*Config, error) {
	c, err := parseConfig(data)
	if err != nil {
		return nil, fmt.Errorf("config %s: %w", path, err)
	}
	if c.WithheldText != "" {
		// Still loads (old configs), but an operator may expect it to do
		// something: said each time the file is loaded.
		log.Printf("config: withheld_text has no effect (nothing is cut from streams); remove it")
	}
	if c.Listen == "" {
		c.Listen = ":4000"
	}
	if c.DataDir == "" {
		c.DataDir = "data"
	}
	if !filepath.IsAbs(c.DataDir) {
		c.DataDir = filepath.Join(filepath.Dir(path), c.DataDir)
	}
	for _, f := range []*string{&c.TLSCert, &c.TLSKey} {
		if *f != "" && !filepath.IsAbs(*f) {
			*f = filepath.Join(filepath.Dir(path), *f)
		}
	}
	if c.CooldownSeconds <= 0 {
		c.CooldownSeconds = 30
	}
	if c.StreamIdleSecs <= 0 {
		c.StreamIdleSecs = 300
	}
	if c.HeaderSecs <= 0 {
		c.HeaderSecs = 600
	}
	if c.MaxBodyMB <= 0 {
		c.MaxBodyMB = 64
	}
	if c.RequestLogDays <= 0 {
		c.RequestLogDays = 7
	}
	if c.MaxBusySecs <= 0 {
		c.MaxBusySecs = 600
	}
	if c.QueueSecs <= 0 {
		c.QueueSecs = 30
	}
	if c.MaxAttempts <= 0 {
		c.MaxAttempts = 3
	}
	if c.ShadowMaxInflight == 0 {
		c.ShadowMaxInflight = 2
	}
	if c.MaxInflight <= 0 {
		c.MaxInflight = 256
	}
	if c.MaxConnections <= 0 {
		c.MaxConnections = 1024
	}
	if c.MaxBufferedMB <= 0 {
		c.MaxBufferedMB = 512
	}
	if c.MaxQueuePerServer <= 0 {
		c.MaxQueuePerServer = 64
	}
	if c.MaxResponseMB <= 0 {
		c.MaxResponseMB = 64
	}
	if c.MaxUploadSecs <= 0 {
		c.MaxUploadSecs = 300
	}
	if c.KeyShare <= 0 {
		c.KeyShare = 0.75
	}
	if c.ErrorDetail == "" {
		c.ErrorDetail = "class" // backend text can quote the prompt; "summary" keeps it (opt-in)
	}
	if err := resolveSecrets(c); err != nil {
		return nil, err
	}
	return c, nil
}

// readRawConfig reads and validates config.json exactly as written: no
// defaults, relative paths and "env:" references kept. This is the form the
// admin UI edits and saveConfig writes back.
func readRawConfig(path string) (*Config, error) {
	c, _, err := readRawConfigTag(path)
	return c, err
}

// readRawConfigTag is readRawConfig and the version it read (configTag): an
// admin change built from it is saved only while the file is still that
// version (commitConfig).
func readRawConfigTag(path string) (*Config, string, error) {
	data, err := readConfigFile(path)
	if err != nil {
		return nil, "", err
	}
	c, err := parseConfig(data)
	if err != nil {
		return nil, "", fmt.Errorf("config %s: %w", path, err)
	}
	return c, configTag(data), nil
}

func readConfigFile(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil && os.IsNotExist(err) {
		return nil, fmt.Errorf("config %s not found (run `llmodelrouter init` to create one)", path)
	}
	return data, err
}

func parseConfig(data []byte) (*Config, error) {
	var c Config
	if err := decodeStrict(bytes.NewReader(data), &c); err != nil {
		return nil, err
	}
	// Same bounds as the admin API (zero means "use the default").
	switch {
	case c.CooldownSeconds < 0 || c.CooldownSeconds > 3600:
		return nil, fmt.Errorf("cooldown_seconds must be between 1 and 3600")
	case c.MaxBodyMB < 0 || c.MaxBodyMB > 1024:
		return nil, fmt.Errorf("max_body_mb must be between 1 and 1024")
	case c.StreamIdleSecs < 0 || c.StreamIdleSecs > 86400:
		return nil, fmt.Errorf("stream_idle_seconds must be between 1 and 86400")
	case c.HeaderSecs < 0 || c.HeaderSecs > 86400:
		return nil, fmt.Errorf("response_header_seconds must be between 1 and 86400")
	case c.QueueSecs < 0 || c.QueueSecs > 3600:
		return nil, fmt.Errorf("queue_seconds must be between 1 and 3600")
	case c.MaxBusySecs < 0 || c.MaxBusySecs > 86400:
		return nil, fmt.Errorf("max_busy_seconds must be between 1 and 86400")
	case c.MaxAttempts < 0 || c.MaxAttempts > 20:
		return nil, fmt.Errorf("max_attempts must be between 1 and 20")
	case c.MaxInflight < 0 || c.MaxInflight > 100000:
		return nil, fmt.Errorf("max_inflight must be between 1 and 100000")
	case c.ShadowMaxInflight < 0 || c.ShadowMaxInflight > 64:
		return nil, fmt.Errorf("shadow_max_inflight must be between 1 and 64")
	case c.MaxConnections < 0 || (c.MaxConnections > 0 && c.MaxConnections < 16) || c.MaxConnections > 1000000:
		return nil, fmt.Errorf("max_connections must be between 16 and 1000000")
	case c.MaxBufferedMB < 0 || c.MaxBufferedMB > 65536:
		return nil, fmt.Errorf("max_buffered_mb must be between 1 and 65536")
	case c.MaxQueuePerServer < 0 || c.MaxQueuePerServer > 100000:
		return nil, fmt.Errorf("max_queue_per_server must be between 1 and 100000")
	case c.MaxBatchInputs != nil && (*c.MaxBatchInputs < 0 || *c.MaxBatchInputs > maxBatchInputsLimit):
		return nil, fmt.Errorf("max_batch_inputs must be between 0 and %d", maxBatchInputsLimit)
	case c.MaxResponseMB < 0 || c.MaxResponseMB > 4096:
		return nil, fmt.Errorf("max_response_mb must be between 1 and 4096")
	case c.MaxUploadSecs < 0 || c.MaxUploadSecs > 86400:
		return nil, fmt.Errorf("max_upload_seconds must be between 1 and 86400")
	case c.KeyShare < 0 || (c.KeyShare > 0 && c.KeyShare < 0.01) || c.KeyShare > 1:
		return nil, fmt.Errorf("key_share must be between 0.01 and 1")
	case c.MaxGenerationSecs < 0 || c.MaxGenerationSecs > 86400:
		return nil, fmt.Errorf("max_generation_seconds must be between 0 (no limit) and 86400")
	case c.MaxRequestSecs < 0 || c.MaxRequestSecs > 86400:
		return nil, fmt.Errorf("max_request_seconds must be between 0 (no limit) and 86400")
	case c.UsageRetentionMonths < 0 || c.UsageRetentionMonths > 1200:
		return nil, fmt.Errorf("usage_retention_months must be between 0 (keep all) and 1200")
	case c.LogFormat != "" && c.LogFormat != "text" && c.LogFormat != "json":
		return nil, fmt.Errorf("log_format must be \"text\" or \"json\"")
	case c.ErrorDetail != "" && c.ErrorDetail != "summary" && c.ErrorDetail != "class":
		return nil, fmt.Errorf("error_detail must be \"summary\" or \"class\"")
	}
	if c.requireLimits() {
		// A deployment states its GPU limits instead of inheriting
		// "unlimited" by omission.
		const optOut = `, or set "require_limits": false for a single-user or development setup`
		if c.MaxGenerationSecs == 0 {
			return nil, fmt.Errorf("require_limits: set max_generation_seconds (the longest one answer may run)" + optOut)
		}
		if c.MaxRequestSecs == 0 {
			return nil, fmt.Errorf("require_limits: set max_request_seconds (the longest one request may take, queueing and failovers included)" + optOut)
		}
		if c.MediaURLs == "" {
			// Which links callers may make a backend fetch is
			// a decision to state, not a default to inherit.
			return nil, fmt.Errorf("require_limits: set media_urls (\"none\" for inline media only, the safe choice for callers you don't fully trust; \"public\" or \"any\" to allow links; see docs/production.md#risks-to-decide-on)" + optOut)
		}
		for _, m := range c.Models {
			for _, b := range m.Backends {
				if b.MaxConcurrent <= 0 && !b.Disabled {
					return nil, fmt.Errorf("require_limits: model %q backend %s has no max_concurrent (what its GPU runs at once)"+optOut, m.Name, safeURL(b.URL))
				}
			}
			if needsCeiling(m) {
				// (before, a startup note): the context check
				// sizes an uncapped answer at one token, so a declared window
				// bounds nothing without a ceiling to size it by.
				return nil, fmt.Errorf("require_limits: model %q sets context_tokens without max_output_tokens (an uncapped request would be sized with 1 output token); set max_output_tokens"+optOut, m.Name)
			}
		}
	}
	if c.RequestLogDays < 0 || c.RequestLogDays > 90 {
		return nil, fmt.Errorf("request_log_days must be between 1 and 90")
	}
	for _, ep := range c.ExtraEndpoints {
		if !strings.HasPrefix(ep, "/") || strings.Contains(ep, "..") || strings.ContainsAny(ep, "?# \t") || ep == "/" {
			return nil, fmt.Errorf("extra_endpoints: %q must be a path below /v1 such as \"/tokenize\"", ep)
		}
		if strings.HasPrefix(ep, "/responses/") {
			// Every /v1/responses/... request is refused before endpoints
			// are looked up (stored responses live on one backend the
			// router can't find): such an entry could never be used.
			return nil, fmt.Errorf("extra_endpoints: %q is under /responses/, which the router doesn't serve (retrieving, cancelling or deleting stored responses isn't supported)", ep)
		}
		if localV1Path(ep) {
			// Answered by the router itself before endpoints are looked up:
			// such an entry would never reach a backend.
			return nil, fmt.Errorf("extra_endpoints: %q is served by the router itself (the Files and Batch APIs, feedback), so it can't be sent to a backend", ep)
		}
	}
	switch c.WithheldText {
	case "", "trim", "error":
	default:
		return nil, fmt.Errorf("withheld_text: %q must be \"trim\" or \"error\"", c.WithheldText)
	}
	switch c.MediaURLs {
	case "", "public", "any", "none":
	default:
		return nil, fmt.Errorf("media_urls: %q must be \"public\", \"any\" or \"none\"", c.MediaURLs)
	}
	seenHost := map[string]bool{}
	for _, h := range c.MediaURLHosts {
		if why := validMediaHost(h); why != "" {
			return nil, fmt.Errorf("media_url_hosts: %q %s", h, why)
		}
		if seenHost[h] {
			return nil, fmt.Errorf("media_url_hosts: %q is listed twice", h)
		}
		seenHost[h] = true
	}
	if err := validateAlerts(c.Alerts); err != nil {
		return nil, err
	}
	if (c.TLSCert == "") != (c.TLSKey == "") {
		return nil, fmt.Errorf("tls_cert and tls_key must be set together")
	}
	trusted, err := parseTrustedProxies(c.TrustedProxies)
	if err != nil {
		return nil, err
	}
	c.trusted = trusted
	seen := make(map[string]bool)
	// One server (origin) is one resource: it belongs to at most one
	// resource_group, the same in every route that uses it; otherwise its
	// requests would be counted in two pools, each allowing max_concurrent.
	groupOf := map[string]string{}   // origin -> resource_group ("" = none)
	groupSeen := map[string]string{} // origin -> first model naming it, for the message
	for i := range c.Models {
		m := &c.Models[i]
		m.Name = strings.TrimSpace(m.Name)
		if m.Name == "" {
			return nil, fmt.Errorf("models[%d] has no name", i)
		}
		if m.Name == "*" || strings.ContainsAny(m.Name, " \t\n") || strings.ContainsFunc(m.Name, func(c rune) bool { return c < 0x20 || c == 0x7f }) {
			return nil, fmt.Errorf("model name %q is not allowed (no spaces or control characters)", m.Name)
		}
		if len(m.Name) > maxModelName {
			return nil, fmt.Errorf("model name %.40q… is longer than %d bytes (clients couldn't request it)", m.Name, maxModelName)
		}
		if seen[m.Name] {
			return nil, fmt.Errorf("duplicate model %q", m.Name)
		}
		seen[m.Name] = true
		if len(m.Backends) == 0 {
			return nil, fmt.Errorf("model %q has no backends", m.Name)
		}
		switch m.Affinity {
		case "", "off", "session", "prefix":
		default:
			return nil, fmt.Errorf("model %q: affinity must be \"off\", \"session\" or \"prefix\", not %q", m.Name, m.Affinity)
		}
		if s := m.AffinitySlack; s != nil && (*s < 0 || *s > 10_000) {
			return nil, fmt.Errorf("model %q: affinity_slack must be between 0 and 10000", m.Name)
		}
		if m.MaxOutputTokens < 0 || m.MaxOutputTokens > 10_000_000 {
			return nil, fmt.Errorf("model %q: max_output_tokens must be between 0 and 10000000", m.Name)
		}
		if m.RequestTokens < 0 || m.RequestTokens > 10_000_000 {
			return nil, fmt.Errorf("model %q: request_tokens must be between 0 and 10000000", m.Name)
		}
		if m.MediaTokens != nil && (*m.MediaTokens < 0 || *m.MediaTokens > 1_000_000) {
			return nil, fmt.Errorf("model %q: media_tokens must be between 0 and 1000000", m.Name)
		}
		if m.MaxBatchInputs != nil && (*m.MaxBatchInputs < 0 || *m.MaxBatchInputs > maxBatchInputsLimit) {
			return nil, fmt.Errorf("model %q: max_batch_inputs must be between 0 and %d", m.Name, maxBatchInputsLimit)
		}
		if m.MaxPromptTokens < 0 || m.MaxPromptTokens > 10_000_000 {
			return nil, fmt.Errorf("model %q: max_prompt_tokens must be between 0 and 10000000", m.Name)
		}
		if !validPricing(m.Pricing) {
			return nil, fmt.Errorf("model %q: pricing must be between 0 and 10000 dollars per 1M tokens", m.Name)
		}
		if m.StrictTokenCount {
			for j, b := range m.Backends {
				if b.Tokenizer == "" {
					return nil, fmt.Errorf("model %q: strict_token_count needs a tokenizer on every backend (backend %d has none)", m.Name, j+1)
				}
			}
		}
		if !validPricing(m.ReferencePricing) {
			return nil, fmt.Errorf("model %q: reference_pricing must be between 0 and 10000 dollars per 1M tokens", m.Name)
		}
		if p := m.Pricing; p != nil && p.Output > 0 && m.MaxOutputTokens == 0 {
			// Output that costs money needs a bound: a request without a
			// cap would hold only its prompt against a key's quota, and
			// could spend any amount past it.
			return nil, fmt.Errorf("model %q: a model with an output price needs max_output_tokens (the cap a request without one gets), so token quotas bound what it can spend", m.Name)
		}
		if err := validateParams(m.Name, "defaults", m.Defaults); err != nil {
			return nil, err
		}
		if err := validateParams(m.Name, "overrides", m.Overrides); err != nil {
			return nil, err
		}
		// A default or override setting an engine-only field every backend
		// would remove (engine_fields) does nothing: refused, so it isn't
		// mistaken for working.
		for kind, p := range map[string]map[string]json.RawMessage{"defaults": m.Defaults, "overrides": m.Overrides} {
			for k := range p {
				if _, ok := engineOnlyFields[k]; !ok {
					continue
				}
				for j, b := range m.Backends {
					if !slices.Contains(b.EngineFields, k) {
						return nil, fmt.Errorf("model %q %s: %q is removed from requests to backend %d (add it to that backend's engine_fields to send it)", m.Name, kind, k, j+1)
					}
				}
			}
		}
		if err := checkParamPolicy(*m); err != nil {
			return nil, err
		}
		for kind, p := range map[string]map[string]json.RawMessage{"defaults": m.Defaults, "overrides": m.Overrides} {
			// What the route adds to a request is held to the media policy
			// its clients are: merging never builds a link, so checked input
			// plus checked templates is a checked request.
			if err := templateMedia(p, cmp.Or(c.MediaURLs, "public"), c.MediaURLHosts); err != nil {
				return nil, fmt.Errorf("model %q %s: %w", m.Name, kind, err)
			}
		}
		if m.CapField != "" && m.CapField != "max_tokens" && m.CapField != "max_completion_tokens" {
			return nil, fmt.Errorf("model %q: cap_field must be \"max_tokens\" or \"max_completion_tokens\"", m.Name)
		}
		for j := range m.Backends {
			b := &m.Backends[j]
			b.URL = strings.TrimRight(strings.TrimSpace(b.URL), "/")
			b.Model = strings.TrimSpace(b.Model)
			b.APIKey = strings.TrimSpace(b.APIKey)
			if err := checkURL(b.URL); err != nil {
				return nil, fmt.Errorf("model %q backend %d: %w", m.Name, j+1, err)
			}
			b.URL = canonURL(b.URL) // one spelling per server: identities, pools and state agree
			b.Metrics = strings.TrimSpace(b.Metrics)
			if b.Metrics != "" && b.Metrics != "auto" && b.Metrics != "off" {
				return nil, fmt.Errorf("model %q backend %d: metrics must be \"auto\" or \"off\"", m.Name, j+1)
			}
			if b.CapField != "" && b.CapField != "max_tokens" && b.CapField != "max_completion_tokens" {
				return nil, fmt.Errorf("model %q backend %d: cap_field must be \"max_tokens\" or \"max_completion_tokens\"", m.Name, j+1)
			}
			for _, u := range b.Unsupported {
				if !slicesContains(capabilities, u) {
					return nil, fmt.Errorf("model %q backend %d: unsupported lists %q; known features are %s", m.Name, j+1, u, strings.Join(capabilities, ", "))
				}
			}
			for _, ep := range b.Endpoints {
				if !endpointAllowed(ep, &c) {
					return nil, fmt.Errorf("model %q backend %d: endpoints lists %q, which the router doesn't forward (an inference endpoint such as \"/chat/completions\", or one in extra_endpoints)", m.Name, j+1, ep)
				}
			}
			for _, f := range b.EngineFields {
				if _, ok := engineOnlyFields[f]; !ok {
					return nil, fmt.Errorf("model %q backend %d: engine_fields lists %q, which isn't one the router removes (it's passed on anyway, or misspelled): one of %s", m.Name, j+1, f, strings.Join(engineFieldNames(), ", "))
				}
			}
			if b.ContextTokens < 0 || b.ContextTokens > 100_000_000 {
				return nil, fmt.Errorf("model %q backend %d: context_tokens must be between 0 (unknown) and 100000000", m.Name, j+1)
			}
			for _, v := range []struct{ name, val string }{{"organization", b.Organization}, {"project", b.Project}} {
				if !validHeaderValue(v.val, 256) {
					return nil, fmt.Errorf("model %q backend %d: %s must be at most 256 printable characters", m.Name, j+1, v.name)
				}
			}
			if !validGroupName(b.StateDomain) {
				return nil, fmt.Errorf("model %q backend %d: state_domain must be 1-64 letters, digits, '.', '_' or '-'", m.Name, j+1)
			}
			if b.AuthProbe && len(b.Endpoints) > 0 && !slices.Contains(b.Endpoints, "/chat/completions") {
				return nil, fmt.Errorf("model %q backend %d: auth_probe tests a key with a chat request, and this backend's endpoints don't include /chat/completions", m.Name, j+1)
			}
			switch b.Tokenizer {
			case "", "vllm", "llamacpp":
			default:
				return nil, fmt.Errorf("model %q backend %d: tokenizer %q must be \"vllm\" or \"llamacpp\" (or left out to estimate)", m.Name, j+1, b.Tokenizer)
			}
			if !validGroupName(b.ResourceGroup) {
				return nil, fmt.Errorf("model %q backend %d: resource_group must be 1-64 letters, digits, '.', '_' or '-'", m.Name, j+1)
			}
			if o := originOf(b.URL); o != "" {
				if g, ok := groupOf[o]; ok && g != b.ResourceGroup {
					return nil, fmt.Errorf("model %q backend %d: %s is in resource_group %q in model %q but %q here; a server belongs to one group", m.Name, j+1, safeURL(o), g, groupSeen[o], b.ResourceGroup)
				}
				groupOf[o], groupSeen[o] = b.ResourceGroup, m.Name
			}
			if b.Priority < 0 || b.Priority > 99 || b.MaxLoad < 0 || b.MaxConcurrent < 0 {
				return nil, fmt.Errorf("model %q backend %d: priority must be 0-99, max_load and max_concurrent not negative", m.Name, j+1)
			}
			b.MetricsURL = strings.TrimSpace(b.MetricsURL)
			if b.MetricsURL != "" {
				if err := checkURL(b.MetricsURL); err != nil {
					return nil, fmt.Errorf("model %q backend %d metrics_url: %w", m.Name, j+1, err)
				}
			}
		}
	}
	if err := checkHealthAgrees(&c); err != nil {
		return nil, err
	}
	for _, m := range c.Models {
		seenFB := map[string]bool{}
		for _, fb := range m.Fallbacks {
			switch {
			case fb == m.Name:
				return nil, fmt.Errorf("model %q can't fall back to itself", m.Name)
			case !seen[fb]:
				return nil, fmt.Errorf("model %q falls back to %q, which isn't a configured model", m.Name, fb)
			case strings.HasSuffix(fb, "*"):
				return nil, fmt.Errorf("model %q: a prefix route (%q) can't be a fallback", m.Name, fb)
			case seenFB[fb]:
				return nil, fmt.Errorf("model %q lists fallback %q twice", m.Name, fb)
			}
			seenFB[fb] = true
		}
	}
	if err := checkVariants(c.Models, seen); err != nil {
		return nil, err
	}
	if err := checkBatches(c.Batches); err != nil {
		return nil, err
	}
	pricingOf := map[string]*Pricing{}
	for _, m := range c.Models {
		pricingOf[m.Name] = m.Pricing
	}
	for _, m := range c.Models {
		switch ref := m.ReferenceModel; {
		case ref == "":
		case m.ReferencePricing != nil:
			return nil, fmt.Errorf("model %q: set reference_model or reference_pricing, not both", m.Name)
		case ref == m.Name:
			return nil, fmt.Errorf("model %q can't be compared with itself (reference_model)", m.Name)
		case !seen[ref]:
			return nil, fmt.Errorf("model %q: reference_model %q isn't a configured model", m.Name, ref)
		case !pricingOf[ref].paid():
			return nil, fmt.Errorf("model %q: reference_model %q has no pricing (name a priced model, or set reference_pricing)", m.Name, ref)
		}
	}
	seenReady := map[string]bool{}
	for _, name := range c.ReadyRoutes {
		switch {
		case !seen[name]:
			return nil, fmt.Errorf("ready_routes: %q isn't a configured model", name)
		case seenReady[name]:
			return nil, fmt.Errorf("ready_routes lists %q twice", name)
		}
		seenReady[name] = true
	}
	if mm := c.ModerationModel; mm != "" {
		ok := seen[mm] && !strings.HasSuffix(mm, "*")
		for name := range seen {
			if p, wild := strings.CutSuffix(name, "*"); wild && strings.HasPrefix(mm, p) && mm != name {
				ok = true
			}
		}
		if !ok {
			return nil, fmt.Errorf("moderation_model %q isn't a configured model (or a name a prefix route takes)", mm)
		}
	}
	if err := validateMachines(&c); err != nil {
		return nil, err
	}
	if c.Accounting != "" && c.Accounting != "soft" && c.Accounting != "strict" {
		return nil, fmt.Errorf("accounting must be \"soft\" or \"strict\"")
	}
	if c.Models == nil {
		c.Models = []ModelConfig{}
	}
	return &c, nil
}

func checkURL(s string) error {
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("invalid url %q (expected http(s)://host:port/v1)", safeURL(s))
	}
	if u.RawQuery != "" || u.Fragment != "" || strings.HasSuffix(s, "?") || strings.HasSuffix(s, "#") {
		return fmt.Errorf("url %q can't have a query or fragment: endpoint paths are appended to it", safeURL(s))
	}
	if u.User != nil {
		return fmt.Errorf("url %q contains credentials: put the key in api_key instead", safeURL(s))
	}
	if u.Hostname() == "" {
		return fmt.Errorf("url %q has no host name (http://:8000 means no host, not localhost)", safeURL(s))
	}
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			return fmt.Errorf("url %q has an invalid port (1-65535)", safeURL(s))
		}
	}
	return nil
}

// saveConfig validates a raw config and atomically replaces the file.
func saveConfig(path string, c *Config) error {
	data, err := json.MarshalIndent(c, "", "  ")
	if err != nil {
		return err
	}
	if _, err := parseConfig(data); err != nil {
		return err
	}
	// errNotDurable (the file is replaced, its directory sync owed) is
	// passed up as it is: the change applies, and the answer says so.
	err = atomicWriteDurable(path, append(data, '\n'), 0o600)
	if errors.Is(err, errNotDurable) {
		return err
	}
	return storageErr(err)
}

// checkHealthAgrees: one backend (same URL, model and key) has one health
// state, so every route using it must agree on how it's checked. Run on the
// config as written and again once secrets are resolved: two env: names
// holding the same key are one backend at runtime (buildRouter), and their
// metrics settings would otherwise silently overwrite each other. The error
// names routes only, never a key.
// checkStateDomains refuses one provider account (URL, key, organization and
// project: where stored state lives) named two ways: two state_domain labels,
// or one backend labelled and another not. The router would take them for two
// state stores and refuse valid continuations ("served by several
// deployments"). Run with secrets resolved.
func checkStateDomains(c *Config) error {
	type where struct {
		label, model string
		n            int
	}
	seen := map[string]where{}
	for _, m := range c.Models {
		for j, b := range m.Backends {
			acct := stateDomain(b.URL, b.APIKey, b.Organization, b.Project)
			w := where{b.StateDomain, m.Name, j + 1}
			if prev, ok := seen[acct]; ok && prev.label != w.label {
				return fmt.Errorf("model %q backend %d and model %q backend %d are the same provider account (URL, key and scope) with different state_domain (%q, %q): give every backend on one account the same state_domain, or none", prev.model, prev.n, m.Name, j+1, prev.label, w.label)
			} else if !ok {
				seen[acct] = w
			}
		}
	}
	return nil
}

func checkHealthAgrees(c *Config) error {
	type where struct {
		model, metrics string
		n              int
	}
	health := map[string]where{}
	for _, m := range c.Models {
		for j, b := range m.Backends {
			mode := b.Metrics
			if mode == "" {
				mode = "auto"
			}
			// Keyed like the runtime (deploymentID: the model actually
			// served, so an unpinned route "m" and an alias pinned to "m"
			// are one deployment with one health state).
			id := deploymentID(b, m.Name)
			h := where{m.Name, mode + " " + b.MetricsURL, j + 1}
			if prev, ok := health[id]; ok && prev.metrics != h.metrics {
				return fmt.Errorf("model %q backend %d is the same deployment as model %q backend %d (same URL, model served and key) but with different metrics/metrics_url settings", m.Name, j+1, prev.model, prev.n)
			} else if !ok {
				health[id] = h
			}
		}
	}
	return nil
}

// resolveSecrets replaces "env:" references in c with their values.
func resolveSecrets(c *Config) error {
	var err error
	if c.AdminKey, err = requireSecret(c.AdminKey, "admin_key"); err != nil {
		return err
	}
	if c.MetricsKey, err = requireSecret(strings.TrimSpace(c.MetricsKey), "metrics_key"); err != nil {
		return err
	}
	if c.MetricsKey != "" && c.MetricsKey == c.AdminKey {
		return fmt.Errorf("metrics_key must differ from admin_key (it is meant to be handed to a monitoring system)")
	}
	if c.ViewerKey, err = requireSecret(strings.TrimSpace(c.ViewerKey), "viewer_key"); err != nil {
		return err
	}
	if c.ViewerKey != "" && (c.ViewerKey == c.AdminKey || c.ViewerKey == c.MetricsKey) {
		return fmt.Errorf("viewer_key must differ from admin_key and metrics_key (it is meant to be handed to people who may look, not change)")
	}
	for i := range c.Models {
		// The same deployment twice in one model would get two turns in
		// each rotation: a silent weight. Compared as it is reached (the
		// model it is asked for, the key as resolved: deploymentID), so an
		// omitted model and the route's own name, or two variables holding
		// one key, are the same. Refused; give it one entry.
		seen := map[string]int{}
		for j := range c.Models[i].Backends {
			b := &c.Models[i].Backends[j]
			if b.APIKey, err = requireSecret(b.APIKey, fmt.Sprintf("model %q backend %d api_key", c.Models[i].Name, j+1)); err != nil {
				return err
			}
			if why := backendKeyFault(b.APIKey); why != "" {
				return fmt.Errorf("model %q backend %d api_key %s", c.Models[i].Name, j+1, why)
			}
			id := deploymentID(*b, c.Models[i].Name)
			if k, dup := seen[id]; dup {
				return fmt.Errorf("model %q backend %d: the same backend as backend %d (URL, model it is asked for, api_key and account); list it once", c.Models[i].Name, j+1, k)
			}
			seen[id] = j + 1
			if b.APIKey != "" && weakKey(b.APIKey) && !b.WeakKeyOK {
				// It couldn't be masked in answers without cutting ordinary
				// words out of them, so a backend echoing it would show it to
				// clients: accepted only when the config says so.
				return fmt.Errorf("model %q backend %d api_key is too weak to keep out of answers (under 8 characters, or under 12 letters); give the server a long random key (openssl rand -hex 24), or set \"weak_key_ok\": true on this backend to accept that answers may show it", c.Models[i].Name, j+1)
			}
		}
	}
	if err := checkHealthAgrees(c); err != nil {
		return err
	}
	if err := checkStateDomains(c); err != nil {
		return err
	}
	// Alert secrets stay as references (they're resolved when sending) but
	// must exist now: an unset variable would only show up during an outage.
	if a := c.Alerts; a != nil {
		for what, v := range map[string]string{"alerts url": a.URL, "alerts telegram_token": a.TelegramToken, "alerts telegram_chat": a.TelegramChat} {
			if _, err := requireSecret(v, what); err != nil {
				return err
			}
		}
		// The URL behind an env: reference gets the check a literal one gets.
		if strings.HasPrefix(a.URL, "env:") && a.Format != "telegram" {
			u, _ := requireSecret(a.URL, "alerts url")
			if checkURL(u) != nil {
				// Name the variable only: its value is a secret (a webhook token).
				return fmt.Errorf("alerts url: %s doesn't hold a valid http(s) URL without a query or credentials", a.URL)
			}
		}
	}
	return nil
}

// backendKeyFault says why a backend's resolved api_key can't be used ("" if
// it can): the one check for every place a key is sent from (the config, and
// the admin's connection test). It never quotes the key.
func backendKeyFault(key string) string {
	if key != strings.TrimSpace(key) {
		// Only a key from the environment can be (a literal one is trimmed
		// when parsed). The space wouldn't be sent (HTTP drops it from a
		// header), so the key looked for in answers wouldn't be the one the
		// backend has. The variable is named by the reference; its value
		// never is.
		return "starts or ends with a space or tab (in its environment variable), which isn't supported"
	}
	// Checked as it will be sent: a key (from the environment, say) with a
	// newline would load, then fail every request. A key holding a quote or
	// backslash would be masked in answers by bytes that can also be JSON's
	// own (a string's closing quote); no provider issues such keys.
	if n := len(key); n > 0 && n < 4 {
		// Too short to look for in answers (it would match ordinary text),
		// so it couldn't be kept from clients.
		return "is shorter than 4 characters, which isn't supported"
	}
	if strings.ContainsAny(key, `"\\`) {
		return "has a quote or backslash, which isn't supported"
	}
	if !validHeaderValue(key, 4096) {
		return "has characters an HTTP header can't carry (a line break or control character)"
	}
	return ""
}

// checkLoadable reports whether a raw config would load (env references set).
func checkLoadable(raw *Config) error {
	c, err := parseConfig(mustJSON(raw))
	if err != nil {
		return err
	}
	return resolveSecrets(c)
}

// requireSecret resolves an "env:NAME" reference and fails when the variable
// isn't set, rather than running with an empty secret (an admin API that's
// silently off, or upstream requests without credentials).
func requireSecret(s, what string) (string, error) {
	if name, ok := strings.CutPrefix(s, "env:"); ok {
		v, set := os.LookupEnv(name)
		if !set || v == "" {
			return "", fmt.Errorf("%s refers to environment variable %s, which is not set", what, name)
		}
		return v, nil
	}
	return s, nil
}

func secret(s string) string {
	if name, ok := strings.CutPrefix(s, "env:"); ok {
		return os.Getenv(name)
	}
	return s
}

const exampleConfig = `{
  "listen": ":4000",
  "data_dir": "data",
  "admin_key": "%s",
  "cooldown_seconds": 30,
  "max_generation_seconds": 900,
  "max_request_seconds": 1800,
  "media_urls": "none",
  "models": []
}
`

// decodeStrict decodes exactly one JSON object from r into v: unknown fields,
// a non-object (such as null) and anything after the object are errors.
func decodeStrict(r io.Reader, v any) error {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var raw json.RawMessage
	if err := dec.Decode(&raw); err != nil {
		return err
	}
	if len(raw) == 0 || raw[0] != '{' {
		return fmt.Errorf("expected a JSON object")
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		if err == nil {
			return fmt.Errorf("unexpected data after the JSON object")
		}
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return err
		}
		return fmt.Errorf("unexpected data after the JSON object: %v", err)
	}
	if path, ok := rawjson.Repeated(raw, v); ok { // raw is valid JSON: the decoder read it
		// Two "models" (or "models" and "Models"): the decoder would keep
		// the last, while whoever reviewed the file read the first (before, accepted).
		return fmt.Errorf("duplicate member %q: each may be given once", path)
	}
	inner := json.NewDecoder(bytes.NewReader(raw))
	inner.DisallowUnknownFields()
	return inner.Decode(v)
}

func validGroupName(s string) bool {
	if s == "" {
		return true
	}
	if len(s) > 64 {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// strictState reports whether stored-state references the router didn't see
// this key create are refused: yes unless strict_state is set to false. An
// id whose owner was forgotten (evicted, lost in a crash, made at the
// provider) is then refused to every key rather than allowed to every key:
// losing a record mustn't lift a restriction.
func (c *Config) strictState() bool { return c.StrictState == nil || *c.StrictState }

// requireLimits reports whether the config must state its GPU limits
// (max_concurrent on every enabled backend, max_generation_seconds,
// max_request_seconds): yes unless require_limits is set to false, so a
// shared GPU isn't left unbounded by omission.
func (c *Config) requireLimits() bool {
	if c.RequireLimits == nil {
		return requireLimitsDefault
	}
	return *c.RequireLimits
}

// requireLimitsDefault is require_limits when unset (a var: the package's
// tests, written for older defaults, mostly leave limits out).
var requireLimitsDefault = true

// canonURL is a backend URL in one spelling: scheme and host in lower case,
// the scheme's default port dropped (http://GPU:80/v1 is http://gpu/v1),
// the path kept as written. A URL that doesn't parse is left for checkURL.
func canonURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return raw
	}
	u.Scheme = strings.ToLower(u.Scheme)
	host, port := strings.ToLower(u.Hostname()), u.Port()
	if (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443") {
		port = ""
	}
	switch {
	case port != "":
		u.Host = net.JoinHostPort(host, port)
	case strings.Contains(host, ":"):
		u.Host = "[" + host + "]" // IPv6
	default:
		u.Host = host
	}
	return strings.TrimRight(u.String(), "/")
}

// needsCeiling reports a model the context check can't size: a backend
// declares context_tokens, one that may generate (no endpoints listed, or a
// generating one among them), and the model has no max_output_tokens.
// require_limits refuses it; without, outputCeilingNote names it.
func needsCeiling(m ModelConfig) bool {
	if m.MaxOutputTokens > 0 {
		return false
	}
	return slices.ContainsFunc(m.Backends, func(b BackendConfig) bool {
		return b.ContextTokens > 0 && (len(b.Endpoints) == 0 || slices.ContainsFunc(b.Endpoints, func(ep string) bool {
			return paramEndpoints[strings.TrimPrefix(ep, "/v1")]
		}))
	})
}

// outputCeilingNote is the startup note for models whose backends declare a
// context window (context_tokens) without the model having an output
// ceiling (max_output_tokens), "" when there are none: an uncapped request
// to them is sized with one output token (outputNeed), but the engine's own
// default output, which it then generates up to, isn't known to the router,
// so a request can fit by that measure and still be refused (or cut short)
// there. A ceiling caps every request, and makes the check exact.
func outputCeilingNote(cfg *Config) string {
	var names []string
	more := 0
	for _, m := range cfg.Models {
		if !needsCeiling(m) {
			continue
		}
		if len(names) < 5 {
			names = append(names, m.Name)
		} else {
			more++
		}
	}
	if len(names) == 0 {
		return ""
	}
	list := strings.Join(names, ", ")
	if more > 0 {
		list += fmt.Sprintf(" and %d more", more)
	}
	return fmt.Sprintf("%s set context_tokens without max_output_tokens: an uncapped request is sized with 1 output token, and the engine's own default may be larger. Set max_output_tokens to make context routing exact", list)
}

// checkVariants validates each model's canary and shadow: an existing exact
// model other than itself, with no canary or shadow of its own (no chains),
// a percent in (0, 100], and key names that are names.
func checkVariants(models []ModelConfig, seen map[string]bool) error {
	has := map[string]bool{}
	for _, m := range models {
		has[m.Name] = m.Canary != nil || m.Shadow != nil
	}
	for i := range models {
		m := &models[i]
		for _, kv := range []struct {
			kind string
			v    *VariantConfig
		}{{"canary", m.Canary}, {"shadow", m.Shadow}} {
			v := kv.v
			if v == nil {
				continue
			}
			v.Model = strings.TrimSpace(v.Model)
			switch {
			case strings.HasSuffix(m.Name, "*"):
				return fmt.Errorf("model %q: a prefix route can't have a %s", m.Name, kv.kind)
			case v.Model == "":
				return fmt.Errorf("model %q %s: model is required", m.Name, kv.kind)
			case v.Model == m.Name:
				return fmt.Errorf("model %q can't be its own %s", m.Name, kv.kind)
			case !seen[v.Model]:
				return fmt.Errorf("model %q %s: %q isn't a configured model", m.Name, kv.kind, v.Model)
			case strings.HasSuffix(v.Model, "*"):
				return fmt.Errorf("model %q %s: a prefix route (%q) can't be one", m.Name, kv.kind, v.Model)
			case has[v.Model]:
				return fmt.Errorf("model %q %s: %q has a canary or shadow of its own (they don't chain)", m.Name, kv.kind, v.Model)
			case !(v.Percent > 0 && v.Percent <= 100):
				return fmt.Errorf("model %q %s: percent must be more than 0 and at most 100", m.Name, kv.kind)
			}
			for j, k := range v.Keys {
				if v.Keys[j] = strings.TrimSpace(k); v.Keys[j] == "" {
					return fmt.Errorf("model %q %s: keys has an empty name", m.Name, kv.kind)
				}
			}
		}
	}
	return nil
}
