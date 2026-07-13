// Package settings defines the engine's global settings: the in-memory model + built-in defaults +
// client rules.
//
// Settings are injected by the consumer via Config and read-only to the engine; the hot path
// (routing reads weights / ε / window, failover reads N / cooldown / timeouts) reads the in-memory
// values held by the engine and never touches any storage on the request path. Persistence is the
// consumer's responsibility.
//
// The external JSON contract is defined by this package's Settings struct: all json tags are
// snake_case, and duration fields use Duration (see duration.go), so the consumer can serialize it
// straight into their own config file / store.
package settings

import (
	"strings"
	"time"
)

// Weights holds the four routing weight coefficients for scoring (only the relative ratio matters,
// larger = heavier).
type Weights struct {
	Price      float64 `json:"price"`
	Success    float64 `json:"success"`
	FirstToken float64 `json:"first_token"`
	Speed      float64 `json:"speed"`
}

// ClientRule is a single client rule: it matches when the UA contains **all** substrings in
// Strings. The rule list is ordered and the first match wins. A match sets this request's retry
// count to N (see Settings.ResolveN) and identifies the client as Name (see Settings.ClassifyClient);
// Name is the stable client-type identifier referenced by Channel.AllowedClients.
type ClientRule struct {
	Name    string   `json:"name"` // client-type identifier (referenced by Channel.AllowedClients)
	Strings []string `json:"strings"`
	N       int      `json:"n"`
}

// Capture scope modes (the values of capture_mode).
const (
	CaptureModeFailedOnly = "failed_only" // only record requests with a failed attempt (or a non-success outcome)
	CaptureModeAll        = "all"         // record all requests
)

// Settings is the complete snapshot of the gateway's global settings; its json tags are the
// external JSON field contract.
type Settings struct {
	Weights              Weights      `json:"weights"`                 // routing weight coefficients
	ScoreEpsilon         float64      `json:"score_epsilon"`           // score-equality threshold ε
	StatsWindow          Duration     `json:"stats_window"`            // stats window duration (bucket width derived internally = window/60)
	DefaultRetryN        int          `json:"default_retry_n"`         // default retry count N when no client rule matches
	ClientRules          []ClientRule `json:"client_rules"`            // client rules (ordered, first match wins)
	Cooldown             Duration     `json:"cooldown"`                // upstream (channel, model) cooldown duration
	MaxRequestBodyBytes  int64        `json:"max_request_body_bytes"`  // request body buffer limit (bytes)
	MaxResponseBodyBytes int64        `json:"max_response_body_bytes"` // non-streaming response body buffer limit (bytes)
	T1FirstEventTimeout  Duration     `json:"t1_first_event_timeout"`  // T1 first-event timeout (streaming, pre-commit)
	NonStreamTimeout     Duration     `json:"non_stream_timeout"`      // non-streaming response timeout
	T2IdleTimeout        Duration     `json:"t2_idle_timeout"`         // T2 streaming idle timeout (post-commit)
	T3FailoverTimeout    Duration     `json:"t3_failover_timeout"`     // T3 overall failover timeout
	EventRetentionLimit  int64        `json:"event_retention_limit"`   // event retention limit
	EventAlertRatio      float64      `json:"event_alert_ratio"`       // near-limit alert threshold (0–1)

	SessionAffinityEnabled bool     `json:"session_affinity_enabled"` // session affinity master switch (on by default; degrades automatically when there's no session)
	SessionAffinityTTL     Duration `json:"session_affinity_ttl"`     // session affinity idle TTL (renewed on each success; anchored to the upstream cache window)

	CaptureEnabled        bool   `json:"capture_enabled"`         // request capture master switch (off by default; an on-demand diagnostic capability)
	CaptureMode           string `json:"capture_mode"`            // capture scope: failed_only (default) / all
	CaptureRetentionBytes int64  `json:"capture_retention_bytes"` // capture store retention limit (bytes; 0 = unlimited)
}

// Default returns the built-in default values for every setting.
func Default() Settings {
	return Settings{
		Weights:       Weights{Price: 10, Success: 5, FirstToken: 1, Speed: 1},
		ScoreEpsilon:  0.01,
		StatsWindow:   Duration(10 * time.Minute),
		DefaultRetryN: 3,
		ClientRules: []ClientRule{
			// Order matters: ClassifyClient/ResolveN return on the first match. Claude Desktop's UA
			// (claude-desktop-3p) also contains "claude", so its more specific rule must precede the
			// broader claude_code rule, or Desktop would be misclassified as Claude Code.
			{Name: "claude_desktop", Strings: []string{"claude-desktop-3p"}, N: 0}, // Claude Desktop third-party API
			{Name: "claude_code", Strings: []string{"claude"}, N: 0},               // Claude Code, UA looks like claude-cli/x.y.z
			{Name: "codex", Strings: []string{"codex"}, N: 0},
		},
		Cooldown:             Duration(20 * time.Second),
		MaxRequestBodyBytes:  20 * 1024 * 1024,
		MaxResponseBodyBytes: 20 * 1024 * 1024,
		T1FirstEventTimeout:  Duration(60 * time.Second),
		NonStreamTimeout:     Duration(4 * time.Minute),
		T2IdleTimeout:        Duration(60 * time.Second),
		T3FailoverTimeout:    Duration(5 * time.Minute),
		EventRetentionLimit:  1_000_000,
		EventAlertRatio:      0.8,

		SessionAffinityEnabled: true,                       // on by default: degrades automatically without a session, low risk
		SessionAffinityTTL:     Duration(10 * time.Minute), // anchored to the upstream cache window (Anthropic 5min / OpenAI 5–10min), with headroom

		CaptureEnabled:        false,
		CaptureMode:           CaptureModeFailedOnly,
		CaptureRetentionBytes: 5 << 30, // 5 GiB; captures.db shares a directory with the config/event stores, FIFO by bytes to keep a full disk from dragging down the main store
	}
}

// ResolveN decides this request's retry count N from the UA: it scans in order for the first rule
// whose Strings are all contained in ua and returns its N; if none match, it returns DefaultRetryN.
// Matching is case-sensitive substring containment.
func (s Settings) ResolveN(ua string) int {
	for _, r := range s.ClientRules {
		if containsAll(ua, r.Strings) {
			return r.N
		}
	}
	return s.DefaultRetryN
}

// ClassifyClient classifies the client from the UA: it scans client rules in order and returns the
// first matching rule's Name; returns "" when none match (unknown client). Case-sensitive substring
// containment, the same matching as ResolveN. The returned name is what Channel.AllowedClients is
// matched against during routing.
func (s Settings) ClassifyClient(ua string) string {
	for _, r := range s.ClientRules {
		if containsAll(ua, r.Strings) {
			return r.Name
		}
	}
	return ""
}

// containsAll reports whether ua contains all substrings in subs (an empty subs counts as a match).
func containsAll(ua string, subs []string) bool {
	for _, sub := range subs {
		if !strings.Contains(ua, sub) {
			return false
		}
	}
	return true
}
