package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadRepoConfigs(t *testing.T) {
	mockCfg, err := Load("../../configs/gateway-mock.yaml")
	if err != nil {
		t.Fatalf("Load(gateway-mock.yaml) failed: %v", err)
	}
	if mockCfg.Server.ListenAddr != "127.0.0.1:8080" {
		t.Fatalf("gateway-mock.yaml expected listen_addr=127.0.0.1:8080, got %q", mockCfg.Server.ListenAddr)
	}
	if !mockCfg.ShouldPropagateCancel() {
		t.Fatal("gateway-mock.yaml expected propagate_cancel=true")
	}
	if !mockCfg.Upstream.ForwardMockHeaders {
		t.Fatal("gateway-mock.yaml expected upstream.forward_mock_headers=true")
	}
	if mockCfg.Upstream.APIKey != "" {
		t.Fatalf("gateway-mock.yaml expected empty api_key, got %q", mockCfg.Upstream.APIKey)
	}
	if mockCfg.Scheduler.TrustPriorityHeader {
		t.Fatal("gateway-mock.yaml expected scheduler.trust_priority_header=false")
	}

	llamaCfg, err := Load("../../configs/gateway-llama.yaml")
	if err != nil {
		t.Fatalf("Load(gateway-llama.yaml) failed: %v", err)
	}
	if !llamaCfg.ShouldPropagateCancel() {
		t.Fatal("gateway-llama.yaml expected propagate_cancel=true")
	}
	if llamaCfg.Server.ListenAddr != "127.0.0.1:8080" {
		t.Fatalf("gateway-llama.yaml expected listen_addr=127.0.0.1:8080, got %q", llamaCfg.Server.ListenAddr)
	}
	if llamaCfg.Upstream.ForwardMockHeaders {
		t.Fatal("gateway-llama.yaml expected upstream.forward_mock_headers=false")
	}
	if llamaCfg.Upstream.APIKey != "" {
		t.Fatalf("gateway-llama.yaml expected empty api_key, got %q", llamaCfg.Upstream.APIKey)
	}
	if llamaCfg.Scheduler.TrustPriorityHeader {
		t.Fatal("gateway-llama.yaml expected scheduler.trust_priority_header=false")
	}
}

func TestDefaultNewFieldValues(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  *Config
	}{
		{name: "Default()", cfg: Default()},
	} {
		if tc.cfg.Upstream.APIKey != "" {
			t.Fatalf("%s: expected default upstream.api_key=\"\", got %q", tc.name, tc.cfg.Upstream.APIKey)
		}
		if tc.cfg.Upstream.ForwardMockHeaders {
			t.Fatalf("%s: expected default upstream.forward_mock_headers=false", tc.name)
		}
		if tc.cfg.Scheduler.TrustPriorityHeader {
			t.Fatalf("%s: expected default scheduler.trust_priority_header=false", tc.name)
		}
		if err := tc.cfg.Validate(); err != nil {
			t.Fatalf("%s: Validate() failed: %v", tc.name, err)
		}
	}

	loaded, err := Load("")
	if err != nil {
		t.Fatalf("Load(\"\") failed: %v", err)
	}
	if loaded.Upstream.APIKey != "" || loaded.Upstream.ForwardMockHeaders || loaded.Scheduler.TrustPriorityHeader {
		t.Fatalf("Load(\"\") unexpected new-field defaults: api_key=%q forward_mock=%v trust_priority=%v",
			loaded.Upstream.APIKey, loaded.Upstream.ForwardMockHeaders, loaded.Scheduler.TrustPriorityHeader)
	}
}

func TestLoadEmptyAndCommentOnlyYAML(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content string
	}{
		{name: "empty", content: ""},
		{name: "comments_only", content: "# just a comment\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "cfg.yaml")
			if err := os.WriteFile(p, []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			cfg, err := Load(p)
			if err != nil {
				t.Fatalf("Load(%s) failed: %v", tc.name, err)
			}
			if cfg.Server.ListenAddr != ":8080" || cfg.Upstream.BaseURL != "http://127.0.0.1:18081" {
				t.Fatalf("unexpected defaults from empty YAML: %+v", cfg)
			}
		})
	}
}

func TestLoadNewFieldsFromYAML(t *testing.T) {
	p := filepath.Join(t.TempDir(), "cfg.yaml")
	content := `
upstream:
  base_url: "https://api.example.com/v1"
  api_key: "sk-secret-123"
  forward_mock_headers: true
scheduler:
  policy: "virtual_deadline"
  trust_priority_header: true
timeouts:
  queue_timeout_ms: 3500
ratelimit:
  enabled: true
  rpm: 120
  tpm: 50000
  reserve_completion_cap: 128
`
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.Upstream.APIKey != "sk-secret-123" {
		t.Fatalf("api_key=%q, want sk-secret-123", cfg.Upstream.APIKey)
	}
	if !cfg.Upstream.ForwardMockHeaders {
		t.Fatal("expected forward_mock_headers=true")
	}
	if !cfg.Scheduler.TrustPriorityHeader {
		t.Fatal("expected trust_priority_header=true")
	}
	if !cfg.RateLimit.Enabled || cfg.RateLimit.RPM != 120 || cfg.RateLimit.TPM != 50000 || cfg.RateLimit.ReserveCompletionCap != 128 {
		t.Fatalf("unexpected ratelimit config: %+v", cfg.RateLimit)
	}
}

func TestLoadRejectsUnknownFields(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{
			name: "top_level_typo",
			yaml: "servr:\n  listen_addr: \":8080\"\n",
		},
		{
			name: "upstream_typo",
			yaml: "upstream:\n  base_url: \"http://127.0.0.1:18081\"\n  forward_mock_header: true\n",
		},
		{
			name: "scheduler_typo",
			yaml: "scheduler:\n  trust_priority_headers: true\n",
		},
		{
			name: "ratelimit_typo",
			yaml: "ratelimit:\n  rmp: 600\n",
		},
		{
			name: "timeouts_typo",
			yaml: "timeouts:\n  queue_timeout_sec: 5\n",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "typo.yaml")
			if err := os.WriteFile(p, []byte(tc.yaml), 0o644); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(p); err == nil {
				t.Fatalf("expected KnownFields error for %s, got nil", tc.name)
			}
		})
	}
}

func TestPropagateCancelFalse(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "cfg.yaml")
	content := []byte("upstream:\n  base_url: http://127.0.0.1:18081\n  propagate_cancel: false\n")
	if err := os.WriteFile(p, content, 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(p)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.ShouldPropagateCancel() {
		t.Fatal("expected propagate_cancel=false to be preserved")
	}
}

func TestValidateRejectsBadPolicy(t *testing.T) {
	cfg := Default()
	cfg.Scheduler.Policy = "random"
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected error for invalid scheduler.policy")
	}
}

func TestValidateHardeningRules(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(*Config)
		wantErr string
	}{
		{
			name:   "default_valid",
			mutate: func(c *Config) {},
		},
		{
			name:   "shutdown_grace_zero_valid",
			mutate: func(c *Config) { c.Server.ShutdownGraceMs = 0 },
		},
		{
			name:    "shutdown_grace_negative",
			mutate:  func(c *Config) { c.Server.ShutdownGraceMs = -1 },
			wantErr: "shutdown_grace_ms",
		},
		{
			name:    "health_interval_zero",
			mutate:  func(c *Config) { c.Upstream.HealthIntervalMs = 0 },
			wantErr: "health_interval_ms",
		},
		{
			name:    "health_interval_negative",
			mutate:  func(c *Config) { c.Upstream.HealthIntervalMs = -50 },
			wantErr: "health_interval_ms",
		},
		{
			name:   "base_url_https_valid",
			mutate: func(c *Config) { c.Upstream.BaseURL = "https://api.openai.com/v1" },
		},
		{
			name:   "base_url_ipv6_valid",
			mutate: func(c *Config) { c.Upstream.BaseURL = "http://[::1]:18080" },
		},
		{
			name:    "base_url_missing_scheme",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "127.0.0.1:18080" },
			wantErr: "base_url",
		},
		{
			name:    "base_url_relative",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "/v1/chat/completions" },
			wantErr: "base_url",
		},
		{
			name:    "base_url_non_http_scheme",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "ftp://127.0.0.1:18080" },
			wantErr: "base_url",
		},
		{
			name:    "base_url_empty_host",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "http:///v1" },
			wantErr: "base_url",
		},
		{
			name:    "base_url_port_only_host",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "http://:8080" },
			wantErr: "base_url",
		},
		{
			name: "vdeadline_queue_timeout_zero_valid",
			mutate: func(c *Config) {
				c.Scheduler.Policy = "virtual_deadline"
				c.Timeouts.QueueTimeoutMs = 0
			},
		},
		{
			name: "vdeadline_queue_timeout_exact_3500_valid",
			mutate: func(c *Config) {
				c.Scheduler.Policy = "virtual_deadline"
				c.Timeouts.QueueTimeoutMs = 3500
			},
		},
		{
			name: "vdeadline_queue_timeout_below_3500_rejected",
			mutate: func(c *Config) {
				c.Scheduler.Policy = "virtual_deadline"
				c.Timeouts.QueueTimeoutMs = 3499
			},
			wantErr: "3.5s anti-starvation",
		},
		{
			name: "vdeadline_queue_timeout_small_positive_rejected",
			mutate: func(c *Config) {
				c.Scheduler.Policy = "virtual_deadline"
				c.Timeouts.QueueTimeoutMs = 500
			},
			wantErr: "3.5s anti-starvation",
		},
		{
			name: "fifo_queue_timeout_below_3500_valid",
			mutate: func(c *Config) {
				c.Scheduler.Policy = "fifo"
				c.Timeouts.QueueTimeoutMs = 800
			},
		},
		{
			name: "ratelimit_disabled_allows_zero_limits",
			mutate: func(c *Config) {
				c.RateLimit = RateLimitConfig{Enabled: false, RPM: 0, TPM: 0, ReserveCompletionCap: 0}
			},
		},
		{
			name: "ratelimit_enabled_valid",
			mutate: func(c *Config) {
				c.RateLimit = RateLimitConfig{Enabled: true, RPM: 60, TPM: 10000, ReserveCompletionCap: 128}
			},
		},
		{
			name: "ratelimit_enabled_zero_rpm",
			mutate: func(c *Config) {
				c.RateLimit = RateLimitConfig{Enabled: true, RPM: 0, TPM: 10000, ReserveCompletionCap: 128}
			},
			wantErr: "ratelimit.rpm",
		},
		{
			name: "ratelimit_enabled_zero_tpm",
			mutate: func(c *Config) {
				c.RateLimit = RateLimitConfig{Enabled: true, RPM: 60, TPM: 0, ReserveCompletionCap: 128}
			},
			wantErr: "ratelimit.tpm",
		},
		{
			name: "ratelimit_enabled_zero_cap",
			mutate: func(c *Config) {
				c.RateLimit = RateLimitConfig{Enabled: true, RPM: 60, TPM: 10000, ReserveCompletionCap: 0}
			},
			wantErr: "ratelimit.reserve_completion_cap",
		},
		{
			name: "ratelimit_enabled_cap_equals_tpm_rejected",
			mutate: func(c *Config) {
				c.RateLimit = RateLimitConfig{Enabled: true, RPM: 60, TPM: 256, ReserveCompletionCap: 256}
			},
			wantErr: "ratelimit.reserve_completion_cap",
		},
		{
			name: "ratelimit_enabled_cap_exceeds_tpm_rejected",
			mutate: func(c *Config) {
				c.RateLimit = RateLimitConfig{Enabled: true, RPM: 60, TPM: 200, ReserveCompletionCap: 256}
			},
			wantErr: "ratelimit.reserve_completion_cap",
		},
		{
			name: "ratelimit_enabled_cap_just_below_tpm_valid",
			mutate: func(c *Config) {
				c.RateLimit = RateLimitConfig{Enabled: true, RPM: 60, TPM: 257, ReserveCompletionCap: 256}
			},
		},
		{
			name:    "base_url_with_query_rejected",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "http://127.0.0.1:18080?foo=bar" },
			wantErr: "upstream.base_url",
		},
		{
			name:    "base_url_with_bare_query_rejected",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "http://127.0.0.1:18080?" },
			wantErr: "upstream.base_url",
		},
		{
			name:    "base_url_with_fragment_rejected",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "http://127.0.0.1:18080#frag" },
			wantErr: "upstream.base_url",
		},
		{
			name:    "base_url_with_bare_fragment_rejected",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "http://127.0.0.1:18080#" },
			wantErr: "upstream.base_url",
		},
		{
			name:    "base_url_with_userinfo_rejected",
			mutate:  func(c *Config) { c.Upstream.BaseURL = "http://user:pass@127.0.0.1:18080" },
			wantErr: "upstream.base_url",
		},
		{
			name:   "health_path_empty_valid",
			mutate: func(c *Config) { c.Upstream.HealthPath = "" },
		},
		{
			name:   "health_path_v1_models_valid",
			mutate: func(c *Config) { c.Upstream.HealthPath = "/v1/models" },
		},
		{
			name:    "health_path_missing_leading_slash_rejected",
			mutate:  func(c *Config) { c.Upstream.HealthPath = "health" },
			wantErr: "upstream.health_path",
		},
		{
			name:    "health_path_with_whitespace_rejected",
			mutate:  func(c *Config) { c.Upstream.HealthPath = "/health check" },
			wantErr: "upstream.health_path",
		},
		{
			name:   "listen_addr_ephemeral_valid",
			mutate: func(c *Config) { c.Server.ListenAddr = "127.0.0.1:0" },
		},
		{
			name:   "listen_addr_ipv6_valid",
			mutate: func(c *Config) { c.Server.ListenAddr = "[::1]:8080" },
		},
		{
			name:    "listen_addr_whitespace_rejected",
			mutate:  func(c *Config) { c.Server.ListenAddr = "   " },
			wantErr: "server.listen_addr",
		},
		{
			name:    "listen_addr_leading_space_rejected",
			mutate:  func(c *Config) { c.Server.ListenAddr = " :8080" },
			wantErr: "server.listen_addr",
		},
		{
			name:    "listen_addr_missing_port_rejected",
			mutate:  func(c *Config) { c.Server.ListenAddr = "127.0.0.1:" },
			wantErr: "server.listen_addr",
		},
		{
			name:    "listen_addr_no_colon_rejected",
			mutate:  func(c *Config) { c.Server.ListenAddr = "8080" },
			wantErr: "server.listen_addr",
		},
		{
			name:    "listen_addr_non_numeric_port_rejected",
			mutate:  func(c *Config) { c.Server.ListenAddr = "127.0.0.1:abc" },
			wantErr: "server.listen_addr",
		},
		{
			name:    "listen_addr_port_out_of_range_rejected",
			mutate:  func(c *Config) { c.Server.ListenAddr = "127.0.0.1:70000" },
			wantErr: "server.listen_addr",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Default()
			tc.mutate(cfg)
			err := cfg.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("expected nil error, got: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestLoadRejectsMultiDocumentAndTrailingGarbageYAML(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantErr bool
	}{
		{
			name:    "single_doc_with_leading_marker_valid",
			yaml:    "---\nserver:\n  listen_addr: \"127.0.0.1:8080\"\n",
			wantErr: false,
		},
		{
			name:    "single_doc_with_end_marker_and_comment_valid",
			yaml:    "server:\n  listen_addr: \"127.0.0.1:8080\"\n...\n# trailing comment\n",
			wantErr: false,
		},
		{
			name:    "two_documents_rejected",
			yaml:    "server:\n  listen_addr: \"127.0.0.1:8080\"\n---\nupstream:\n  base_url: \"http://127.0.0.1:18081\"\n",
			wantErr: true,
		},
		{
			name:    "two_documents_with_unknown_keys_rejected",
			yaml:    "server:\n  listen_addr: \"127.0.0.1:8080\"\n---\nbogus_key: 123\n",
			wantErr: true,
		},
		{
			name:    "empty_second_document_rejected",
			yaml:    "server:\n  listen_addr: \"127.0.0.1:8080\"\n---\n",
			wantErr: true,
		},
		{
			name:    "trailing_garbage_after_end_marker_rejected",
			yaml:    "server:\n  listen_addr: \"127.0.0.1:8080\"\n...\n: invalid: [yaml\n",
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "multi.yaml")
			if err := os.WriteFile(p, []byte(tc.yaml), 0o644); err != nil {
				t.Fatal(err)
			}
			_, err := Load(p)
			if tc.wantErr && err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("expected nil error for %s, got: %v", tc.name, err)
			}
		})
	}
}
