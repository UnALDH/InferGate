package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const virtualDeadlineAntiStarvationMs = 3500

type Config struct {
	Server    ServerConfig    `yaml:"server"`
	Upstream  UpstreamConfig  `yaml:"upstream"`
	Scheduler SchedulerConfig `yaml:"scheduler"`
	Timeouts  TimeoutsConfig  `yaml:"timeouts"`
	RateLimit RateLimitConfig `yaml:"ratelimit"`
}

type ServerConfig struct {
	ListenAddr      string `yaml:"listen_addr"`
	ShutdownGraceMs int    `yaml:"shutdown_grace_ms"`
}

type UpstreamConfig struct {
	BaseURL            string `yaml:"base_url"`
	APIKey             string `yaml:"api_key"`
	ForwardMockHeaders bool   `yaml:"forward_mock_headers"`
	HealthPath         string `yaml:"health_path"`
	HealthIntervalMs   int    `yaml:"health_interval_ms"`
	UnhealthyThreshold int    `yaml:"unhealthy_threshold"`
	PropagateCancel    *bool  `yaml:"propagate_cancel"`
}

type SchedulerConfig struct {
	Policy              string `yaml:"policy"`
	MaxConcurrency      int    `yaml:"max_concurrency"`
	MaxQueueSize        int    `yaml:"max_queue_size"`
	TrustPriorityHeader bool   `yaml:"trust_priority_header"`
}

type TimeoutsConfig struct {
	QueueTimeoutMs      int `yaml:"queue_timeout_ms"`
	TTFTTimeoutMs       int `yaml:"ttft_timeout_ms"`
	StreamIdleTimeoutMs int `yaml:"stream_idle_timeout_ms"`
	MaxRequestTimeoutMs int `yaml:"max_request_timeout_ms"`
}

type RateLimitConfig struct {
	Enabled              bool `yaml:"enabled"`
	RPM                  int  `yaml:"rpm"`
	TPM                  int  `yaml:"tpm"`
	ReserveCompletionCap int  `yaml:"reserve_completion_cap"`
}

func boolPtr(v bool) *bool { return &v }

func Default() *Config {
	return &Config{
		Server: ServerConfig{
			ListenAddr:      ":8080",
			ShutdownGraceMs: 5000,
		},
		Upstream: UpstreamConfig{
			BaseURL:            "http://127.0.0.1:18081",
			APIKey:             "",
			ForwardMockHeaders: false,
			HealthPath:         "/health",
			HealthIntervalMs:   2000,
			UnhealthyThreshold: 3,
			PropagateCancel:    boolPtr(true),
		},
		Scheduler: SchedulerConfig{
			Policy:              "fifo",
			MaxConcurrency:      2,
			MaxQueueSize:        16,
			TrustPriorityHeader: false,
		},
		Timeouts: TimeoutsConfig{
			QueueTimeoutMs:      5000,
			TTFTTimeoutMs:       10000,
			StreamIdleTimeoutMs: 10000,
			MaxRequestTimeoutMs: 120000,
		},
		RateLimit: RateLimitConfig{
			Enabled:              false,
			RPM:                  600,
			TPM:                  200000,
			ReserveCompletionCap: 256,
		},
	}
}

func Load(path string) (*Config, error) {
	cfg := Default()
	if path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read config %q: %w", path, err)
		}
		dec := yaml.NewDecoder(bytes.NewReader(data))
		dec.KnownFields(true)
		err = dec.Decode(cfg)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, fmt.Errorf("parse config %q: %w", path, err)
		}
		if err == nil {
			var extra any
			if trailingErr := dec.Decode(&extra); !errors.Is(trailingErr, io.EOF) {
				if trailingErr != nil {
					return nil, fmt.Errorf("parse config %q: trailing content: %w", path, trailingErr)
				}
				return nil, fmt.Errorf("parse config %q: multiple YAML documents are not allowed", path)
			}
		}
	}
	if envURL := os.Getenv("INFERGATE_UPSTREAM_URL"); envURL != "" {
		cfg.Upstream.BaseURL = envURL
	}
	if envAddr := os.Getenv("INFERGATE_LISTEN_ADDR"); envAddr != "" {
		cfg.Server.ListenAddr = envAddr
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) Validate() error {
	if c.Server.ListenAddr == "" {
		return fmt.Errorf("server.listen_addr must not be empty")
	}
	if strings.TrimSpace(c.Server.ListenAddr) != c.Server.ListenAddr {
		return fmt.Errorf("server.listen_addr must not contain leading or trailing whitespace, got %q", c.Server.ListenAddr)
	}
	host, port, err := net.SplitHostPort(c.Server.ListenAddr)
	if err != nil || port == "" || strings.ContainsAny(host, " \t\r\n") || strings.ContainsAny(port, " \t\r\n") {
		return fmt.Errorf("server.listen_addr must be a valid host:port, got %q", c.Server.ListenAddr)
	}
	if portNum, perr := strconv.Atoi(port); perr != nil || portNum < 0 || portNum > 65535 {
		return fmt.Errorf("server.listen_addr must specify a valid port (0-65535), got %q", c.Server.ListenAddr)
	}
	if c.Server.ShutdownGraceMs < 0 {
		return fmt.Errorf("server.shutdown_grace_ms must be >= 0")
	}
	if c.Upstream.BaseURL == "" {
		return fmt.Errorf("upstream.base_url must not be empty")
	}
	u, err := url.Parse(c.Upstream.BaseURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.Hostname() == "" {
		return fmt.Errorf("upstream.base_url must be a valid absolute http(s) URL, got %q", c.Upstream.BaseURL)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(c.Upstream.BaseURL, "#") || u.User != nil {
		return fmt.Errorf("upstream.base_url must not contain query, fragment, or userinfo, got %q", c.Upstream.BaseURL)
	}
	if c.Upstream.HealthPath != "" && (!strings.HasPrefix(c.Upstream.HealthPath, "/") || strings.ContainsAny(c.Upstream.HealthPath, " \t\r\n")) {
		return fmt.Errorf("upstream.health_path must be empty or start with '/', got %q", c.Upstream.HealthPath)
	}
	if c.Upstream.HealthIntervalMs <= 0 {
		return fmt.Errorf("upstream.health_interval_ms must be > 0")
	}
	if c.Upstream.PropagateCancel == nil {
		c.Upstream.PropagateCancel = boolPtr(true)
	}
	if c.Upstream.UnhealthyThreshold < 1 {
		return fmt.Errorf("upstream.unhealthy_threshold must be >= 1")
	}
	if c.Scheduler.Policy != "fifo" && c.Scheduler.Policy != "virtual_deadline" {
		return fmt.Errorf("scheduler.policy must be fifo or virtual_deadline, got %q", c.Scheduler.Policy)
	}
	if c.Scheduler.MaxConcurrency < 1 {
		return fmt.Errorf("scheduler.max_concurrency must be >= 1")
	}
	if c.Scheduler.MaxQueueSize < 0 {
		return fmt.Errorf("scheduler.max_queue_size must be >= 0")
	}
	if c.Timeouts.QueueTimeoutMs < 0 || c.Timeouts.TTFTTimeoutMs < 0 ||
		c.Timeouts.StreamIdleTimeoutMs < 0 || c.Timeouts.MaxRequestTimeoutMs < 0 {
		return fmt.Errorf("timeout values must be >= 0")
	}
	if c.Scheduler.Policy == "virtual_deadline" &&
		c.Timeouts.QueueTimeoutMs > 0 && c.Timeouts.QueueTimeoutMs < virtualDeadlineAntiStarvationMs {
		return fmt.Errorf(
			"timeouts.queue_timeout_ms (%d) must be 0 or >= %d when scheduler.policy is virtual_deadline (heavy tier uses a 3.5s anti-starvation offset)",
			c.Timeouts.QueueTimeoutMs, virtualDeadlineAntiStarvationMs,
		)
	}
	if c.RateLimit.Enabled {
		if c.RateLimit.RPM <= 0 {
			return fmt.Errorf("ratelimit.rpm must be > 0 when ratelimit.enabled is true")
		}
		if c.RateLimit.TPM <= 0 {
			return fmt.Errorf("ratelimit.tpm must be > 0 when ratelimit.enabled is true")
		}
		if c.RateLimit.ReserveCompletionCap <= 0 {
			return fmt.Errorf("ratelimit.reserve_completion_cap must be > 0 when ratelimit.enabled is true")
		}
		if c.RateLimit.ReserveCompletionCap >= c.RateLimit.TPM {
			return fmt.Errorf("ratelimit.reserve_completion_cap (%d) must be < ratelimit.tpm (%d) when ratelimit.enabled is true",
				c.RateLimit.ReserveCompletionCap, c.RateLimit.TPM)
		}
	}
	return nil
}

func (c *Config) ShouldPropagateCancel() bool {
	return c.Upstream.PropagateCancel == nil || *c.Upstream.PropagateCancel
}

func (t TimeoutsConfig) QueueTimeout() time.Duration {
	return time.Duration(t.QueueTimeoutMs) * time.Millisecond
}
func (t TimeoutsConfig) TTFTTimeout() time.Duration {
	return time.Duration(t.TTFTTimeoutMs) * time.Millisecond
}
func (t TimeoutsConfig) StreamIdleTimeout() time.Duration {
	return time.Duration(t.StreamIdleTimeoutMs) * time.Millisecond
}
func (t TimeoutsConfig) MaxRequestTimeout() time.Duration {
	return time.Duration(t.MaxRequestTimeoutMs) * time.Millisecond
}
