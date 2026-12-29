package metrics

import (
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds the gateway collectors and their Prometheus registry.
type Metrics struct {
	Registry *prometheus.Registry

	RequestsTotal          *prometheus.CounterVec
	InflightRequests       *prometheus.GaugeVec
	MaxConcurrency         prometheus.Gauge
	MaxQueueSize           prometheus.Gauge
	QueueWaitSeconds       *prometheus.HistogramVec
	TTFTSeconds            *prometheus.HistogramVec
	UpstreamTTFTSeconds    prometheus.Histogram
	TPOTSeconds            prometheus.Histogram
	E2EDurationSeconds     *prometheus.HistogramVec
	CancelPropagateSeconds *prometheus.HistogramVec
	TokensForwardedTotal   *prometheus.CounterVec
	UpstreamHealthy        prometheus.Gauge
}

func New(maxConcurrency, maxQueueSize int) *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "infergate_requests_total",
			Help: "Total requests grouped by final terminal state.",
		}, []string{"terminal_state"}),
		InflightRequests: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "infergate_inflight_requests",
			Help: "Current number of requests in each active stage.",
		}, []string{"stage"}),
		MaxConcurrency: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "infergate_max_concurrency",
			Help: "Configured maximum concurrent upstream requests.",
		}),
		MaxQueueSize: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "infergate_max_queue_size",
			Help: "Configured bounded waiting queue capacity.",
		}),
		QueueWaitSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "infergate_queue_wait_seconds",
			Help:    "Time spent waiting in the bounded queue.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		}, []string{"tier"}),
		TTFTSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "infergate_ttft_seconds",
			Help:    "End-to-end time to first token from gateway arrival.",
			Buckets: []float64{0.02, 0.05, 0.1, 0.2, 0.35, 0.5, 0.75, 1, 2, 5, 10, 15},
		}, []string{"tier"}),
		UpstreamTTFTSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "infergate_upstream_ttft_seconds",
			Help:    "Pure upstream time to first token excluding queue wait.",
			Buckets: []float64{0.02, 0.05, 0.1, 0.2, 0.35, 0.5, 0.75, 1, 2, 5, 10, 15},
		}),
		TPOTSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "infergate_tpot_seconds",
			Help:    "Average time per output chunk after the first token.",
			Buckets: []float64{0.005, 0.01, 0.015, 0.02, 0.03, 0.05, 0.08, 0.15, 0.3},
		}),
		E2EDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "infergate_e2e_duration_seconds",
			Help:    "Total end-to-end request duration by terminal state.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120},
		}, []string{"terminal_state"}),
		CancelPropagateSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "infergate_cancel_propagate_seconds",
			Help:    "Time taken to propagate cancellation, close upstream body, and stop reader goroutine.",
			Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1},
		}, []string{"source"}),
		TokensForwardedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "infergate_tokens_forwarded_total",
			Help: "Total estimated prompt and forwarded completion tokens.",
		}, []string{"type"}),
		UpstreamHealthy: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "infergate_upstream_healthy",
			Help: "Whether the upstream backend is healthy (1=healthy, 0=circuit open).",
		}),
	}

	reg.MustRegister(
		m.RequestsTotal,
		m.InflightRequests,
		m.MaxConcurrency,
		m.MaxQueueSize,
		m.QueueWaitSeconds,
		m.TTFTSeconds,
		m.UpstreamTTFTSeconds,
		m.TPOTSeconds,
		m.E2EDurationSeconds,
		m.CancelPropagateSeconds,
		m.TokensForwardedTotal,
		m.UpstreamHealthy,
	)

	m.MaxConcurrency.Set(float64(maxConcurrency))
	m.MaxQueueSize.Set(float64(maxQueueSize))
	m.InflightRequests.WithLabelValues("queued").Set(0)
	m.InflightRequests.WithLabelValues("running").Set(0)
	m.UpstreamHealthy.Set(0)
	// Initialize empty label series WITHOUT calling Observe(0), so histograms have count=0 until real traffic arrives!
	_, _ = m.RequestsTotal.GetMetricWithLabelValues("completed")
	_, _ = m.QueueWaitSeconds.GetMetricWithLabelValues("fast")
	_, _ = m.TTFTSeconds.GetMetricWithLabelValues("fast")
	_, _ = m.E2EDurationSeconds.GetMetricWithLabelValues("completed")
	_, _ = m.CancelPropagateSeconds.GetMetricWithLabelValues("client_disconnect")
	_, _ = m.TokensForwardedTotal.GetMetricWithLabelValues("prompt")
	_, _ = m.TokensForwardedTotal.GetMetricWithLabelValues("completion")

	return m
}

func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}

func (m *Metrics) RecordFinal(termState, tier string, queueWait, ttft, upTTFT, tpot, e2e time.Duration, promptTokens, completionTokens int64) {
	m.RequestsTotal.WithLabelValues(termState).Inc()
	m.E2EDurationSeconds.WithLabelValues(termState).Observe(e2e.Seconds())
	if queueWait > 0 {
		m.QueueWaitSeconds.WithLabelValues(tier).Observe(queueWait.Seconds())
	}
	if ttft > 0 {
		m.TTFTSeconds.WithLabelValues(tier).Observe(ttft.Seconds())
	}
	if upTTFT > 0 {
		m.UpstreamTTFTSeconds.Observe(upTTFT.Seconds())
	}
	if termState == "completed" && tpot > 0 {
		m.TPOTSeconds.Observe(tpot.Seconds())
	}
	if promptTokens > 0 {
		m.TokensForwardedTotal.WithLabelValues("prompt").Add(float64(promptTokens))
	}
	if completionTokens > 0 {
		m.TokensForwardedTotal.WithLabelValues("completion").Add(float64(completionTokens))
	}
}
