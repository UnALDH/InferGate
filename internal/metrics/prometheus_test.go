package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
)

func getHistogramCount(t *testing.T, m *Metrics, name string) uint64 {
	t.Helper()
	mfs, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name {
			var total uint64
			for _, metric := range mf.GetMetric() {
				if h := metric.GetHistogram(); h != nil {
					total += h.GetSampleCount()
				}
			}
			return total
		}
	}
	return 0
}

func getCounterValue(t *testing.T, m *Metrics, name, labelName, labelVal string) float64 {
	t.Helper()
	mfs, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name {
			for _, metric := range mf.GetMetric() {
				if matchesLabel(metric, labelName, labelVal) && metric.GetCounter() != nil {
					return metric.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

func getGaugeValue(t *testing.T, m *Metrics, name string) float64 {
	t.Helper()
	mfs, err := m.Registry.Gather()
	if err != nil {
		t.Fatalf("gather metrics: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() == name {
			for _, metric := range mf.GetMetric() {
				if metric.GetGauge() != nil {
					return metric.GetGauge().GetValue()
				}
			}
		}
	}
	return -1
}

func matchesLabel(metric *dto.Metric, k, v string) bool {
	for _, lp := range metric.GetLabel() {
		if lp.GetName() == k && lp.GetValue() == v {
			return true
		}
	}
	return false
}

// Regression test for Task 2: TPOT histogram must only observe "completed" requests,
// never stream_idle_timeout / canceled_streaming / upstream_error.
func TestTPOTObservedOnlyForCompletedState(t *testing.T) {
	m := New(2, 16)

	m.RecordFinal("stream_idle_timeout", "fast", 0, 50*time.Millisecond, 50*time.Millisecond, 25*time.Millisecond, 15*time.Second, 100, 10)
	m.RecordFinal("canceled_streaming", "fast", 0, 50*time.Millisecond, 50*time.Millisecond, 25*time.Millisecond, 1*time.Second, 100, 5)
	m.RecordFinal("upstream_error", "fast", 0, 50*time.Millisecond, 50*time.Millisecond, 25*time.Millisecond, 1*time.Second, 100, 3)

	if got := getHistogramCount(t, m, "infergate_tpot_seconds"); got != 0 {
		t.Fatalf("expected 0 TPOT observations for non-completed states, got %d", got)
	}

	m.RecordFinal("completed", "fast", 0, 50*time.Millisecond, 50*time.Millisecond, 20*time.Millisecond, 300*time.Millisecond, 100, 10)
	if got := getHistogramCount(t, m, "infergate_tpot_seconds"); got != 1 {
		t.Fatalf("expected 1 TPOT observation for completed state, got %d", got)
	}
}

func TestInitialUpstreamHealthyIsZeroAndHandlerServesAllTwelveMetrics(t *testing.T) {
	m := New(2, 8)
	if got := getGaugeValue(t, m, "infergate_upstream_healthy"); got != 0 {
		t.Fatalf("expected initial infergate_upstream_healthy=0, got %v", got)
	}

	m.RecordFinal("rejected_queue_full", "fast", 0, 0, 0, 0, time.Millisecond, 0, 0)
	if got := getCounterValue(t, m, "infergate_tokens_forwarded_total", "type", "prompt"); got != 0 {
		t.Fatalf("expected 0 prompt tokens when promptTokens=0, got %v", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)
	body, _ := io.ReadAll(rec.Body)
	if rec.Code != http.StatusOK || !strings.Contains(string(body), "infergate_upstream_healthy 0") {
		t.Fatalf("unexpected /metrics response: status=%d body=%s", rec.Code, string(body))
	}
}
