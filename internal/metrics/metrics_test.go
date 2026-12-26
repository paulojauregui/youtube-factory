package metrics

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// TestRegistryRenderAllMetricsAndDeterministicOrder verifies all five metric
// families emit valid Prometheus 0.0.4 syntax with cumulative histogram counts
// and deterministic lexicographical ordering.
//
// Pre-conditions: none.
// Post-conditions: every required # HELP, # TYPE, bucket, sum, count, counter,
// and gauge line matches exact expected values and ordering across repeated
// renders.
func TestRegistryRenderAllMetricsAndDeterministicOrder(t *testing.T) {
	reg := NewRegistry(
		WithStageDurationBuckets([]float64{10, 1, 1, -5, math.NaN(), math.Inf(1), 5}),
		WithAlignerWERBuckets([]float64{0.2, 0.05}),
	)

	reg.ObserveStageDuration("video", 12.5)
	reg.ObserveStageDuration("audio", 0.5)
	reg.ObserveStageDuration("audio", 5.0)
	reg.ObserveStageDuration("audio", 2.0)

	reg.ObserveAlignerWER(0.03125)
	reg.ObserveAlignerWER(0.125)
	reg.ObserveAlignerWER(0.5)

	reg.IncDiscoveryError("z-channel", "rss")
	reg.AddDiscoveryErrors("a-channel", "reddit", 3)
	reg.IncDiscoveryError("a-channel", "hn")

	reg.SetRunsByState("RENDERING_VIDEO", 2)
	reg.SetRunsByState("AWAITING_FINAL_REVIEW", 4)
	reg.SetGPUWorkerUp(true)

	want := strings.Join([]string{
		"# HELP yt_factory_aligner_wer_ratio Distribution of forced-aligner word error rate (WER) ratios.",
		"# TYPE yt_factory_aligner_wer_ratio histogram",
		`yt_factory_aligner_wer_ratio_bucket{le="0.05"} 1`,
		`yt_factory_aligner_wer_ratio_bucket{le="0.2"} 2`,
		`yt_factory_aligner_wer_ratio_bucket{le="+Inf"} 3`,
		"yt_factory_aligner_wer_ratio_sum 0.65625",
		"yt_factory_aligner_wer_ratio_count 3",
		"# HELP yt_factory_discovery_errors_total Total number of discovery feed errors by channel and source.",
		"# TYPE yt_factory_discovery_errors_total counter",
		`yt_factory_discovery_errors_total{channel="a-channel",source="hn"} 1`,
		`yt_factory_discovery_errors_total{channel="a-channel",source="reddit"} 3`,
		`yt_factory_discovery_errors_total{channel="z-channel",source="rss"} 1`,
		"# HELP yt_factory_gpu_worker_up Health status of the GPU worker (1 when up, 0 when down).",
		"# TYPE yt_factory_gpu_worker_up gauge",
		"yt_factory_gpu_worker_up 1",
		"# HELP yt_factory_runs_by_state Current number of workflow runs in each lifecycle state.",
		"# TYPE yt_factory_runs_by_state gauge",
		`yt_factory_runs_by_state{state="AWAITING_FINAL_REVIEW"} 4`,
		`yt_factory_runs_by_state{state="RENDERING_VIDEO"} 2`,
		"# HELP yt_factory_stage_duration_seconds Duration of pipeline stages in seconds.",
		"# TYPE yt_factory_stage_duration_seconds histogram",
		`yt_factory_stage_duration_seconds_bucket{stage="audio",le="1"} 1`,
		`yt_factory_stage_duration_seconds_bucket{stage="audio",le="5"} 3`,
		`yt_factory_stage_duration_seconds_bucket{stage="audio",le="10"} 3`,
		`yt_factory_stage_duration_seconds_bucket{stage="audio",le="+Inf"} 3`,
		`yt_factory_stage_duration_seconds_sum{stage="audio"} 7.5`,
		`yt_factory_stage_duration_seconds_count{stage="audio"} 3`,
		`yt_factory_stage_duration_seconds_bucket{stage="video",le="1"} 0`,
		`yt_factory_stage_duration_seconds_bucket{stage="video",le="5"} 0`,
		`yt_factory_stage_duration_seconds_bucket{stage="video",le="10"} 0`,
		`yt_factory_stage_duration_seconds_bucket{stage="video",le="+Inf"} 1`,
		`yt_factory_stage_duration_seconds_sum{stage="video"} 12.5`,
		`yt_factory_stage_duration_seconds_count{stage="video"} 1`,
		"",
	}, "\n")

	got := reg.Render()
	if got != want {
		t.Fatalf("Render() mismatch:\ngot:\n%s\nwant:\n%s", got, want)
	}
	if second := reg.Render(); second != got {
		t.Fatalf("Render() is not deterministic across repeated calls")
	}
}

// TestLabelValueEscaping verifies Prometheus 0.0.4 escaping for backslashes,
// double quotes, and newlines both directly and inside rendered series.
//
// Pre-conditions: none.
// Post-conditions: raw control/quote/backslash sequences are escaped without
// corrupting surrounding text or introducing unescaped line breaks.
func TestLabelValueEscaping(t *testing.T) {
	raw := "line1\\path\n\"quoted\""
	wantEscaped := `line1\\path\n\"quoted\"`
	if got := EscapeLabelValue(raw); got != wantEscaped {
		t.Fatalf("EscapeLabelValue(%q) = %q, want %q", raw, got, wantEscaped)
	}

	reg := NewRegistry(WithStageDurationBuckets([]float64{1}))
	reg.ObserveStageDuration(raw, 0.5)
	reg.IncDiscoveryError(`chan"a`, "src\\b\nc")
	reg.SetRunsByState("STATE\n\"X\"", 7)

	out := reg.Render()
	for _, wantSubstr := range []string{
		`yt_factory_stage_duration_seconds_count{stage="line1\\path\n\"quoted\""} 1`,
		`yt_factory_discovery_errors_total{channel="chan\"a",source="src\\b\nc"} 1`,
		`yt_factory_runs_by_state{state="STATE\n\"X\""} 7`,
	} {
		if !strings.Contains(out, wantSubstr) {
			t.Fatalf("Render() missing escaped line %q\nfull output:\n%s", wantSubstr, out)
		}
	}
}

// TestInvalidInputsIgnored verifies that empty labels, negative values, NaN,
// and Inf never corrupt registry state or produce invalid exposition output.
//
// Pre-conditions: none.
// Post-conditions: invalid inputs are silently discarded and valid default
// series remain clean.
func TestInvalidInputsIgnored(t *testing.T) {
	reg := NewRegistry(
		WithStageDurationBuckets([]float64{-1, math.NaN()}),
		WithAlignerWERBuckets(nil),
	)

	reg.ObserveStageDuration("", 1.0)
	reg.ObserveStageDuration("script", -0.1)
	reg.ObserveStageDuration("script", math.NaN())
	reg.ObserveStageDuration("script", math.Inf(1))

	reg.ObserveAlignerWER(-0.01)
	reg.ObserveAlignerWER(math.NaN())
	reg.ObserveAlignerWER(math.Inf(-1))

	reg.IncDiscoveryError("", "rss")
	reg.IncDiscoveryError("ch", "")
	reg.SetRunsByState("", 1)
	reg.SetRunsByState("FAILED", -2)
	reg.SetGPUWorkerUp(false)

	out := reg.Render()
	if strings.Contains(out, "NaN") || strings.Contains(out, `stage="script"`) {
		t.Fatalf("invalid inputs leaked into Render() output:\n%s", out)
	}
	if !strings.Contains(out, "yt_factory_aligner_wer_ratio_count 0\n") {
		t.Fatalf("expected zero aligner WER count:\n%s", out)
	}
	if !strings.Contains(out, "yt_factory_gpu_worker_up 0\n") {
		t.Fatalf("expected gpu worker gauge 0:\n%s", out)
	}
	if _, err := reg.WriteTo(nil); err == nil {
		t.Fatalf("WriteTo(nil) = nil, want error")
	}
}

// TestHTTPHandler verifies Content-Type, status codes, HEAD handling, and
// method enforcement for Registry.Handler.
//
// Pre-conditions: none.
// Post-conditions: GET returns 200 with Prometheus 0.0.4 Content-Type and
// # HELP/# TYPE lines; HEAD returns 200 with empty body; POST returns 405.
func TestHTTPHandler(t *testing.T) {
	reg := NewRegistry()
	reg.SetGPUWorkerUp(true)
	h := reg.Handler()

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != ContentType {
		t.Fatalf("Content-Type = %q, want %q", ct, ContentType)
	}
	body := rec.Body.String()
	for _, metric := range []string{
		MetricStageDurationSeconds,
		MetricAlignerWERRatio,
		MetricDiscoveryErrorsTotal,
		MetricRunsByState,
		MetricGPUWorkerUp,
	} {
		if !strings.Contains(body, "# HELP "+metric+" ") {
			t.Fatalf("missing # HELP for %s", metric)
		}
		if !strings.Contains(body, "# TYPE "+metric+" ") {
			t.Fatalf("missing # TYPE for %s", metric)
		}
	}

	headRec := httptest.NewRecorder()
	headReq := httptest.NewRequest(http.MethodHead, "/metrics", nil)
	h.ServeHTTP(headRec, headReq)
	if headRec.Code != http.StatusOK {
		t.Fatalf("HEAD /metrics status = %d, want 200", headRec.Code)
	}
	if headRec.Body.Len() != 0 {
		t.Fatalf("HEAD /metrics body len = %d, want 0", headRec.Body.Len())
	}

	postRec := httptest.NewRecorder()
	postReq := httptest.NewRequest(http.MethodPost, "/metrics", nil)
	h.ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /metrics status = %d, want 405", postRec.Code)
	}
	if allow := postRec.Header().Get("Allow"); allow != "GET, HEAD" {
		t.Fatalf("Allow = %q, want %q", allow, "GET, HEAD")
	}
}

// TestRegistryConcurrency exercises concurrent writes and scrapes under the
// Go race detector.
//
// Pre-conditions: executed with go test -race.
// Post-conditions: no data races occur and total observed counts match exact
// goroutine work.
func TestRegistryConcurrency(t *testing.T) {
	reg := NewRegistry()
	const workers = 8
	const iters = 50

	var wg sync.WaitGroup
	for g := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			stage := fmt.Sprintf("stage_%d", id%3)
			for i := range iters {
				reg.ObserveStageDuration(stage, float64(i)*0.25)
				reg.ObserveAlignerWER(0.05)
				reg.IncDiscoveryError("tech", "rss")
				reg.SetRunsByState("FAILED", int64(i))
				reg.SetGPUWorkerUp(i%2 == 0)
				_ = reg.Render()
			}
		}(g)
	}
	wg.Wait()

	out := reg.Render()
	wantWERCount := fmt.Sprintf("yt_factory_aligner_wer_ratio_count %d\n", workers*iters)
	if !strings.Contains(out, wantWERCount) {
		t.Fatalf("missing %q in output:\n%s", wantWERCount, out)
	}
	wantErrCount := fmt.Sprintf(`yt_factory_discovery_errors_total{channel="tech",source="rss"} %d`, workers*iters)
	if !strings.Contains(out, wantErrCount) {
		t.Fatalf("missing %q in output:\n%s", wantErrCount, out)
	}
}
