package script

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

const (
	genTestModel     = "nvidia/Qwen3.8-Flash-Next-FP4-Local"
	genTestAPIKey    = "secret-token"
	genTestNiche     = "tech-news"
	genTestTopic     = "Local AI chips ship this quarter"
	genTestSummary   = "Three vendors announce edge inference accelerators for consumer hardware."
	genTestChatPath  = "/v1/chat/completions"
	genTestWantCalls = int32(2)
)

// genTestChatMessage mirrors a single chat message in the OpenAI-compatible
// request body emitted by Generator.
//
// Pre-conditions: none; it is a decoding target only.
// Post-conditions: Role and Content hold the serialized values sent by the
// generator, defaulting to the empty string when absent.
type genTestChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// genTestChatRequest mirrors the subset of the chat completion request body
// asserted by these tests.
//
// Pre-conditions: none; it is a decoding target only.
// Post-conditions: fields hold the decoded JSON values, with zero values for
// any missing key.
type genTestChatRequest struct {
	Model              string               `json:"model"`
	Temperature        float64              `json:"temperature"`
	MaxTokens          int                  `json:"max_tokens"`
	Messages           []genTestChatMessage `json:"messages"`
	ChatTemplateKwargs map[string]any       `json:"chat_template_kwargs"`
}

// wrapVLLMContent serializes content into the minimal OpenAI-compatible chat
// completion envelope consumed by Generator.
//
// Pre-conditions: t is a live *testing.T owned by the calling test; content is
// the raw assistant message text (valid or invalid JSON as needed).
// Post-conditions: returns the JSON bytes for
// {"choices":[{"message":{"content":content}}]} so that
// generator_errors_test.go can reuse the same envelope. On a serialization
// failure it reports via t.Errorf and returns an empty-content envelope rather
// than failing the calling goroutine.
func wrapVLLMContent(t *testing.T, content string) []byte {
	t.Helper()

	type message struct {
		Content string `json:"content"`
	}
	type choice struct {
		Message message `json:"message"`
	}
	payload := struct {
		Choices []choice `json:"choices"`
	}{Choices: []choice{{Message: message{Content: content}}}}

	encoded, err := json.Marshal(payload)
	if err != nil {
		t.Errorf("wrapVLLMContent: marshal content: %v", err)
		return []byte(`{"choices":[{"message":{"content":""}}]}`)
	}
	return encoded
}

// genTestValidScript builds a schema-valid script carrying the required tag.
//
// Pre-conditions: sceneCount and durationPerScene are the same values accepted
// by newSchemaTestScript.
// Post-conditions: the returned script has the test niche and always includes
// ShortsTag, so validation accepts it.
func genTestValidScript(sceneCount, durationPerScene int) *ShortScript {
	script := newSchemaTestScript(sceneCount, durationPerScene)
	if script == nil {
		return nil
	}
	script.Niche = genTestNiche

	hasShorts := false
	for _, tag := range script.Tags {
		if tag == ShortsTag {
			hasShorts = true
			break
		}
	}
	if !hasShorts {
		script.Tags = append(script.Tags, ShortsTag)
	}
	return script
}

// genTestInvalidScript builds a script that fails schema validation because it
// omits ShortsTag and totals 25 seconds.
//
// Pre-conditions: none.
// Post-conditions: the returned script has 5 scenes of 5 seconds each and tags
// without ShortsTag.
func genTestInvalidScript() *ShortScript {
	script := newSchemaTestScript(5, 5)
	if script == nil {
		return nil
	}
	script.Niche = genTestNiche
	script.Tags = []string{"tech"}
	return script
}

// genTestMarshalScript encodes a script for use as assistant message content.
//
// Pre-conditions: t is the owning test and script is non-nil.
// Post-conditions: returns JSON that decodes back into the same script, or
// fails the test when encoding is impossible.
func genTestMarshalScript(t *testing.T, script *ShortScript) string {
	t.Helper()

	if script == nil {
		t.Fatal("genTestMarshalScript: script must not be nil")
	}
	encoded, err := json.Marshal(script)
	if err != nil {
		t.Fatalf("genTestMarshalScript: %v", err)
	}
	return string(encoded)
}

// genTestNewGenerator wires a generator to the given base URL.
//
// Pre-conditions: baseURL is the URL of a running httptest server.
// Post-conditions: returns a usable Generator or fails the test.
func genTestNewGenerator(t *testing.T, baseURL string, opts ...Option) *Generator {
	t.Helper()

	generator, err := NewGenerator(config.VLLMConfig{URL: baseURL, Model: genTestModel}, opts...)
	if err != nil {
		t.Fatalf("NewGenerator: %v", err)
	}
	if generator == nil {
		t.Fatal("NewGenerator: returned nil generator")
	}
	return generator
}

// genTestRequest returns the canonical generation request used by these tests.
//
// Pre-conditions: none.
// Post-conditions: Topic, Summary and Niche are populated; BrandTokens is nil.
func genTestRequest() GenerateRequest {
	return GenerateRequest{
		Topic:       genTestTopic,
		Summary:     genTestSummary,
		Niche:       genTestNiche,
		BrandTokens: nil,
	}
}

// TestGenerator_DefaultBudgetsAndHTTPTimeouts pins the default completion
// budget and the hardened default HTTP client timeouts.
//
// Pre-conditions: none; the test builds its own Generator through
// NewGenerator without a WithHTTPClient override, so the default transport and
// the documented timeout constants are exercised.
//
// Post-conditions: DefaultMaxTokens equals 32768; the constructed Generator
// carries maxTokens 32768, a non-nil httpClient whose overall Timeout is 630s,
// and an *http.Transport whose ResponseHeaderTimeout is 600s, so the overall
// client timeout stays strictly above the response header timeout.
func TestGenerator_DefaultBudgetsAndHTTPTimeouts(t *testing.T) {
	t.Parallel()

	if got, want := DefaultMaxTokens, 32768; got != want {
		t.Errorf("DefaultMaxTokens = %d, want %d", got, want)
	}

	g, err := NewGenerator(config.VLLMConfig{URL: "http://localhost:8000", Model: genTestModel})
	if err != nil {
		t.Fatalf("NewGenerator: %v", err)
	}
	if g == nil {
		t.Fatal("NewGenerator: returned nil generator")
	}

	if got, want := g.maxTokens, 32768; got != want {
		t.Errorf("g.maxTokens = %d, want %d", got, want)
	}
	if g.httpClient == nil {
		t.Fatal("g.httpClient = nil, want hardened default client")
	}
	if got, want := g.httpClient.Timeout, 630*time.Second; got != want {
		t.Errorf("g.httpClient.Timeout = %v, want %v", got, want)
	}

	tr, ok := g.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("g.httpClient.Transport type = %T, want *http.Transport", g.httpClient.Transport)
	}
	if got, want := tr.ResponseHeaderTimeout, 600*time.Second; got != want {
		t.Errorf("ResponseHeaderTimeout = %v, want %v", got, want)
	}
}

func TestGeneratorGenerateHappyPath(t *testing.T) {
	t.Parallel()

	validBody := genTestMarshalScript(t, genTestValidScript(5, 6))

	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempt := atomic.AddInt32(&attempts, 1)

		if r.Method != http.MethodPost {
			t.Errorf("attempt %d: method = %q, want %q", attempt, r.Method, http.MethodPost)
		}
		if r.URL.Path != genTestChatPath {
			t.Errorf("attempt %d: path = %q, want %q", attempt, r.URL.Path, genTestChatPath)
		}
		if got := r.Header.Get("Content-Type"); !strings.Contains(got, "application/json") {
			t.Errorf("attempt %d: Content-Type = %q, want application/json", attempt, got)
		}
		if got := r.Header.Get("Accept"); !strings.Contains(got, "application/json") {
			t.Errorf("attempt %d: Accept = %q, want application/json", attempt, got)
		}
		if got, want := r.Header.Get("Authorization"), "Bearer "+genTestAPIKey; got != want {
			t.Errorf("attempt %d: Authorization = %q, want %q", attempt, got, want)
		}

		var payload genTestChatRequest
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Errorf("attempt %d: decode request body: %v", attempt, err)
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		if payload.Model != genTestModel {
			t.Errorf("attempt %d: model = %q, want %q", attempt, payload.Model, genTestModel)
		}
		if payload.Temperature != DefaultTemperature {
			t.Errorf("attempt %d: temperature = %v, want %v", attempt, payload.Temperature, DefaultTemperature)
		}
		if payload.MaxTokens != DefaultMaxTokens {
			t.Errorf("attempt %d: max_tokens = %d, want %d", attempt, payload.MaxTokens, DefaultMaxTokens)
		}
		if len(payload.Messages) != 2 {
			t.Errorf("attempt %d: len(messages) = %d, want 2", attempt, len(payload.Messages))
		}
		enableThinking, ok := payload.ChatTemplateKwargs["enable_thinking"]
		if !ok {
			t.Errorf("attempt %d: chat_template_kwargs missing enable_thinking", attempt)
		} else if enableThinking != DefaultEnableThinking {
			t.Errorf("attempt %d: enable_thinking = %v, want %v", attempt, enableThinking, DefaultEnableThinking)
		}

		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write(wrapVLLMContent(t, validBody)); err != nil {
			t.Errorf("attempt %d: write response: %v", attempt, err)
		}
	}))
	defer server.Close()

	generator := genTestNewGenerator(t, server.URL, WithAPIKey(genTestAPIKey))
	if got := generator.EnableThinking(); got != DefaultEnableThinking {
		t.Errorf("EnableThinking() = %v, want %v", got, DefaultEnableThinking)
	}
	script, err := generator.Generate(context.Background(), genTestRequest())
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if script == nil {
		t.Fatal("Generate: returned nil script")
	}
	if got := atomic.LoadInt32(&attempts); got != 1 {
		t.Errorf("requests = %d, want 1", got)
	}
	if script.Niche != genTestNiche {
		t.Errorf("Niche = %q, want %q", script.Niche, genTestNiche)
	}
	if script.Model != genTestModel {
		t.Errorf("Model = %q, want %q", script.Model, genTestModel)
	}
	if script.SchemaVersion != CurrentSchemaVersion {
		t.Errorf("SchemaVersion = %d, want %d", script.SchemaVersion, CurrentSchemaVersion)
	}
	if got := script.TotalDurationSec(); got != 30 {
		t.Errorf("TotalDurationSec() = %d, want 30", got)
	}

	t.Run("without_api_key_omits_authorization", func(t *testing.T) {
		t.Parallel()

		var (
			anonymousAttempts int32
			gotAuthorization  atomic.Value
		)
		anonymous := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&anonymousAttempts, 1)
			gotAuthorization.Store(r.Header.Get("Authorization"))

			var payload genTestChatRequest
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				t.Errorf("decode request body: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(wrapVLLMContent(t, validBody)); err != nil {
				t.Errorf("write response: %v", err)
			}
		}))
		defer anonymous.Close()

		generator := genTestNewGenerator(t, anonymous.URL)
		script, err := generator.Generate(context.Background(), genTestRequest())
		if err != nil {
			t.Fatalf("Generate without API key: %v", err)
		}
		if script == nil {
			t.Fatal("Generate without API key: returned nil script")
		}
		if got := atomic.LoadInt32(&anonymousAttempts); got != 1 {
			t.Errorf("requests = %d, want 1", got)
		}
		stored, ok := gotAuthorization.Load().(string)
		if !ok {
			t.Fatal("Authorization header was never captured")
		}
		if stored != "" {
			t.Errorf("Authorization = %q, want empty", stored)
		}
	})
}

// TestGenerator_WithEnableThinking verifies the Qwen3 reasoning toggle.
//
// Pre-conditions: none; the test owns its httptest servers and generators.
// Post-conditions: for each configuration the Generator getter
// EnableThinking and the outbound chat_template_kwargs.enable_thinking value
// both match the expected setting, covering the DefaultEnableThinking default,
// an explicit WithEnableThinking(false) override and an explicit
// WithEnableThinking(true) override. A nil receiver must also report
// DefaultEnableThinking without panicking.
func TestGenerator_WithEnableThinking(t *testing.T) {
	t.Parallel()

	validBody := genTestMarshalScript(t, genTestValidScript(5, 6))

	tests := []struct {
		name    string
		opts    []Option
		wantGet bool
		wantSet bool
	}{
		{name: "default_enabled", opts: nil, wantGet: DefaultEnableThinking, wantSet: DefaultEnableThinking},
		{name: "explicitly_disabled", opts: []Option{WithEnableThinking(false)}, wantGet: false, wantSet: false},
		{name: "explicitly_enabled", opts: []Option{WithEnableThinking(true)}, wantGet: true, wantSet: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var (
				attempts  int32
				gotToggle atomic.Value
			)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&attempts, 1)

				var payload genTestChatRequest
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Errorf("decode request body: %v", err)
					http.Error(w, "bad request", http.StatusBadRequest)
					return
				}
				enableThinking, ok := payload.ChatTemplateKwargs["enable_thinking"]
				if !ok {
					t.Error("chat_template_kwargs missing enable_thinking")
				} else {
					gotToggle.Store(enableThinking)
				}

				w.Header().Set("Content-Type", "application/json")
				if _, err := w.Write(wrapVLLMContent(t, validBody)); err != nil {
					t.Errorf("write response: %v", err)
				}
			}))
			defer server.Close()

			opts := append([]Option{WithAPIKey(genTestAPIKey)}, tc.opts...)
			generator := genTestNewGenerator(t, server.URL, opts...)
			if got := generator.EnableThinking(); got != tc.wantGet {
				t.Errorf("EnableThinking() = %v, want %v", got, tc.wantGet)
			}

			script, err := generator.Generate(context.Background(), genTestRequest())
			if err != nil {
				t.Fatalf("Generate: %v", err)
			}
			if script == nil {
				t.Fatal("Generate: returned nil script")
			}
			if got := atomic.LoadInt32(&attempts); got != 1 {
				t.Errorf("requests = %d, want 1", got)
			}

			stored, ok := gotToggle.Load().(bool)
			if !ok {
				t.Fatal("chat_template_kwargs enable_thinking was never captured as a bool")
			}
			if stored != tc.wantSet {
				t.Errorf("chat_template_kwargs enable_thinking = %v, want %v", stored, tc.wantSet)
			}
		})
	}

	t.Run("nil_receiver_reports_default", func(t *testing.T) {
		t.Parallel()

		var nilGenerator *Generator
		if got := nilGenerator.EnableThinking(); got != DefaultEnableThinking {
			t.Errorf("(*Generator)(nil).EnableThinking() = %v, want %v", got, DefaultEnableThinking)
		}
	})
}

func TestGeneratorRepairJSONAndSchema(t *testing.T) {
	t.Parallel()

	validBody := genTestMarshalScript(t, genTestValidScript(5, 6))
	invalidBody := genTestMarshalScript(t, genTestInvalidScript())

	t.Run("malformed_json_repaired", func(t *testing.T) {
		t.Parallel()

		var attempts int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempt := atomic.AddInt32(&attempts, 1)

			content := "not valid json"
			if attempt >= 2 {
				content = validBody
			}
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(wrapVLLMContent(t, content)); err != nil {
				t.Errorf("attempt %d: write response: %v", attempt, err)
			}
		}))
		defer server.Close()

		generator := genTestNewGenerator(t, server.URL, WithAPIKey(genTestAPIKey))
		script, err := generator.Generate(context.Background(), genTestRequest())
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
		if script == nil {
			t.Fatal("Generate: returned nil script")
		}
		if got := atomic.LoadInt32(&attempts); got != genTestWantCalls {
			t.Errorf("requests = %d, want %d", got, genTestWantCalls)
		}
		if got := script.TotalDurationSec(); got != 30 {
			t.Errorf("TotalDurationSec() = %d, want 30", got)
		}
		if got := len(script.Scenes); got != 5 {
			t.Errorf("len(Scenes) = %d, want 5", got)
		}
	})

	t.Run("schema_violation_repaired", func(t *testing.T) {
		t.Parallel()

		var (
			attempts       int32
			repairMessages atomic.Value
		)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempt := atomic.AddInt32(&attempts, 1)

			content := invalidBody
			if attempt >= 2 {
				var payload genTestChatRequest
				if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
					t.Errorf("attempt %d: decode request body: %v", attempt, err)
				} else {
					repairMessages.Store(payload.Messages)
				}
				content = validBody
			}

			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(wrapVLLMContent(t, content)); err != nil {
				t.Errorf("attempt %d: write response: %v", attempt, err)
			}
		}))
		defer server.Close()

		generator := genTestNewGenerator(t, server.URL, WithAPIKey(genTestAPIKey))
		script, err := generator.Generate(context.Background(), genTestRequest())
		if err != nil {
			t.Fatalf("Generate: %v", err)
		}
		if script == nil {
			t.Fatal("Generate: returned nil script")
		}
		if got := atomic.LoadInt32(&attempts); got != genTestWantCalls {
			t.Errorf("requests = %d, want %d", got, genTestWantCalls)
		}
		if got := script.TotalDurationSec(); got != 30 {
			t.Errorf("TotalDurationSec() = %d, want 30", got)
		}

		messages, ok := repairMessages.Load().([]genTestChatMessage)
		if !ok {
			t.Fatal("repair request messages were never captured")
		}
		if len(messages) < 4 {
			t.Fatalf("len(messages) = %d, want >= 4", len(messages))
		}
		last := messages[len(messages)-1]
		if last.Role != "user" {
			t.Errorf("last repair message role = %q, want %q", last.Role, "user")
		}
		if !strings.Contains(last.Content, "scenes") {
			t.Errorf("repair message missing %q: %q", "scenes", last.Content)
		}
		if !strings.Contains(last.Content, "tags") {
			t.Errorf("repair message missing %q: %q", "tags", last.Content)
		}
	})
}

func TestGeneratorExhaustedRetries(t *testing.T) {
	t.Parallel()

	invalidBody := genTestMarshalScript(t, genTestInvalidScript())

	t.Run("persistent_schema_error", func(t *testing.T) {
		t.Parallel()

		var attempts int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&attempts, 1)
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(wrapVLLMContent(t, invalidBody)); err != nil {
				t.Errorf("write response: %v", err)
			}
		}))
		defer server.Close()

		generator := genTestNewGenerator(t, server.URL, WithAPIKey(genTestAPIKey), WithMaxRepairAttempts(1))
		script, err := generator.Generate(context.Background(), genTestRequest())
		if err == nil {
			t.Fatalf("Generate: expected error, got script %+v", script)
		}
		if script != nil {
			t.Errorf("Generate: expected nil script, got %+v", script)
		}
		if got := atomic.LoadInt32(&attempts); got != genTestWantCalls {
			t.Errorf("requests = %d, want %d", got, genTestWantCalls)
		}
		if !errors.Is(err, ErrExhaustedRetries) {
			t.Errorf("error %v does not wrap ErrExhaustedRetries", err)
		}
		if !errors.Is(err, ErrInvalidScript) {
			t.Errorf("error %v does not wrap ErrInvalidScript", err)
		}
	})

	t.Run("persistent_json_error", func(t *testing.T) {
		t.Parallel()

		var attempts int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&attempts, 1)
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write(wrapVLLMContent(t, "not json")); err != nil {
				t.Errorf("write response: %v", err)
			}
		}))
		defer server.Close()

		generator := genTestNewGenerator(t, server.URL, WithAPIKey(genTestAPIKey), WithMaxRepairAttempts(1))
		script, err := generator.Generate(context.Background(), genTestRequest())
		if err == nil {
			t.Fatalf("Generate: expected error, got script %+v", script)
		}
		if script != nil {
			t.Errorf("Generate: expected nil script, got %+v", script)
		}
		if got := atomic.LoadInt32(&attempts); got != genTestWantCalls {
			t.Errorf("requests = %d, want %d", got, genTestWantCalls)
		}
		if !errors.Is(err, ErrExhaustedRetries) {
			t.Errorf("error %v does not wrap ErrExhaustedRetries", err)
		}
		if !errors.Is(err, ErrJSONExtraction) {
			t.Errorf("error %v does not wrap ErrJSONExtraction", err)
		}
	})
}

func TestPromptsEnforceSpokenWordBudgets(t *testing.T) {
	t.Parallel()

	sys := SystemPrompt()
	for _, want := range []string{
		"at most 18 spoken words per scene",
		"10-16 words / 4-7 seconds per scene",
		"at most 130 total spoken words",
		"80-125 words",
		"6-9",
	} {
		if !strings.Contains(sys, want) {
			t.Errorf("SystemPrompt() missing %q:\n%s", want, sys)
		}
	}

	repair := repairPrompt(&ValidationError{
		Issues: []ValidationIssue{{
			Field:   "scenes[1].narration",
			Code:    CodeSceneNarrationTooLong,
			Message: "narration has 22 spoken words, exceeding the 18 word maximum per scene",
		}},
	})
	for _, want := range []string{
		CodeSceneNarrationTooLong,
		"at most 18 spoken words per scene",
		"10-16 words / 4-7 seconds per scene",
		"at most 130 total spoken words",
		"80-125 words",
		"6-9",
	} {
		if !strings.Contains(repair, want) {
			t.Errorf("repairPrompt() missing %q:\n%s", want, repair)
		}
	}
}
