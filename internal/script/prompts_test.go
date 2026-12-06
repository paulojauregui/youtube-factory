package script

import (
	"errors"
	"strings"
	"testing"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

const (
	openThink  = "<" + "think>"
	closeThink = "</" + "think>"
)

// TestNichesAndPrompts covers the niche registry and prompt assembly.
// Pre-conditions: none; only the exported package API is exercised.
// Post-conditions: names and aliases normalize, every niche yields a
// non-empty directive, branding is injected only when supplied, and
// unsupported inputs report ErrUnsupportedNiche.
func TestNichesAndPrompts(t *testing.T) {
	got := SupportedNiches()
	if len(got) != 7 {
		t.Fatalf("SupportedNiches len = %d, want 7", len(got))
	}
	got[0] = "mutated"
	if again := SupportedNiches(); again[0] != NicheHistory {
		t.Fatalf("SupportedNiches is not isolated, first = %q", again[0])
	}
	mapping := map[string]Niche{
		"history": NicheHistory, "tech-news": NicheTechNews, "tech_news": NicheTechNews,
		"stock-market": NicheStockMarket, "stock_market": NicheStockMarket, "finance": NicheStockMarket,
		"celebrity": NicheCelebrity, "celebrity_gossip": NicheCelebrity, "celebrity-gossip": NicheCelebrity,
		"politics-laws": NichePoliticsLaws, "politics_laws": NichePoliticsLaws,
		"science": NicheScience, "true-crime": NicheTrueCrime, "true_crime": NicheTrueCrime,
	}
	for raw, want := range mapping {
		for _, in := range []string{raw, "  " + strings.ToUpper(raw) + " "} {
			if n, err := NormalizeNiche(in); err != nil || n != want {
				t.Fatalf("NormalizeNiche(%q) = (%q, %v), want (%q, nil)", in, n, err, want)
			}
		}
	}
	for _, bad := range []string{"", "unknown"} {
		if _, err := NormalizeNiche(bad); !errors.Is(err, ErrUnsupportedNiche) {
			t.Fatalf("NormalizeNiche(%q) err = %v, want ErrUnsupportedNiche", bad, err)
		}
	}
	for _, n := range append(append([]Niche{}, SupportedNiches()...), "finance") {
		if d, err := NicheDirective(n); err != nil || strings.TrimSpace(d) == "" {
			t.Fatalf("NicheDirective(%q) = (%q, %v), want a non-empty directive", n, d, err)
		}
	}
	if _, err := NicheDirective("unknown"); !errors.Is(err, ErrUnsupportedNiche) {
		t.Fatalf("NicheDirective(unknown) err = %v, want ErrUnsupportedNiche", err)
	}
	req := GenerateRequest{
		Topic: "T", Summary: "S", Niche: "history",
		BrandTokens: &config.BrandTokens{
			FluxStyleAnchor: "FLUXANCHOR", WanMotionProfile: "WANPROFILE", SeriesBadgeLabel: "BADGELBL",
		},
	}
	branded := BuildUserPrompt(req, NicheHistory)
	for _, want := range []string{"FLUXANCHOR", "WANPROFILE", "BADGELBL", "Channel branding"} {
		if !strings.Contains(branded, want) {
			t.Fatalf("branded prompt missing %q:\n%s", want, branded)
		}
	}
	req.BrandTokens = nil
	if plain := BuildUserPrompt(req, NicheHistory); strings.Contains(plain, "Channel branding") {
		t.Fatalf("unbranded prompt must omit Channel branding:\n%s", plain)
	}
	sys := SystemPrompt()
	for _, want := range []string{"1080x1920", "220", "1500", "900", "72", "#Shorts", `"title"`, `"scenes"`} {
		if !strings.Contains(sys, want) {
			t.Fatalf("SystemPrompt missing %q", want)
		}
	}
}

// TestExtractJSONObject covers JSON recovery from noisy model output.
// Pre-conditions: each case supplies a raw string produced by a model.
// Post-conditions: recoverable payloads return the expected object and
// malformed payloads report ErrJSONExtraction.
func TestExtractJSONObject(t *testing.T) {
	obj := `{"a":1}`
	for _, tc := range []struct {
		name, raw, want string
		wantErr         bool
	}{
		{name: "raw", raw: obj, want: obj},
		{name: "json fence", raw: "```json\n" + obj + "\n```", want: obj},
		{name: "plain fence", raw: "```\n" + obj + "\n```", want: obj},
		{name: "reasoning", raw: openThink + "{skip}" + closeThink + obj, want: obj},
		{name: "reasoning upper", raw: "<" + "THINK>" + "{skip}" + "</" + "THINK>" + obj, want: obj},
		{name: "surrounding prose", raw: "Here you go: " + obj + " Hope it helps!", want: obj},
		{name: "braces in string", raw: `{"msg":"a {b} \"c\" d"}`, want: `{"msg":"a {b} \"c\" d"}`},
		{name: "missing json", raw: "no json at all", wantErr: true},
		{name: "invalid json", raw: `{"a":`, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ExtractJSONObject(tc.raw)
			if tc.wantErr {
				if !errors.Is(err, ErrJSONExtraction) {
					t.Fatalf("err = %v, want ErrJSONExtraction", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected err: %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}

// TestNewGeneratorAndEndpoints covers endpoint normalization and validation.
// Pre-conditions: the host and model are placeholders and no HTTP occurs.
// Post-conditions: every URL variant resolves to the chat completions
// endpoint, and invalid configs or options report ErrInvalidInput.
func TestNewGeneratorAndEndpoints(t *testing.T) {
	const want = "http://h:8000/v1/chat/completions"
	for _, url := range []string{
		"http://h:8000", "http://h:8000/", "http://h:8000/v1",
		"http://h:8000/v1/", "http://h:8000/v1/chat/completions",
	} {
		g, err := NewGenerator(config.VLLMConfig{URL: url, Model: "  model-x  "})
		if err != nil {
			t.Fatalf("NewGenerator(%q) err = %v", url, err)
		}
		if g.Endpoint() != want || g.Model() != "model-x" {
			t.Fatalf("NewGenerator(%q) = (%q, %q), want (%q, %q)", url, g.Endpoint(), g.Model(), want, "model-x")
		}
	}
	for _, cfg := range []config.VLLMConfig{
		{URL: "", Model: "model-x"}, {URL: "ftp://h:8000", Model: "model-x"},
		{URL: "http://", Model: "model-x"}, {URL: "http://h:8000", Model: "   "},
	} {
		if _, err := NewGenerator(cfg); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("NewGenerator(%+v) err = %v, want ErrInvalidInput", cfg, err)
		}
	}
	valid := config.VLLMConfig{URL: "http://h:8000", Model: "model-x"}
	for i, opts := range [][]Option{
		{WithTemperature(-0.1)}, {WithTemperature(2.1)}, {WithMaxTokens(0)},
		{WithMaxRepairAttempts(-1)}, {WithMaxResponseBytes(0)},
	} {
		if _, err := NewGenerator(valid, opts...); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("NewGenerator opts[%d] err = %v, want ErrInvalidInput", i, err)
		}
	}
}
