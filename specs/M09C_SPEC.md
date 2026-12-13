# M09C Specification: Raise DefaultMaxTokens to 32768 and HTTP Timeouts to 600s/630s

## 1. Changes in `internal/script/generator.go`
Update `internal/script/generator.go` cleanly with Design-by-Contract (`Pre-conditions:` / `Post-conditions:`) comments and zero emojis:

1. Change `DefaultMaxTokens = 8192` to `DefaultMaxTokens = 32768`.
2. Change `networkResponseHeaderTimeout = 180 * time.Second` to `networkResponseHeaderTimeout = 600 * time.Second`.
3. Change `networkClientTimeout = 210 * time.Second` to `networkClientTimeout = 630 * time.Second`.
4. Update the DbC `Post-conditions:` doc comments on:
   - `networkTimeout` const block (`180s` -> `600s`, `210s` -> `630s`)
   - `NewGenerator` (`response header 180s` -> `response header 600s`, `overall timeout 210s` -> `overall timeout 630s`)
   - `defaultHTTPClient` (`response header 180s` -> `response header 600s`, `overall client timeout of 210s` -> `overall client timeout of 630s`)

## 2. Changes in `internal/script/generator_test.go`
Add a focused white-box unit test `TestGenerator_DefaultBudgetsAndHTTPTimeouts(t *testing.T)` (with `Pre-conditions:` and `Post-conditions:` doc comments, zero emojis; add `"time"` import if needed):
- Asserts `DefaultMaxTokens == 32768`.
- Constructs a default `Generator` via `NewGenerator(config.VLLMConfig{URL: "http://localhost:8000", Model: genTestModel})` (with no `WithHTTPClient` override) and asserts:
  - `g.maxTokens == 32768`
  - `g.httpClient != nil` and `g.httpClient.Timeout == 630*time.Second`
  - `tr, ok := g.httpClient.Transport.(*http.Transport)` is true and `tr.ResponseHeaderTimeout == 600*time.Second`.
