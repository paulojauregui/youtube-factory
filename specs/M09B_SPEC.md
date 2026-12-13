# M09B Specification: Enable Qwen3.8 Thinking Mode by Default in `internal/script`

## 1. Changes in `internal/script/generator.go`
Update `internal/script/generator.go` with Design-by-Contract (`Pre-conditions:` / `Post-conditions:`) doc comments and zero emojis:

1. **Exported Defaults Constant Block:**
   - Add `DefaultEnableThinking = true` (`// DefaultEnableThinking is the default Qwen3 reasoning toggle sent in every chat completion request.`).
   - Change `DefaultTemperature = 0.35` to `DefaultTemperature = 0.6`.
   - Change `DefaultMaxTokens = 1400` to `DefaultMaxTokens = 8192`.
   - Update the constant block `Post-conditions:` doc comment to document `DefaultEnableThinking`, `DefaultTemperature`, and `DefaultMaxTokens`.
2. **Network Timeout Constants (`networkTimeout` block, `NewGenerator`, `defaultHTTPClient`):**
   - Change `networkResponseHeaderTimeout = 60 * time.Second` to `180 * time.Second`.
   - Change `networkClientTimeout = 75 * time.Second` to `210 * time.Second`.
   - Update the `NewGenerator` and `defaultHTTPClient` `Post-conditions:` comments to state `response header 180s` and `overall timeout 210s`.
3. **Wire Schema & `Generator` Options:**
   - Update `chatRequest` `Post-conditions:` comment so it states `chat_template_kwargs.enable_thinking reflects the Generator's configured enableThinking setting`.
   - Add `enableThinking bool` to `generatorOptions` (default initialized to `DefaultEnableThinking` in `NewGenerator`) and to `Generator`.
   - Add exported option constructor:
     ```go
     // WithEnableThinking overrides the Qwen3 reasoning toggle sent in chat_template_kwargs.
     //
     // Pre-conditions:
     //   - None: both true and false are valid values.
     //
     // Post-conditions:
     //   - Sets enableThinking to enabled for all requests issued by the constructed Generator.
     func WithEnableThinking(enabled bool) Option
     ```
   - Add exported getter method on `*Generator`:
     ```go
     // EnableThinking reports whether Qwen3 thinking mode is enabled by default for requests.
     //
     // Pre-conditions:
     //   - g may be nil; nil receiver returns DefaultEnableThinking safely.
     //
     // Post-conditions:
     //   - Returns the configured enableThinking boolean (DefaultEnableThinking unless overridden
     //     via WithEnableThinking).
     func (g *Generator) EnableThinking() bool
     ```
   - In `(g *Generator) completeOnce`:
     - Replace `ChatTemplateKwargs: map[string]any{"enable_thinking": false}` with `ChatTemplateKwargs: map[string]any{"enable_thinking": g.enableThinking}`.

## 2. Changes in `internal/script/generator_test.go`
Update `internal/script/generator_test.go` while keeping existing test structure and DbC comments clean (zero emojis):

1. In `TestGenerator_Generate_Success` (or wherever `payload.Temperature`, `payload.MaxTokens`, and `payload.ChatTemplateKwargs["enable_thinking"]` defaults are asserted):
   - Assert `payload.Temperature == DefaultTemperature` (`0.6`), `payload.MaxTokens == DefaultMaxTokens` (`8192`), and `enable_thinking == true`.
   - Also verify `generator.EnableThinking() == true` by default.
2. Add a focused test function `TestGenerator_WithEnableThinking` (or subtests in `generator_test.go`) verifying:
   - Default `NewGenerator` has `g.EnableThinking() == true` and sends `"enable_thinking": true`.
   - `WithEnableThinking(false)` yields `g.EnableThinking() == false` and sends `"enable_thinking": false` in outbound JSON (`chat_template_kwargs.enable_thinking`).
   - `WithEnableThinking(true)` yields `g.EnableThinking() == true` and sends `"enable_thinking": true`.
