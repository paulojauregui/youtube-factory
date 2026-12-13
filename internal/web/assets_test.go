package web

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"math"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// WCAG 2.1 contrast thresholds and token-count contract used by the tests in
// this file.
//
// Pre-conditions:
//   - None: these values are compile-time literals mirroring the WCAG 2.1
//     success criteria 1.4.3 (text), 1.4.11 (non-text contrast) and the
//     token inventory of internal/web/static/css/tokens.css.
//
// Post-conditions:
//   - wcagMinimumTextContrast is the AA floor for normal-size body text.
//   - wcagMinimumNonTextContrast is the floor for UI components and graphical
//     objects such as borders and focus rings.
//   - tokensCSSCustomPropertyCnt is the exact number of "--name: value;"
//     declarations expected in the design-token stylesheet.
const (
	wcagMinimumTextContrast    = 4.5
	wcagMinimumNonTextContrast = 3.0
	tokensCSSCustomPropertyCnt = 86
)

// cssCustomPropertyRe captures one CSS custom-property declaration as a
// (name, value) pair, excluding the leading "--" from the name.
//
// Pre-conditions:
//   - The pattern is applied to stylesheet text only; it is deliberately a
//     declaration-level scanner rather than a CSS parser.
//
// Post-conditions:
//   - Submatch 1 is the property name and submatch 2 the raw value up to, but
//     not including, the terminating ";".
//   - usages such as "font-family: var(--font-mono);" are not matched because
//     a custom-property reference is never followed by ":" directly.
var cssCustomPropertyRe = regexp.MustCompile(`--([a-zA-Z][a-zA-Z0-9-]*)[ \t]*:[ \t]*([^;]+);`)

// cssHexColorRe matches a complete 6-digit sRGB hexadecimal color literal.
//
// Pre-conditions:
//   - Applied to an already trimmed custom-property value.
//
// Post-conditions:
//   - Matches exactly "#RRGGBB" with ASCII hex digits of either case, and
//     rejects 3-digit shorthand, rgb()/rgba() forms and trailing garbage.
var cssHexColorRe = regexp.MustCompile(`^#[0-9A-Fa-f]{6}$`)

// cssColor is one parsed sRGB color with channels normalised to [0, 1].
//
// Pre-conditions:
//   - Values are produced only by parseHexColorToken and are never mutated.
//
// Post-conditions:
//   - Each field holds the exact sRGB-encoded channel value divided by 255,
//     so relativeLuminance can linearise it without further conversion.
type cssColor struct {
	red    float64
	green  float64
	blue   float64
	source string
}

// TestStaticAssets locks the embedded dashboard asset layer for milestone M22:
// the design-token stylesheet (inventory, exact values, no network or emoji
// dependencies, WCAG contrast), the vendored htmx bundle (byte length and
// SHA-256 integrity), and the embedded file-system access contract.
//
// Pre-conditions:
//   - internal/web/static/css/tokens.css,
//     internal/web/static/vendor/htmx-2.0.4.min.js and
//     internal/web/templates/README.md are compiled into EmbeddedFS by the
//     go:embed directive in assets.go.
//   - docs/DESIGN_SYSTEM.md is the normative source for every token value.
//
// Post-conditions:
//   - The three subtests are independent, share no mutable state, and are
//     safe under "go test -race".
//   - No file is created, modified or removed on disk: all reads go through
//     the embedded tree.
func TestStaticAssets(t *testing.T) {
	t.Parallel()

	t.Run("TokensCSSCompleteAndAccessible", testTokensCSSCompleteAndAccessible)
	t.Run("HTMXVendoredIntegrity", testHTMXVendoredIntegrity)
	t.Run("EmbeddedFSAndPathValidation", testEmbeddedFSAndPathValidation)
	t.Run("HTTPStaticHandlerBehavior", testHTTPStaticHandlerBehavior)
	t.Run("ConcurrentServing", testConcurrentServing)
}

// testTokensCSSCompleteAndAccessible verifies the design-token stylesheet is
// complete, self-contained, and accessibility compliant.
//
// Pre-conditions:
//   - TokensCSSPath resolves inside the embedded static root.
//
// Post-conditions:
//   - The cascade layer order, the tokens/utilities blocks, the dark color
//     scheme and the tabular-numeric utilities are all present.
//   - Exactly tokensCSSCustomPropertyCnt custom properties are declared and
//     each carries its exact expected value.
//   - The file contains no external URL and no emoji code point.
//   - Every asserted foreground/background pair meets its WCAG 2.1 minimum
//     contrast ratio computed from the parsed hex tokens.
func testTokensCSSCompleteAndAccessible(t *testing.T) {
	t.Helper()

	data, err := ReadStaticAsset(TokensCSSPath)
	if err != nil {
		t.Fatalf("ReadStaticAsset(%q): unexpected error: %v", TokensCSSPath, err)
	}
	css := string(data)
	if len(css) == 0 {
		t.Fatalf("ReadStaticAsset(%q): returned an empty stylesheet", TokensCSSPath)
	}

	for _, required := range []string{
		`@layer reset, tokens, layout, components, utilities;`,
		`@layer tokens`,
		`@layer utilities`,
		`color-scheme: dark;`,
		`.tnum`,
		`.mono-tnum`,
		`font-variant-numeric: tabular-nums`,
		`font-feature-settings: "tnum" 1`,
	} {
		requireSubstring(t, "tokens.css", css, required)
	}

	tokens := parseCSSCustomProperties(t, css)
	if len(tokens) != tokensCSSCustomPropertyCnt {
		t.Errorf("tokens.css declares %d custom properties, want %d",
			len(tokens), tokensCSSCustomPropertyCnt)
	}

	expected := tokensCSSExpectedValues()
	for name, want := range expected {
		got, ok := tokens[name]
		if !ok {
			t.Errorf("tokens.css is missing required custom property %q", name)
			continue
		}
		if got != want {
			t.Errorf("tokens.css %s = %q, want %q", name, got, want)
		}
	}
	for name := range tokens {
		if _, ok := expected[name]; !ok {
			t.Errorf("tokens.css declares unexpected custom property --%s", name)
		}
	}

	for _, forbidden := range []string{
		"http://", "https://", "unpkg.com", "jsdelivr", "googleapis.com",
	} {
		if strings.Contains(css, forbidden) {
			t.Errorf("tokens.css must be self-contained but contains %q", forbidden)
		}
	}
	assertNoEmojiRunes(t, "tokens.css", css)

	backgrounds := []string{"--bg-canvas", "--bg-surface", "--bg-overlay"}

	for _, foreground := range []string{"--text-primary", "--text-secondary", "--text-muted"} {
		for _, background := range backgrounds {
			requireContrast(t, tokens, foreground, background, wcagMinimumTextContrast)
		}
	}
	requireContrast(t, tokens, "--text-inverse", "--text-primary", wcagMinimumTextContrast)

	for _, foreground := range []string{"--border-strong", "--focus-ring"} {
		for _, background := range backgrounds {
			requireContrast(t, tokens, foreground, background, wcagMinimumNonTextContrast)
		}
	}

	for _, status := range []string{"approved", "pending", "generating", "quota", "degraded", "failed"} {
		fg := "--status-" + status + "-fg"
		bg := "--status-" + status + "-bg"
		border := "--status-" + status + "-border"
		requireContrast(t, tokens, fg, bg, wcagMinimumTextContrast)
		requireContrast(t, tokens, fg, "--bg-surface", wcagMinimumTextContrast)
		requireContrast(t, tokens, border, "--bg-surface", wcagMinimumNonTextContrast)
	}
}

// testHTMXVendoredIntegrity verifies the vendored htmx bundle is the exact,
// unmodified release it claims to be and carries no network dependency.
//
// Pre-conditions:
//   - HTMXAssetPath resolves inside the embedded static root and
//     HTMXExpectedSHA256/HTMXExpectedBytes are the authoritative values for
//     HTMXVersion.
//
// Post-conditions:
//   - The asset length equals HTMXExpectedBytes and its digest equals
//     HTMXExpectedSHA256.
//   - The bundle still declares itself as a htmx global and still reports the
//     pinned version string.
func testHTMXVendoredIntegrity(t *testing.T) {
	t.Helper()

	data, err := ReadStaticAsset(HTMXAssetPath)
	if err != nil {
		t.Fatalf("ReadStaticAsset(%q): unexpected error: %v", HTMXAssetPath, err)
	}
	if len(data) != HTMXExpectedBytes {
		t.Errorf("%s length = %d bytes, want %d", HTMXAssetPath, len(data), HTMXExpectedBytes)
	}

	digest, err := AssetSHA256(HTMXAssetPath)
	if err != nil {
		t.Fatalf("AssetSHA256(%q): unexpected error: %v", HTMXAssetPath, err)
	}
	if digest != HTMXExpectedSHA256 {
		t.Errorf("%s sha256 = %s, want %s", HTMXAssetPath, digest, HTMXExpectedSHA256)
	}

	bundle := string(data)
	requireSubstring(t, HTMXAssetPath, bundle, "var htmx")
	requireSubstring(t, HTMXAssetPath, bundle, `"`+HTMXVersion+`"`)
}

// testEmbeddedFSAndPathValidation verifies the embedded trees are reachable
// and that ReadStaticAsset rejects malformed paths before any lookup.
//
// Pre-conditions:
//   - EmbeddedFS contains non-empty "static/" and "templates/" subtrees.
//
// Post-conditions:
//   - StaticFS and TemplatesFS both return a usable read-only fs.FS, and the
//     template tree still holds its README.md placeholder.
//   - Every syntactically invalid path yields ErrInvalidAssetPath without a
//     lookup, and a well-formed absent path yields ErrAssetNotFound wrapped
//     around fs.ErrNotExist.
func testEmbeddedFSAndPathValidation(t *testing.T) {
	t.Helper()

	staticFS, err := StaticFS()
	if err != nil {
		t.Fatalf("StaticFS(): unexpected error: %v", err)
	}
	if staticFS == nil {
		t.Fatal("StaticFS(): returned a nil fs.FS with a nil error")
	}
	if _, err := fs.Stat(staticFS, TokensCSSPath); err != nil {
		t.Errorf("StaticFS(): stat %q: unexpected error: %v", TokensCSSPath, err)
	}

	templatesFS, err := TemplatesFS()
	if err != nil {
		t.Fatalf("TemplatesFS(): unexpected error: %v", err)
	}
	if templatesFS == nil {
		t.Fatal("TemplatesFS(): returned a nil fs.FS with a nil error")
	}
	info, err := fs.Stat(templatesFS, "README.md")
	if err != nil {
		t.Fatalf("TemplatesFS(): stat README.md: unexpected error: %v", err)
	}
	if info.IsDir() {
		t.Fatal("TemplatesFS(): README.md is a directory, want a regular file")
	}
	readme, err := fs.ReadFile(templatesFS, "README.md")
	if err != nil {
		t.Fatalf("TemplatesFS(): read README.md: unexpected error: %v", err)
	}
	if len(strings.TrimSpace(string(readme))) == 0 {
		t.Error("TemplatesFS(): README.md is empty, want a non-empty placeholder")
	}

	invalid := []struct {
		name string
		path string
	}{
		{name: "empty", path: ""},
		{name: "absolute", path: "/css/tokens.css"},
		{name: "parent traversal", path: "../assets.go"},
		{name: "embedded traversal", path: "css/../css/tokens.css"},
		{name: "backslash", path: `css\tokens.css`},
	}
	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			data, err := ReadStaticAsset(tc.path)
			if err == nil {
				t.Fatalf("ReadStaticAsset(%q) = %d bytes, want ErrInvalidAssetPath", tc.path, len(data))
			}
			if !errors.Is(err, ErrInvalidAssetPath) {
				t.Fatalf("ReadStaticAsset(%q) error = %v, want errors.Is(err, ErrInvalidAssetPath)", tc.path, err)
			}
			if data != nil {
				t.Errorf("ReadStaticAsset(%q) returned %d bytes alongside an error, want nil", tc.path, len(data))
			}
		})
	}

	const missing = "css/nonexistent.css"
	data, err := ReadStaticAsset(missing)
	if err == nil {
		t.Fatalf("ReadStaticAsset(%q) = %d bytes, want ErrAssetNotFound", missing, len(data))
	}
	if !errors.Is(err, ErrAssetNotFound) {
		t.Errorf("ReadStaticAsset(%q) error = %v, want errors.Is(err, ErrAssetNotFound)", missing, err)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("ReadStaticAsset(%q) error = %v, want errors.Is(err, fs.ErrNotExist)", missing, err)
	}
	if data != nil {
		t.Errorf("ReadStaticAsset(%q) returned %d bytes alongside an error, want nil", missing, len(data))
	}
}

// tokensCSSExpectedValues returns the authoritative value for every custom
// property declared by internal/web/static/css/tokens.css.
//
// Pre-conditions:
//   - The caller only reads the returned map; values are compared verbatim
//     after whitespace trimming.
//
// Post-conditions:
//   - The map holds exactly tokensCSSCustomPropertyCnt entries keyed by the
//     full "--name" token, matching docs/DESIGN_SYSTEM.md.
//   - The returned map is freshly allocated per call, so mutation by one
//     caller cannot affect another.
func tokensCSSExpectedValues() map[string]string {
	return map[string]string{
		// 1. Broadcast-Neutral Surfaces
		"--bg-canvas":      "#0A0A0C",
		"--bg-surface":     "#121215",
		"--bg-elevated":    "#1A1A1F",
		"--bg-overlay":     "#23232A",
		"--bg-video-stage": "#000000",
		"--scrim-backdrop": "rgba(0, 0, 0, 0.78)",

		// 2. Text Hierarchy
		"--text-primary":   "#F2F2F4",
		"--text-secondary": "#B4B4BA",
		"--text-muted":     "#8F8F96",
		"--text-inverse":   "#0A0A0C",

		// 3. Borders & Focus
		"--border-subtle":     "#242428",
		"--border-default":    "#34343A",
		"--border-strong":     "#6D6D73",
		"--focus-ring":        "#E5E5E8",
		"--focus-ring-offset": "2px",

		// 4. Semantic Status Triads
		"--status-approved-fg":       "#4ADE80",
		"--status-approved-bg":       "#112419",
		"--status-approved-border":   "#2E7D4B",
		"--status-pending-fg":        "#FBBF24",
		"--status-pending-bg":        "#261E0D",
		"--status-pending-border":    "#8A6618",
		"--status-generating-fg":     "#60A5FA",
		"--status-generating-bg":     "#101E33",
		"--status-generating-border": "#3266AD",
		"--status-quota-fg":          "#C084FC",
		"--status-quota-bg":          "#211430",
		"--status-quota-border":      "#7D48BD",
		"--status-degraded-fg":       "#FB923C",
		"--status-degraded-bg":       "#29180D",
		"--status-degraded-border":   "#9A4F1C",
		"--status-failed-fg":         "#F87171",
		"--status-failed-bg":         "#2B1214",
		"--status-failed-border":     "#AD3A40",

		// 5. Typography Stacks
		"--font-sans": `ui-sans-serif, -apple-system, BlinkMacSystemFont, "Segoe UI", "Inter", system-ui, sans-serif`,
		"--font-mono": `ui-monospace, "SFMono-Regular", "JetBrains Mono", "Liberation Mono", Menlo, Consolas, monospace`,

		// 6. Type Scale
		"--text-xs":        "0.75rem",
		"--text-sm":        "0.875rem",
		"--text-base":      "1rem",
		"--text-lg":        "1.125rem",
		"--text-xl":        "1.25rem",
		"--text-2xl":       "1.5rem",
		"--leading-tight":  "1.25",
		"--leading-snug":   "1.35",
		"--leading-normal": "1.5",

		// 7. Spacing Scale (4px / 8px rhythm)
		"--space-0":  "0",
		"--space-1":  "0.25rem",
		"--space-2":  "0.5rem",
		"--space-3":  "0.75rem",
		"--space-4":  "1rem",
		"--space-5":  "1.25rem",
		"--space-6":  "1.5rem",
		"--space-8":  "2rem",
		"--space-10": "2.5rem",
		"--space-12": "3rem",

		// 8. Border Radii
		"--radius-xs":   "2px",
		"--radius-sm":   "4px",
		"--radius-md":   "6px",
		"--radius-lg":   "8px",
		"--radius-pill": "9999px",

		// 9. Z-Index Elevation Layers
		"--z-base":    "0",
		"--z-sticky":  "100",
		"--z-drawer":  "200",
		"--z-popover": "300",
		"--z-modal":   "400",
		"--z-toast":   "500",
		"--z-palette": "600",

		// 10. Motion Tokens
		"--dur-fast":         "120ms",
		"--dur-base":         "180ms",
		"--ease-out":         "cubic-bezier(0.16, 1, 0.3, 1)",
		"--pulse-generating": "1.6s",

		// 11. CLS = 0 Geometry & Touch Ergonomics
		"--stage-aspect":           "9 / 16",
		"--stage-max-width":        "405px",
		"--stage-max-width-4k":     "540px",
		"--queue-card-height":      "92px",
		"--quota-strip-height":     "52px",
		"--topbar-height":          "52px",
		"--mobile-thumbbar-height": "64px",
		"--tap-target-min":         "48px",
		"--rail-queue-width":       "380px",
		"--rail-inspector-width":   "440px",
		"--skeleton-base":          "#1A1A1F",
		"--skeleton-sheen":         "#23232A",

		// 12. Safe-Zone SVG Overlay Tokens
		"--safezone-dead-fill":    "rgba(248, 113, 113, 0.20)",
		"--safezone-dead-stroke":  "#F87171",
		"--safezone-thumb-stroke": "#FBBF24",
		"--safezone-ass-stroke":   "#4ADE80",
	}
}

// parseCSSCustomProperties scans css for "--name: value;" declarations.
//
// Pre-conditions:
//   - css is raw stylesheet text; it is not required to be valid CSS.
//
// Post-conditions:
//   - Returned keys are prefixed with "--" and values are trimmed of
//     surrounding whitespace, preserving internal spacing verbatim.
//   - A duplicate declaration keeps the last value, matching the CSS cascade.
//   - The result is never nil, and no error is reported: callers assert the
//     expected count and membership instead.
func parseCSSCustomProperties(t *testing.T, css string) map[string]string {
	t.Helper()

	tokens := make(map[string]string)
	for _, match := range cssCustomPropertyRe.FindAllStringSubmatch(css, -1) {
		tokens["--"+match[1]] = strings.TrimSpace(match[2])
	}
	return tokens
}

// requireContrast fails the test unless the foreground/background token pair
// reaches minRatio under WCAG 2.1 contrast rules.
//
// Pre-conditions:
//   - tokens holds both names and both values are "#RRGGBB" hex literals.
//
// Post-conditions:
//   - On success nothing is reported; on failure the offending pair, the
//     computed ratio and the required floor are all logged.
//   - The comparison is inclusive, so a ratio exactly equal to minRatio passes.
func requireContrast(t *testing.T, tokens map[string]string, foreground, background string, minRatio float64) {
	t.Helper()

	fg := parseHexColorToken(t, tokens, foreground)
	bg := parseHexColorToken(t, tokens, background)

	ratio := contrastRatio(fg, bg)
	if ratio+1e-9 < minRatio {
		t.Errorf("contrast %s (%s) on %s (%s) = %.3f, want >= %.2f",
			foreground, fg.source, background, bg.source, ratio, minRatio)
	}
}

// parseHexColorToken returns the parsed color for one custom-property token.
//
// Pre-conditions:
//   - tokens is the map produced by parseCSSCustomProperties.
//
// Post-conditions:
//   - Returns a cssColor whose channels lie in [0, 1] on success.
//   - On a missing or non-hex value the test is failed with t.Fatalf, so the
//     returned value is only observed by passing calls.
func parseHexColorToken(t *testing.T, tokens map[string]string, name string) cssColor {
	t.Helper()

	raw, ok := tokens[name]
	if !ok {
		t.Fatalf("tokens.css is missing required custom property %q", name)
	}
	if !cssHexColorRe.MatchString(raw) {
		t.Fatalf("tokens.css %s = %q, want a 6-digit #RRGGBB hex color", name, raw)
	}

	channels := make([]float64, 3)
	for i := 0; i < 3; i++ {
		digits := raw[1+i*2 : 1+i*2+2]
		value, err := strconv.ParseUint(digits, 16, 8)
		if err != nil {
			t.Fatalf("tokens.css %s = %q: invalid hex channel %q: %v", name, raw, digits, err)
		}
		channels[i] = float64(value) / 255.0
	}
	return cssColor{red: channels[0], green: channels[1], blue: channels[2], source: strings.ToUpper(raw)}
}

// relativeLuminance returns the WCAG 2.1 relative luminance of c.
//
// Pre-conditions:
//   - c carries sRGB-encoded channels in [0, 1] as produced by
//     parseHexColorToken.
//
// Post-conditions:
//   - The result lies in [0, 1]: each channel is linearised with the sRGB
//     transfer function and weighted by 0.2126, 0.7152 and 0.0722.
//   - The function is pure and therefore safe for concurrent use.
func relativeLuminance(c cssColor) float64 {
	return 0.2126*lineariseSRGBChannel(c.red) +
		0.7152*lineariseSRGBChannel(c.green) +
		0.0722*lineariseSRGBChannel(c.blue)
}

// lineariseSRGBChannel removes the sRGB transfer function from one channel.
//
// Pre-conditions:
//   - channel lies in [0, 1].
//
// Post-conditions:
//   - Values at or below 0.04045 are divided by 12.92; the rest use the
//     ((channel + 0.055) / 1.055) ^ 2.4 curve, per the sRGB specification.
//   - The mapping is monotonic and pure.
func lineariseSRGBChannel(channel float64) float64 {
	if channel <= 0.04045 {
		return channel / 12.92
	}
	return math.Pow((channel+0.055)/1.055, 2.4)
}

// contrastRatio returns the WCAG 2.1 contrast ratio between two colors.
//
// Pre-conditions:
//   - Both colors are fully parsed sRGB values; alpha is not modelled, so
//     rgba() tokens must not be passed here.
//
// Post-conditions:
//   - The result is (L_lighter + 0.05) / (L_darker + 0.05), hence always in
//     [1, 21], with 21 for pure white on pure black and 1 for identical
//     colors.
//   - The function is symmetric in its arguments and safe for concurrent use.
func contrastRatio(a cssColor, b cssColor) float64 {
	lighter, darker := relativeLuminance(a), relativeLuminance(b)
	if darker > lighter {
		lighter, darker = darker, lighter
	}
	return (lighter + 0.05) / (darker + 0.05)
}

// requireSubstring fails when want is absent from haystack.
//
// Pre-conditions:
//   - label names the asset under test for diagnostics; haystack and want are
//     compared byte-for-byte, case sensitively.
//
// Post-conditions:
//   - Reports one failure per missing literal and never truncates want, so
//     the expected text stays greppable.
func requireSubstring(t *testing.T, label string, haystack string, want string) {
	t.Helper()

	if !strings.Contains(haystack, want) {
		t.Errorf("%s must contain %q", label, want)
	}
}

// assertNoEmojiRunes fails when text contains an emoji code point.
//
// Pre-conditions:
//   - text is asset content decoded as UTF-8; invalid bytes decode to
//     utf8.RuneError and are treated as ordinary non-emoji runes.
//
// Post-conditions:
//   - Any rune at or above U+1F300 (the pictographic blocks used by emoji)
//     is reported with its offset and code point.
//   - No other character class is rejected: Latin-1 supplements and box
//     drawing characters remain acceptable.
func assertNoEmojiRunes(t *testing.T, label string, text string) {
	t.Helper()

	for offset, r := range text {
		if r >= 0x1F300 {
			t.Errorf("%s must contain no emoji but has U+%04X at byte offset %d",
				label, r, offset)
		}
	}
}

// testHTTPStaticHandlerBehavior drives StaticHandler over GET, HEAD,
// conditional GET, a disallowed method and every rejected path shape.
//
// Pre-conditions:
//   - tokens.css and the vendored htmx bundle are compiled into EmbeddedFS, so
//     StaticHandler indexes both at construction time.
//   - Requests are built with httptest.NewRequest and answered in-process by
//     the returned handler; no listener or network access is involved.
//
// Post-conditions:
//   - Every served status code, Content-Type, Cache-Control, ETag,
//     Content-Length and security header matches the contract documented on
//     StaticHandler, and GET bodies equal the ReadStaticAsset output.
func testHTTPStaticHandlerBehavior(t *testing.T) {
	t.Helper()

	handler := StaticHandler()

	tokensURL := StaticURLPrefix + TokensCSSPath
	htmxURL := StaticURLPrefix + HTMXAssetPath

	tokensBytes, err := ReadStaticAsset(TokensCSSPath)
	if err != nil {
		t.Fatalf("ReadStaticAsset(%q): %v", TokensCSSPath, err)
	}
	htmxBytes, err := ReadStaticAsset(HTMXAssetPath)
	if err != nil {
		t.Fatalf("ReadStaticAsset(%q): %v", HTMXAssetPath, err)
	}

	requireStatus := func(label string, rec *httptest.ResponseRecorder, want int) {
		t.Helper()
		if rec.Code != want {
			t.Errorf("%s: status = %d, want %d", label, rec.Code, want)
		}
	}
	requireHeader := func(label string, rec *httptest.ResponseRecorder, name string, want string) {
		t.Helper()
		if got := rec.Header().Get(name); got != want {
			t.Errorf("%s: %s header = %q, want %q", label, name, got, want)
		}
	}

	getTokens := httptest.NewRecorder()
	handler.ServeHTTP(getTokens, httptest.NewRequest(http.MethodGet, tokensURL, nil))
	requireStatus("GET "+tokensURL, getTokens, http.StatusOK)
	requireHeader("GET "+tokensURL, getTokens, "Content-Type", "text/css; charset=utf-8")
	requireHeader("GET "+tokensURL, getTokens, "Cache-Control", CacheControlStatic)
	requireHeader("GET "+tokensURL, getTokens, "Content-Security-Policy", StrictCSPHeader)
	requireHeader("GET "+tokensURL, getTokens, "X-Content-Type-Options", "nosniff")
	requireHeader("GET "+tokensURL, getTokens, "X-Frame-Options", "DENY")
	requireHeader("GET "+tokensURL, getTokens, "Referrer-Policy", "no-referrer")
	if got := getTokens.Body.String(); got != string(tokensBytes) {
		t.Errorf("GET %s body = %d bytes, want the %d embedded tokens.css bytes",
			tokensURL, len(got), len(tokensBytes))
	}
	etag := getTokens.Header().Get("ETag")
	if etag == "" {
		t.Fatalf("GET %s must carry a non-empty ETag", tokensURL)
	}

	getHTMX := httptest.NewRecorder()
	handler.ServeHTTP(getHTMX, httptest.NewRequest(http.MethodGet, htmxURL, nil))
	requireStatus("GET "+htmxURL, getHTMX, http.StatusOK)
	requireHeader("GET "+htmxURL, getHTMX, "Content-Type", "text/javascript; charset=utf-8")
	requireHeader("GET "+htmxURL, getHTMX, "Cache-Control", CacheControlVendorImmutable)
	body := getHTMX.Body.Bytes()
	if string(body) != string(htmxBytes) {
		t.Errorf("GET %s body differs from the %d embedded htmx bytes", htmxURL, len(htmxBytes))
	}
	if got := hexDigestOfBytes(body); got != HTMXExpectedSHA256 {
		t.Errorf("GET %s sha256 = %q, want %q", htmxURL, got, HTMXExpectedSHA256)
	}

	headTokens := httptest.NewRecorder()
	handler.ServeHTTP(headTokens, httptest.NewRequest(http.MethodHead, tokensURL, nil))
	requireStatus("HEAD "+tokensURL, headTokens, http.StatusOK)
	requireHeader("HEAD "+tokensURL, headTokens, "ETag", etag)
	requireHeader("HEAD "+tokensURL, headTokens, "Content-Length", strconv.Itoa(len(tokensBytes)))
	if got := headTokens.Body.String(); got != "" {
		t.Errorf("HEAD %s body = %d bytes, want empty", tokensURL, len(got))
	}

	ifNoneMatch := httptest.NewRequest(http.MethodGet, tokensURL, nil)
	ifNoneMatch.Header.Set("If-None-Match", etag)
	notModified := httptest.NewRecorder()
	handler.ServeHTTP(notModified, ifNoneMatch)
	requireStatus("GET "+tokensURL+" with If-None-Match", notModified, http.StatusNotModified)
	if got := notModified.Body.String(); got != "" {
		t.Errorf("GET %s conditional body = %d bytes, want empty", tokensURL, len(got))
	}

	postTokens := httptest.NewRecorder()
	handler.ServeHTTP(postTokens, httptest.NewRequest(http.MethodPost, tokensURL, nil))
	requireStatus("POST "+tokensURL, postTokens, http.StatusMethodNotAllowed)
	requireHeader("POST "+tokensURL, postTokens, "Allow", "GET, HEAD")

	notFoundPaths := []string{
		StaticURLPrefix,
		StaticURLPrefix + "css/",
		StaticURLPrefix + "../templates/README.md",
		StaticURLPrefix + "missing.css",
		"/other/path",
	}
	for _, target := range notFoundPaths {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		requireStatus("GET "+target, rec, http.StatusNotFound)
	}

	notFound := httptest.NewRecorder()
	SecurityHeadersMiddleware(nil).ServeHTTP(notFound, httptest.NewRequest(http.MethodGet, "/any", nil))
	requireStatus("GET /any via SecurityHeadersMiddleware", notFound, http.StatusNotFound)
	requireHeader("GET /any via SecurityHeadersMiddleware", notFound, "Content-Security-Policy", StrictCSPHeader)
	requireHeader("GET /any via SecurityHeadersMiddleware", notFound, "X-Content-Type-Options", "nosniff")
	requireHeader("GET /any via SecurityHeadersMiddleware", notFound, "X-Frame-Options", "DENY")
	requireHeader("GET /any via SecurityHeadersMiddleware", notFound, "Referrer-Policy", "no-referrer")
}

// hexDigestOfBytes returns the lowercase hexadecimal SHA-256 digest of payload.
//
// Pre-conditions:
//   - payload is a complete, already-received response body and is never
//     mutated by this function.
//
// Post-conditions:
//   - The result is exactly 64 characters matching [0-9a-f]{64} and depends
//     only on the bytes of payload.
func hexDigestOfBytes(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// testConcurrentServing hammers one shared StaticHandler from 16 goroutines.
//
// Pre-conditions:
//   - StaticHandler indexes the embedded tree once, so all goroutines read the
//     same immutable index map and byte slices.
//   - The test is meaningful under "go test -race", which the M22 verification
//     command enables.
//
// Post-conditions:
//   - Every goroutine observes 200 for tokens.css and the vendored htmx bundle
//     and 404 for a missing asset, and WaitGroup return guarantees that all
//     failures are reported before the subtest ends.
func testConcurrentServing(t *testing.T) {
	t.Helper()

	const concurrentWorkers = 16

	handler := StaticHandler()
	cases := []struct {
		target   string
		wantCode int
	}{
		{target: StaticURLPrefix + TokensCSSPath, wantCode: http.StatusOK},
		{target: StaticURLPrefix + HTMXAssetPath, wantCode: http.StatusOK},
		{target: StaticURLPrefix + "missing.css", wantCode: http.StatusNotFound},
	}

	var wg sync.WaitGroup
	wg.Add(concurrentWorkers)
	for worker := 0; worker < concurrentWorkers; worker++ {
		go func(worker int) {
			defer wg.Done()
			for _, tc := range cases {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.target, nil))
				if rec.Code != tc.wantCode {
					t.Errorf("worker %d: GET %s status = %d, want %d",
						worker, tc.target, rec.Code, tc.wantCode)
				}
			}
		}(worker)
	}
	wg.Wait()
}
