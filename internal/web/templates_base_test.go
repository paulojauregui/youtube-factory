package web

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"unicode"
)

// tokenViolation records a single design-token bypass discovered by the
// enforcement scanner.
//
// Pre-conditions:
//   - File is a forward-slash, root-relative path as reported by the embedded
//     filesystem walker or supplied directly by the caller.
//   - Line is a 1-based line number within File.
//   - Match is the exact substring of that line which triggered the violation.
//
// Post-conditions:
//   - Values of this type are inert data: the struct performs no validation of
//     its own and is only ever produced by scanTokenViolations.
type tokenViolation struct {
	File  string
	Line  int
	Match string
}

// reBlockComment matches C-style block comments lazily, so that
// "/* a */ code /* b */" is treated as two independent comments.
var reBlockComment = regexp.MustCompile(`(?s)/\*.*?\*/`)

// reHTMLComment matches HTML comments.
var reHTMLComment = regexp.MustCompile(`(?s)<!--.*?-->`)

// reTemplateComment matches Go template comments.
var reTemplateComment = regexp.MustCompile(`(?s)\{\{/\*.*?\*/\}\}`)

// reLineComment matches JavaScript line comments.
var reLineComment = regexp.MustCompile(`//[^\n]*`)

// reFragmentHrefDouble matches double-quoted fragment-only href attributes,
// which legitimately begin with '#' and must not be read as hex colors.
var reFragmentHrefDouble = regexp.MustCompile(`href="#[^"]*"`)

// reFragmentHrefSingle matches single-quoted fragment-only href attributes.
var reFragmentHrefSingle = regexp.MustCompile(`href='#[^']*'`)

// reHexColor matches 3 to 8 digit hex color literals terminated by a word edge.
var reHexColor = regexp.MustCompile(`#[0-9a-fA-F]{3,8}\b`)

// reFuncColor matches CSS functional color notation.
var reFuncColor = regexp.MustCompile(`(?i)\b(rgb|rgba|hsl|hsla|oklch|oklab|lab|lch|color)\s*\(`)

// reStyleAttr matches inline style attributes in markup.
var reStyleAttr = regexp.MustCompile(`(?i)\bstyle\s*=`)

// reTokenDecl matches custom property declarations in tokens.css.
var reTokenDecl = regexp.MustCompile(`--([a-zA-Z][a-zA-Z0-9-]*)\s*:`)

// reTokenUse matches var(--name) usages.
var reTokenUse = regexp.MustCompile(`var\(--([a-zA-Z][a-zA-Z0-9-]*)\s*\)`)

// blankLike erases a matched span without disturbing the line/column layout of
// the surrounding text.
//
// Pre-conditions:
//   - match is a substring previously matched by one of the scanning regexps.
//
// Post-conditions:
//   - The result has the same length as match.
//   - Every '\n' of match is preserved; every other character becomes a space.
func blankLike(match string) string {
	if match == "" {
		return ""
	}
	out := []byte(match)
	for i := 0; i < len(out); i++ {
		if out[i] != '\n' {
			out[i] = ' '
		}
	}
	return string(out)
}

// stripCommentsPreserveLines removes comment bodies from src so that color
// literals which appear only inside comments cannot be mistaken for violations.
//
// Pre-conditions:
//   - relPath identifies the language of src via its extension; a ".css", ".js"
//     or ".html" suffix selects the corresponding comment grammar.
//   - src is the complete text of the file named relPath.
//
// Post-conditions:
//   - strings.Count(result, "\n") == strings.Count(src, "\n"), so 1-based line
//     numbers computed over the result still index src correctly.
//   - Every stripped character that is not '\n' becomes exactly one space, so
//     column positions are preserved as well.
//   - ".css" loses /* ... */; ".js" loses /* ... */ and // ...; ".html" loses
//     {{/* ... */}} and <!-- ... -->. Any other extension is returned verbatim.
func stripCommentsPreserveLines(relPath, src string) string {
	switch {
	case strings.HasSuffix(relPath, ".css"):
		return reBlockComment.ReplaceAllStringFunc(src, blankLike)
	case strings.HasSuffix(relPath, ".js"):
		out := reBlockComment.ReplaceAllStringFunc(src, blankLike)
		return reLineComment.ReplaceAllStringFunc(out, blankLike)
	case strings.HasSuffix(relPath, ".html"):
		out := reTemplateComment.ReplaceAllStringFunc(src, blankLike)
		return reHTMLComment.ReplaceAllStringFunc(out, blankLike)
	default:
		return src
	}
}

// scanTokenViolations reports every design-token bypass found in src.
//
// Pre-conditions:
//   - relPath is used for extension-based rule selection and for reporting.
//   - src is the complete text of relPath; comments are stripped internally
//     before any matching takes place.
//
// Post-conditions:
//   - Violations are returned in ascending line order, then in rule order (hex
//     literal, functional color literal, inline style attribute), then left to
//     right within a rule.
//   - Every returned Line is 1-based and refers to src, not to stripped text.
//   - Fragment-only href values are masked before hex scanning and can never be
//     reported.
//   - No inline style attribute is reported for relPath values that do not end
//     in ".html".
func scanTokenViolations(relPath, src string) []tokenViolation {
	stripped := stripCommentsPreserveLines(relPath, src)

	if strings.HasSuffix(relPath, ".html") {
		stripped = reFragmentHrefDouble.ReplaceAllStringFunc(stripped, blankLike)
		stripped = reFragmentHrefSingle.ReplaceAllStringFunc(stripped, blankLike)
	}

	var violations []tokenViolation

	appendMatches := func(lineNo int, line string, re *regexp.Regexp) {
		for _, loc := range re.FindAllStringIndex(line, -1) {
			violations = append(violations, tokenViolation{
				File:  relPath,
				Line:  lineNo,
				Match: line[loc[0]:loc[1]],
			})
		}
	}

	lines := strings.Split(stripped, "\n")
	for i := range lines {
		lineNo := i + 1
		appendMatches(lineNo, lines[i], reHexColor)
		appendMatches(lineNo, lines[i], reFuncColor)
		if strings.HasSuffix(relPath, ".html") {
			appendMatches(lineNo, lines[i], reStyleAttr)
		}
	}

	return violations
}

// hasExtension reports whether name ends in the given lowercase extension.
//
// Pre-conditions:
//   - ext must begin with '.' and be lowercase.
//
// Post-conditions:
//   - Returns true only when name contains ext after its last path separator.
func hasExtension(name, ext string) bool {
	if !strings.HasSuffix(name, ext) {
		return false
	}
	return !strings.Contains(strings.TrimSuffix(name, ext), "/") || strings.LastIndex(name, ext) > strings.LastIndex(name, "/")
}

// TestTokenEnforcement guards the design-token contract across the embedded web
// tree and verifies that the scanner itself is trustworthy.
//
// Pre-conditions:
//   - EmbeddedFS is rooted at internal/web/ and contains static/css/tokens.css,
//     static/css/components.css, static/vendor/htmx-2.0.4.min.js and
//     templates/base.html.
//   - ReadStaticAsset resolves "css/tokens.css" and "css/components.css".
//
// Post-conditions:
//   - Subtest 1 fails when any scanned .css/.html/.js file (excluding
//     static/vendor/ and static/css/tokens.css) contains a raw color literal or
//     an inline style attribute, or references an undeclared var(--token); it
//     also requires components.css and base.html to have been scanned.
//   - Subtest 2 fails when the scanner misses a synthetic violation or reports
//     a permitted construct.
func TestTokenEnforcement(t *testing.T) {
	t.Parallel()

	t.Run("EmbeddedWebTreeZeroRawColorLiterals", func(t *testing.T) {
		t.Parallel()

		seen := map[string]bool{}
		cssBodies := map[string]string{}
		var violations []tokenViolation

		walkErr := fs.WalkDir(EmbeddedFS, ".", func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				return nil
			}
			scanned := hasExtension(path, ".css") || hasExtension(path, ".html") || hasExtension(path, ".js")
			if !scanned {
				return nil
			}
			if strings.HasPrefix(path, "static/vendor/") || path == "static/css/tokens.css" {
				return nil
			}

			data, readErr := EmbeddedFS.ReadFile(path)
			if readErr != nil {
				return readErr
			}

			seen[path] = true
			violations = append(violations, scanTokenViolations(path, string(data))...)
			if strings.HasSuffix(path, ".css") {
				cssBodies[path] = string(data)
			}
			return nil
		})
		if walkErr != nil {
			t.Fatalf("walk EmbeddedFS: %v", walkErr)
		}

		for _, required := range []string{"static/css/components.css", "templates/base.html"} {
			if !seen[required] {
				t.Errorf("required file was not scanned: %s", required)
			}
		}

		for _, v := range violations {
			t.Errorf("token violation %s:%d: %s", v.File, v.Line, v.Match)
		}

		tokensSrc, err := ReadStaticAsset("css/tokens.css")
		if err != nil {
			t.Fatalf("ReadStaticAsset css/tokens.css: %v", err)
		}

		declared := map[string]bool{}
		for _, m := range reTokenDecl.FindAllStringSubmatch(string(tokensSrc), -1) {
			declared[m[1]] = true
		}
		if len(declared) == 0 {
			t.Fatalf("no token declarations found in static/css/tokens.css")
		}

		for path, body := range cssBodies {
			for _, m := range reTokenUse.FindAllStringSubmatch(body, -1) {
				if !declared[m[1]] {
					t.Errorf("undeclared token used in %s: var(--%s)", path, m[1])
				}
			}
		}
	})

	t.Run("EnforcementScannerRejectsSyntheticViolations", func(t *testing.T) {
		t.Parallel()

		mustCatch := []struct {
			name    string
			relPath string
			src     string
			line    int
			match   string
		}{
			{"hex3", "a.css", ".x { color: #fff; }", 1, "#fff"},
			{"hex6", "a.css", "\n.x { color: #0A0A0C; }\n", 2, "#0A0A0C"},
			{"hex8", "a.css", ".x {\n  color: #0a0a0cff;\n}", 2, "#0a0a0cff"},
			{"rgb", "a.css", "a { background: rgb(10, 10, 12); }", 1, "rgb("},
			{"rgba", "a.css", "a {\n  background: rgba(0, 0, 0, 0.5);\n}", 2, "rgba("},
			{"hsl", "a.css", "p { color: hsl(0, 0%, 50%); }", 1, "hsl("},
			{"hsla", "a.css", "\n\np { color: hsla(0, 0%, 50%, 0.5); }", 3, "hsla("},
			{"oklch", "a.css", ".k { color: oklch(0.5 0.01 180); }", 1, "oklch("},
			{"color", "a.css", ".p { color: color(display-p3 1 0 0); }", 1, "color("},
			{"styleAttr", "t.html", "<div>\n  <div style=\"color: red\"></div>\n</div>", 2, "style="},
		}

		for _, tc := range mustCatch {
			tc := tc
			t.Run("catch_"+tc.name, func(t *testing.T) {
				t.Parallel()

				got := scanTokenViolations(tc.relPath, tc.src)
				for _, v := range got {
					if v.Line == tc.line && strings.EqualFold(v.Match, tc.match) {
						return
					}
				}
				t.Errorf("scanTokenViolations(%q) missed %q at line %d; got %v",
					tc.relPath, tc.match, tc.line, formatViolations(got))
			})
		}

		mustAllow := []struct {
			name    string
			relPath string
			src     string
		}{
			{"varToken", "a.css", ".x { color: var(--bg-canvas); }"},
			{"fragmentDouble", "t.html", `<a href="#main-content">Main</a>`},
			{"fragmentSingle", "t.html", "<a href='#abc'>Abc</a>"},
			{"transparent", "a.css", ".x { border-color: transparent; }"},
			{"currentColor", "a.css", ".x { color: currentColor; }"},
			{"cssBlockComment", "a.css", "/* palette: #fff rgb(10, 10, 12) rgba(0, 0, 0, 0.5) */\n.x { color: var(--bg-canvas); }"},
			{"cssBlockCommentMultiline", "a.css", "/*\n * legacy #0A0A0C\n */\n.x { color: var(--bg-canvas); }\n/* x */"},
			{"htmlComment", "t.html", "<!-- legacy #0A0A0C and style=\"color: red\" -->\n<div></div>"},
			{"templateComment", "t.html", "{{/* oklch(0.5 0.01 180) */}}\n<div></div>"},
		}

		for _, tc := range mustAllow {
			tc := tc
			t.Run("allow_"+tc.name, func(t *testing.T) {
				t.Parallel()

				if got := scanTokenViolations(tc.relPath, tc.src); len(got) != 0 {
					t.Errorf("scanTokenViolations(%q) reported false positives: %v",
						tc.relPath, formatViolations(got))
				}
			})
		}
	})
}

// formatViolations renders violations for use in test failure messages.
//
// Pre-conditions:
//   - vs may be nil or empty.
//
// Post-conditions:
//   - Each violation is rendered as "file:line: match" and the entries are
//     joined with ", "; an empty or nil slice renders as "[]".
func formatViolations(vs []tokenViolation) string {
	if len(vs) == 0 {
		return "[]"
	}
	parts := make([]string, 0, len(vs))
	for _, v := range vs {
		parts = append(parts, fmt.Sprintf("%s:%d: %s", v.File, v.Line, v.Match))
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// baseTemplate renders the parsed "base" and "status_badge" templates for the
// assertions below.
//
// Pre-conditions:
//   - TemplatesFS resolves and contains a readable "base.html".
//
// Post-conditions:
//   - Returns a template set holding at least the "base" and "status_badge"
//     definitions, or fails the test fatally.
func baseTemplate(t *testing.T) *template.Template {
	t.Helper()

	tmplFS, err := TemplatesFS()
	if err != nil {
		t.Fatalf("TemplatesFS: %v", err)
	}
	tmpl, err := template.ParseFS(tmplFS, "base.html")
	if err != nil {
		t.Fatalf("parse base.html: %v", err)
	}
	if tmpl == nil {
		t.Fatalf("parse base.html returned a nil template set")
	}
	return tmpl
}

// renderTemplate executes name against data and returns the produced markup.
//
// Pre-conditions:
//   - tmpl is non-nil and defines name.
//   - data is a value legal for html/template execution against name.
//
// Post-conditions:
//   - Returns the full rendered output, or fails the test fatally when the
//     execution errors.
func renderTemplate(t *testing.T, tmpl *template.Template, name string, data any) string {
	t.Helper()

	if tmpl == nil {
		t.Fatalf("renderTemplate(%q): nil template set", name)
	}
	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, name, data); err != nil {
		t.Fatalf("execute %q with %#v: %v", name, data, err)
	}
	return buf.String()
}

// assertContainsAll reports every needle missing from haystack.
//
// Pre-conditions:
//   - needles may be empty, in which case the assertion is vacuous.
//
// Post-conditions:
//   - The test is marked failed once per absent needle; no other state changes.
func assertContainsAll(t *testing.T, haystack string, needles []string) {
	t.Helper()

	for _, needle := range needles {
		if !strings.Contains(haystack, needle) {
			t.Errorf("expected content to contain %q", needle)
		}
	}
}

// TestBaseTemplate locks the document shell, the component stylesheet delivery
// and the status badge triad contract of templates/base.html.
//
// Pre-conditions:
//   - TemplatesFS exposes a readable "base.html" defining "base" and
//     "status_badge".
//   - ReadStaticAsset resolves "css/components.css".
//   - StaticHandler serves GET /static/css/components.css with the shared
//     CacheControlStatic and StrictCSPHeader middleware values.
//
// Post-conditions:
//   - Subtest 1 asserts a 200 text/css response carrying the cache policy, the
//     CSP header, a non-empty ETag and a body byte-identical to the asset.
//   - Subtest 2 asserts components.css declares the cascade layers, the
//     responsive breakpoints, the reduced-motion guard, the focus, skip-link,
//     safe-zone, skeleton and tabular-numeral contracts.
//   - Subtest 3 asserts each canonical status key renders its modifier class,
//     a 16x16 aria-hidden glyph, its uppercase label, the spinner for
//     "generating", and a honoured Label override.
//   - Subtest 4 asserts 16 concurrent executions of "base" all succeed and
//     produce the same non-empty markup.
func TestBaseTemplate(t *testing.T) {
	t.Parallel()

	t.Run("ComponentsCSSServedViaStaticHandler", func(t *testing.T) {
		t.Parallel()

		wantBytes, err := ReadStaticAsset("css/components.css")
		if err != nil {
			t.Fatalf("ReadStaticAsset css/components.css: %v", err)
		}
		if len(wantBytes) == 0 {
			t.Fatalf("css/components.css is empty")
		}

		req := httptest.NewRequest(http.MethodGet, "/static/css/components.css", nil)
		rec := httptest.NewRecorder()
		StaticHandler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
		}
		if got := rec.Header().Get("Content-Type"); got != "text/css; charset=utf-8" {
			t.Errorf("Content-Type = %q, want %q", got, "text/css; charset=utf-8")
		}
		if got := rec.Header().Get("Cache-Control"); got != CacheControlStatic {
			t.Errorf("Cache-Control = %q, want %q", got, CacheControlStatic)
		}
		if got := rec.Header().Get("Content-Security-Policy"); got != StrictCSPHeader {
			t.Errorf("Content-Security-Policy = %q, want %q", got, StrictCSPHeader)
		}
		if got := rec.Header().Get("ETag"); got == "" {
			t.Errorf("ETag is empty; static assets must be validator-cacheable")
		}

		served, readErr := io.ReadAll(rec.Body)
		if readErr != nil {
			t.Fatalf("read response body: %v", readErr)
		}
		if !bytes.Equal(served, wantBytes) {
			t.Errorf("served body (%d bytes) differs from embedded css/components.css (%d bytes)",
				len(served), len(wantBytes))
		}
	})

	t.Run("ComponentsCSSLayerResponsiveAndCLSContracts", func(t *testing.T) {
		t.Parallel()

		raw, err := ReadStaticAsset("css/components.css")
		if err != nil {
			t.Fatalf("ReadStaticAsset css/components.css: %v", err)
		}
		css := string(raw)

		assertContainsAll(t, css, []string{
			"@layer reset, tokens, layout, components, utilities;",
			"@layer reset",
			"@layer layout",
			"@layer components",
			"@layer utilities",
			"@media (prefers-reduced-motion: reduce)",
			"min-width: 768px",
			"min-width: 1200px",
			"min-width: 2048px",
			":focus-visible",
			".skip-link",
			".safezone-overlay",
			".sz-dead",
			".sz-thumb",
			".sz-ass",
			".skeleton-quota-strip",
			".skeleton-queue-card",
			".skeleton-stage",
			".tnum",
			".mono-tnum",
		})
	})

	t.Run("StatusBadgeTriads", func(t *testing.T) {
		t.Parallel()

		tmpl := baseTemplate(t)

		cases := []struct {
			key   string
			label string
		}{
			{"approved", "APPROVED"},
			{"pending", "PENDING"},
			{"generating", "GENERATING"},
			{"quota", "QUOTA DEFERRED"},
			{"degraded", "DEGRADED"},
			{"failed", "FAILED"},
		}

		for _, tc := range cases {
			tc := tc
			t.Run(tc.key, func(t *testing.T) {
				t.Parallel()

				out := renderTemplate(t, tmpl, "status_badge", map[string]any{"Key": tc.key})

				needles := []string{
					"status-badge--" + tc.key,
					"<svg",
					`width="16"`,
					`height="16"`,
					`viewBox="0 0 16 16"`,
					`aria-hidden="true"`,
					tc.label,
				}
				if tc.key == "generating" {
					needles = append(needles, "glyph-spin")
				}
				assertContainsAll(t, out, needles)
			})
		}

		t.Run("label_override", func(t *testing.T) {
			t.Parallel()

			out := renderTemplate(t, tmpl, "status_badge", map[string]any{
				"Key":   "pending",
				"Label": "SCRIPT GATE",
			})

			assertContainsAll(t, out, []string{
				"status-badge--pending",
				"<svg",
				`width="16"`,
				`height="16"`,
				`viewBox="0 0 16 16"`,
				`aria-hidden="true"`,
				"SCRIPT GATE",
			})
			if strings.Contains(out, "PENDING") {
				t.Errorf("Label override leaked the default label: %s", out)
			}
		})
	})

	t.Run("ConcurrentRendering", func(t *testing.T) {
		t.Parallel()

		tmpl := baseTemplate(t)

		const workers = 16
		type result struct {
			html string
			err  error
		}

		results := make([]result, workers)
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func(idx int) {
				defer wg.Done()

				var buf bytes.Buffer
				execErr := tmpl.ExecuteTemplate(&buf, "base", map[string]any{"ActiveNav": "review"})
				results[idx] = result{html: buf.String(), err: execErr}
			}(i)
		}
		wg.Wait()

		var reference string
		for i := 0; i < workers; i++ {
			if results[i].err != nil {
				t.Fatalf("concurrent render %d failed: %v", i, results[i].err)
			}
			if results[i].html == "" {
				t.Fatalf("concurrent render %d produced empty markup", i)
			}
			if i == 0 {
				reference = results[i].html
				continue
			}
			if results[i].html != reference {
				t.Errorf("concurrent render %d differs from render 0", i)
			}
		}

		assertContainsAll(t, reference, []string{"<!DOCTYPE html>", `aria-current="page"`})
	})

	t.Run("BaseHTMLWCAGLandmarksAndAssets", testBaseHTMLWCAGLandmarksAndAssets)
}

// wcagNavRoutes lists the primary navigation destinations that the header nav
// of base.html must expose, in canonical order.
//
// Pre-conditions:
//   - Values are route slugs as also used by the ActiveNav template contract.
//
// Post-conditions:
//   - The audit requires one nav anchor per entry with href "/" + entry, and
//     renders one ActiveNav case per entry.
var wcagNavRoutes = []string{"review", "channels", "health", "analytics"}

// wcagRequiredDialogs lists the dialog ids that base.html must render.
//
// Pre-conditions:
//   - Each entry is a document-unique element id.
//
// Post-conditions:
//   - The audit fails when any entry is absent or is not a <dialog>.
var wcagRequiredDialogs = []string{"command-palette", "shortcut-dialog", "action-modal"}

// wcagHtmxScript and wcagTriageScript are the two embedded scripts base.html is allowed to load.
const wcagHtmxScript = "/static/vendor/htmx-2.0.4.min.js"
const wcagTriageScript = "/static/js/triage-keys.js"

// landmarkAnchor records the anchor attributes the WCAG audit inspects.
//
// Pre-conditions:
//   - Values are produced only by the markup walker; each field holds the raw
//     rendered attribute value and is "" when that attribute is absent.
//
// Post-conditions:
//   - Pos is the 1-based start-element ordinal within the document, which lets
//     the audit order the skip link against <header> and <main>.
type landmarkAnchor struct {
	Href        string
	Class       string
	AriaCurrent string
	Pos         int
}

// renderedScript records one rendered script element for the asset audit.
//
// Pre-conditions:
//   - Values are produced only by the markup walker.
//
// Post-conditions:
//   - Defer reports the presence of the boolean defer attribute, and Text is
//     the concatenated character data found between the tags.
type renderedScript struct {
	Src   string
	Defer bool
	Text  string
}

// markupNode is an element kept on the walker stack while it is open.
//
// Pre-conditions:
//   - attrs holds lower-cased attribute names and must never be nil.
//   - dialogNo is the index of the element in the dialog list, or -1 when the
//     element is not a dialog.
//
// Post-conditions:
//   - Instances are inert data used for ancestor lookups only.
type markupNode struct {
	name     string
	attrs    map[string]string
	dialogNo int
}

// snippetAt renders a short window of s around index i for failure messages.
//
// Pre-conditions:
//   - 0 <= i <= len(s).
//
// Post-conditions:
//   - Returns at most 64 bytes of s centred near i, clamped to the bounds of s.
func snippetAt(s string, i int) string {
	const width = 32
	lo := i - width
	if lo < 0 {
		lo = 0
	}
	hi := i + width
	if hi > len(s) {
		hi = len(s)
	}
	return strings.TrimSpace(s[lo:hi])
}

// assertWithinMain reports an error when needle is absent from the main region.
//
// Pre-conditions:
//   - label names the rendering case and is used only in failure messages.
//   - markup is complete rendered document text.
//
// Post-conditions:
//   - The test is marked failed when markup lacks <main> or </main>, or when
//     needle does not occur between them; otherwise nothing happens.
func assertWithinMain(t *testing.T, label, markup, needle string) {
	t.Helper()

	start := strings.Index(markup, "<main")
	if start < 0 {
		t.Errorf("%s: rendered markup has no <main> element", label)
		return
	}
	rel := strings.Index(markup[start:], "</main")
	if rel < 0 {
		t.Errorf("%s: rendered markup has no </main> element", label)
		return
	}
	if !strings.Contains(markup[start:start+rel], needle) {
		t.Errorf("%s: expected <main> to contain %q", label, needle)
	}
}

// auditRenderedBaseMarkup asserts the WCAG landmark, asset isolation and dialog
// contract on one rendering of base.html.
//
// Pre-conditions:
//   - label names the rendering case and is used only in failure messages.
//   - markup is the complete rendered output of the "base" template.
//   - activeNav is the ActiveNav value handed to that render, "" when the render
//     carried no active navigation entry.
//
// Post-conditions:
//   - The test is marked failed once per violated contract: doctype and lang,
//     absence of absolute URLs and emoji, token-before-component stylesheet
//     order, skip link placement, primary nav contents and aria-current count,
//     the main landmark, the alert and toast live regions, the three dialogs
//     with their labels and dialog forms, and the single deferred htmx script.
//   - A decoder error other than io.EOF fails the test fatally.
func auditRenderedBaseMarkup(t *testing.T, label, markup, activeNav string) {
	t.Helper()

	if trimmed := strings.TrimSpace(markup); !strings.HasPrefix(trimmed, "<!DOCTYPE html>") {
		t.Errorf("%s: markup must start with <!DOCTYPE html>, starts with %q", label, snippetAt(trimmed, 0))
	}
	if !strings.Contains(markup, `<html lang="en">`) {
		t.Errorf("%s: markup must contain <html lang=\"en\">", label)
	}

	for _, banned := range []string{"http://", "https://"} {
		if idx := strings.Index(markup, banned); idx >= 0 {
			t.Errorf("%s: markup must not reference absolute URL %q, found near %q",
				label, banned, snippetAt(markup, idx))
		}
	}

	for _, r := range markup {
		if unicode.IsSpace(r) {
			continue
		}
		if r >= 0x1F300 {
			t.Errorf("%s: markup must not contain emoji, found %q (U+%04X)", label, r, r)
			break
		}
	}

	const (
		tokensLink     = `<link rel="stylesheet" href="/static/css/tokens.css">`
		componentsLink = `<link rel="stylesheet" href="/static/css/components.css">`
	)
	tokensAt := strings.Index(markup, tokensLink)
	componentsAt := strings.Index(markup, componentsLink)
	if tokensAt < 0 {
		t.Errorf("%s: markup must contain %s", label, tokensLink)
	}
	if componentsAt < 0 {
		t.Errorf("%s: markup must contain %s", label, componentsLink)
	}
	if tokensAt >= 0 && componentsAt >= 0 && tokensAt > componentsAt {
		t.Errorf("%s: %s must appear before %s", label, tokensLink, componentsLink)
	}

	var (
		stack []markupNode

		pos         int
		ids         = map[string]markupNode{}
		bodyAnchors []landmarkAnchor
		navAnchors  []landmarkAnchor
		dialogs     []markupNode
		dialogForms []bool
		scripts     []renderedScript

		headerPos = -1
		mainPos   = -1
		navPos    = -1
		navInHdr  bool
		mainAttrs map[string]string
	)

	inElement := func(name string, pred func(map[string]string) bool) bool {
		for i := len(stack) - 1; i >= 0; i-- {
			if stack[i].name != name {
				continue
			}
			if pred == nil || pred(stack[i].attrs) {
				return true
			}
		}
		return false
	}
	isPrimaryNav := func(attrs map[string]string) bool {
		return attrs["aria-label"] == "Primary"
	}
	currentDialog := func() int {
		for i := len(stack) - 1; i >= 0; i-- {
			if stack[i].name == "dialog" {
				return stack[i].dialogNo
			}
		}
		return -1
	}

	dec := xml.NewDecoder(strings.NewReader(markup))
	dec.Strict = false
	dec.AutoClose = xml.HTMLAutoClose
	dec.Entity = xml.HTMLEntity

	for {
		tok, decErr := dec.Token()
		if decErr == io.EOF {
			break
		}
		if decErr != nil {
			t.Fatalf("%s: decode rendered markup: %v", label, decErr)
		}

		switch el := tok.(type) {
		case xml.StartElement:
			pos++
			name := strings.ToLower(el.Name.Local)
			attrs := make(map[string]string, len(el.Attr))
			for _, a := range el.Attr {
				attrs[strings.ToLower(a.Name.Local)] = a.Value
			}

			node := markupNode{name: name, attrs: attrs, dialogNo: -1}
			if name == "dialog" {
				node.dialogNo = len(dialogs)
				dialogs = append(dialogs, node)
				dialogForms = append(dialogForms, false)
			}
			stack = append(stack, node)

			if id := attrs["id"]; id != "" {
				if _, seen := ids[id]; !seen {
					ids[id] = node
				}
			}

			switch name {
			case "a":
				anchor := landmarkAnchor{
					Href:        attrs["href"],
					Class:       attrs["class"],
					AriaCurrent: attrs["aria-current"],
					Pos:         pos,
				}
				if len(bodyAnchors) == 0 && inElement("body", nil) {
					bodyAnchors = append(bodyAnchors, anchor)
				}
				if inElement("nav", isPrimaryNav) {
					navAnchors = append(navAnchors, anchor)
				}
			case "header":
				if headerPos < 0 {
					headerPos = pos
				}
			case "main":
				if mainPos < 0 {
					mainPos, mainAttrs = pos, attrs
				}
			case "nav":
				if navPos < 0 && isPrimaryNav(attrs) {
					navPos = pos
					navInHdr = inElement("header", nil)
				}
			case "form":
				if no := currentDialog(); no >= 0 && strings.EqualFold(attrs["method"], "dialog") {
					dialogForms[no] = true
				}
			case "script":
				_, deferred := attrs["defer"]
				scripts = append(scripts, renderedScript{Src: attrs["src"], Defer: deferred})
			}
		case xml.EndElement:
			name := strings.ToLower(el.Name.Local)
			for i := len(stack) - 1; i >= 0; i-- {
				if stack[i].name == name {
					stack = stack[:i]
					break
				}
			}
		case xml.CharData:
			if len(stack) > 0 && stack[len(stack)-1].name == "script" && len(scripts) > 0 {
				scripts[len(scripts)-1].Text += string(el)
			}
		}
	}

	if headerPos < 0 {
		t.Errorf("%s: markup must contain <header>", label)
	}
	if mainPos < 0 {
		t.Errorf("%s: markup must contain <main id=\"main-content\" tabindex=\"-1\">", label)
	} else {
		if mainAttrs["id"] != "main-content" {
			t.Errorf("%s: <main> id = %q, want %q", label, mainAttrs["id"], "main-content")
		}
		if mainAttrs["tabindex"] != "-1" {
			t.Errorf("%s: <main> tabindex = %q, want %q", label, mainAttrs["tabindex"], "-1")
		}
	}

	if len(bodyAnchors) == 0 {
		t.Errorf("%s: markup must contain a skip link <a> inside <body>", label)
	} else {
		first := bodyAnchors[0]
		if !strings.Contains(first.Class, "skip-link") {
			t.Errorf("%s: first <a> in <body> class = %q, want it to contain %q", label, first.Class, "skip-link")
		}
		if first.Href != "#main-content" {
			t.Errorf("%s: first <a> in <body> href = %q, want %q", label, first.Href, "#main-content")
		}
		if headerPos >= 0 && first.Pos >= headerPos {
			t.Errorf("%s: skip link must precede <header>", label)
		}
		if mainPos >= 0 && first.Pos >= mainPos {
			t.Errorf("%s: skip link must precede <main>", label)
		}
	}

	if navPos < 0 {
		t.Errorf("%s: markup must contain <nav aria-label=\"Primary\">", label)
	} else {
		if !navInHdr {
			t.Errorf("%s: <nav aria-label=\"Primary\"> must be inside <header>", label)
		}
		hrefs := map[string]bool{}
		currentCount := 0
		currentHref := ""
		for _, a := range navAnchors {
			hrefs[a.Href] = true
			if a.AriaCurrent == "page" {
				currentCount++
				currentHref = a.Href
			}
		}
		for _, route := range wcagNavRoutes {
			if !hrefs["/"+route] {
				t.Errorf("%s: primary nav must link %q", label, "/"+route)
			}
		}
		wantCount, wantHref := 0, ""
		if activeNav != "" {
			wantCount, wantHref = 1, "/"+activeNav
		}
		if currentCount != wantCount {
			t.Errorf("%s: primary nav aria-current=\"page\" count = %d, want %d (ActiveNav=%q)",
				label, currentCount, wantCount, activeNav)
		}
		if wantCount == 1 && currentHref != wantHref {
			t.Errorf("%s: aria-current=\"page\" href = %q, want %q", label, currentHref, wantHref)
		}
	}

	for _, region := range []struct {
		id   string
		role string
		live string
	}{
		{id: "alert-region", role: "alert", live: "assertive"},
		{id: "toast-region", role: "status", live: "polite"},
	} {
		node, ok := ids[region.id]
		if !ok {
			t.Errorf("%s: markup must contain an element with id=%q", label, region.id)
			continue
		}
		if node.attrs["role"] != region.role {
			t.Errorf("%s: #%s role = %q, want %q", label, region.id, node.attrs["role"], region.role)
		}
		if node.attrs["aria-live"] != region.live {
			t.Errorf("%s: #%s aria-live = %q, want %q", label, region.id, node.attrs["aria-live"], region.live)
		}
	}

	for _, id := range wcagRequiredDialogs {
		if node, ok := ids[id]; !ok || node.name != "dialog" {
			t.Errorf("%s: markup must contain <dialog id=%q>", label, id)
		}
	}
	for _, d := range dialogs {
		id := d.attrs["id"]
		labelledBy := d.attrs["aria-labelledby"]
		if labelledBy == "" {
			t.Errorf("%s: <dialog id=%q> must carry a non-empty aria-labelledby", label, id)
		} else if _, ok := ids[labelledBy]; !ok {
			t.Errorf("%s: <dialog id=%q> aria-labelledby=%q does not reference an existing id", label, id, labelledBy)
		}
		if !dialogForms[d.dialogNo] {
			t.Errorf("%s: <dialog id=%q> must contain a <form method=\"dialog\"> descendant", label, id)
		}
	}

	htmxCount := 0
	triageCount := 0
	for _, s := range scripts {
		switch s.Src {
		case wcagHtmxScript:
			htmxCount++
		case wcagTriageScript:
			triageCount++
		default:
			t.Errorf("%s: unexpected <script src=%q>; only %q and %q are permitted", label, s.Src, wcagHtmxScript, wcagTriageScript)
			continue
		}
		if !s.Defer {
			t.Errorf("%s: <script src=%q> must be deferred", label, s.Src)
		}
		if strings.TrimSpace(s.Text) != "" {
			t.Errorf("%s: <script src=%q> must be empty, got %q", label, s.Src, snippetAt(s.Text, 0))
		}
	}
	if htmxCount != 1 {
		t.Errorf("%s: <script src=%q defer> count = %d, want 1", label, wcagHtmxScript, htmxCount)
	}
	if triageCount != 1 {
		t.Errorf("%s: <script src=%q defer> count = %d, want 1", label, wcagTriageScript, triageCount)
	}
}

// testBaseHTMLWCAGLandmarksAndAssets renders base.html across the whole
// ActiveNav matrix and audits every rendering for the WCAG landmark, asset
// isolation and dialog contracts.
//
// Pre-conditions:
//   - TemplatesFS exposes a readable "base.html" defining "base", "title" and
//     "content".
//   - base.html links tokens.css before components.css, exposes the skip link,
//     header nav, main landmark, live regions and the three dialogs, and loads
//     exactly the vendored htmx script and the embedded triage-keys script.
//
// Post-conditions:
//   - Seven renderings (nil data, empty data, one per nav route and a child
//     override) are audited; the child override additionally asserts its own
//     title and renders its content block inside <main>.
//   - No shared template state is mutated: the child override runs on a clone.
func testBaseHTMLWCAGLandmarksAndAssets(t *testing.T) {
	t.Parallel()

	base := baseTemplate(t)

	type renderCase struct {
		name       string
		tmpl       *template.Template
		data       any
		activeNav  string
		wantTitle  string
		wantInMain string
	}

	cases := []renderCase{
		{name: "nil_data", tmpl: base, data: nil},
		{name: "empty_data", tmpl: base, data: map[string]any{}},
	}
	for _, route := range wcagNavRoutes {
		cases = append(cases, renderCase{
			name:      "active_nav_" + route,
			tmpl:      base,
			data:      map[string]any{"ActiveNav": route},
			activeNav: route,
		})
	}

	child, err := base.Clone()
	if err != nil {
		t.Fatalf("clone base template: %v", err)
	}
	child, err = child.Parse(`{{define "title"}}Custom View{{end}}{{define "content"}}<section aria-label="Test">Hello</section>{{end}}`)
	if err != nil {
		t.Fatalf("parse child overrides: %v", err)
	}
	cases = append(cases, renderCase{
		name:       "child_override",
		tmpl:       child,
		data:       map[string]any{"ActiveNav": "review"},
		activeNav:  "review",
		wantTitle:  "<title>Custom View</title>",
		wantInMain: `<section aria-label="Test">Hello</section>`,
	})

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			out := renderTemplate(t, tc.tmpl, "base", tc.data)
			auditRenderedBaseMarkup(t, tc.name, out, tc.activeNav)

			if tc.wantTitle != "" {
				assertContainsAll(t, out, []string{tc.wantTitle})
			}
			if tc.wantInMain != "" {
				assertWithinMain(t, tc.name, out, tc.wantInMain)
			}
		})
	}
}
