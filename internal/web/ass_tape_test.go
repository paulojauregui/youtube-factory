package web

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/paulojauregui/youtube-factory/internal/composite"
)

const (
	assFontFamily = "Outfit"
	assFontSize   = 64
	assDuration   = 12.0
	degradedMsg   = "Alignment metadata unavailable -- full script shown"
)

// newTestTimings builds a monotonically increasing word-timing document from words.
// Pre-conditions: every word is non-blank and free of ASS control characters.
// Post-conditions: schema version 1, two-word scenes, strictly increasing start times.
func newTestTimings(words ...string) WordTimingsDocument {
	doc := WordTimingsDocument{SchemaVersion: 1, Language: "en", AudioDurationSec: assDuration, Model: "m"}
	for i, w := range words {
		start := float64(i) * 0.4
		doc.Words = append(doc.Words, WordTiming{Index: i, SceneNumber: i/2 + 1, Word: w,
			Start: start, End: start + 0.35, Score: 0.91, Interpolated: i%3 == 0})
	}
	return doc
}

// timingsJSON renders a word-timings payload with numeric fields injected verbatim.
// Pre-conditions: duration and each word's start/end/score token is JSON number text.
// Post-conditions: returns JSON in the frozen wire schema with indices 0..n-1 and 2-word scenes.
func timingsJSON(version int, duration string, words ...[4]string) string {
	parts := make([]string, len(words))
	for i, w := range words {
		parts[i] = fmt.Sprintf(`{"index":%d,"scene_number":%d,"word":%q,"start":%s,"end":%s,"score":%s,"interpolated":false}`,
			i, i/2+1, w[0], w[1], w[2], w[3])
	}
	return fmt.Sprintf(`{"schema_version":%d,"language":"en","audio_duration_sec":%s,"model":"m","words":[%s]}`,
		version, duration, strings.Join(parts, ","))
}

// spacedTokens renders n sequential word tokens for bulk payload cases.
// Pre-conditions: gap > 0 and n >= 0.
// Post-conditions: tokens advance by gap seconds with 0.8*gap second word durations.
func spacedTokens(n int, gap float64) [][4]string {
	out := make([][4]string, n)
	for i := range out {
		start := float64(i) * gap
		out[i] = [4]string{"w", strconv.FormatFloat(start, 'f', -1, 64), strconv.FormatFloat(start+gap*0.8, 'f', -1, 64), "0.91"}
	}
	return out
}

// validASSHeader returns a safe-zone compliant ASS preamble used by parse and render cases.
// Pre-conditions: font is non-empty and size is positive.
// Post-conditions: header declares PlayRes 1080x1920, Alignment 2, MarginL/R 180, MarginV 480.
func validASSHeader(font string, size int) string {
	return "[Script Info]\nScriptType: v4.00+\nPlayResX: 1080\nPlayResY: 1920\n\n[V4+ Styles]\n" +
		"Format: Name, Fontname, Fontsize, PrimaryColour, Alignment, MarginL, MarginR, MarginV\n" +
		fmt.Sprintf("Style: %s,%s,%d,&H00FFFFFF,2,180,180,480\n", font, font, size) +
		"\n[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n"
}

// assDialogue formats a single ASS dialogue event line.
// Pre-conditions: start and end are formatted timestamps and text has no newlines.
// Post-conditions: returns a dialogue line appendable to a valid header.
func assDialogue(start, end, style, text string) string {
	return fmt.Sprintf("Dialogue: 0,%s,%s,%s,,0,0,0,,%s\n", start, end, style, text)
}

// requireInvalid asserts that err wraps the sentinel ErrASSTapeInvalid.
// Pre-conditions: err is the error returned by a parsing, edit or validation helper.
// Post-conditions: fails the test unless errors.Is(err, ErrASSTapeInvalid) holds.
func requireInvalid(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrASSTapeInvalid) {
		t.Fatalf("expected ErrASSTapeInvalid, got %v", err)
	}
}

// assertWrapLimits checks rendered events against the frozen line and line-length limits.
// Pre-conditions: ass is the output of RenderSafeZoneASS.
// Post-conditions: every dialogue text respects the composite limits and at least one event was read.
func assertWrapLimits(t *testing.T, ass string) {
	t.Helper()
	seen := 0
	for _, line := range strings.Split(ass, "\n") {
		if !strings.HasPrefix(line, "Dialogue:") {
			continue
		}
		seen++
		idx := strings.LastIndex(line, ",,")
		if idx < 0 {
			t.Fatalf("dialogue without text field: %q", line)
		}
		lines := strings.Split(line[idx+2:], `\N`)
		if len(lines) > composite.MaxASSLinesPerEvent {
			t.Fatalf("text wraps to %d lines (max %d): %q", len(lines), composite.MaxASSLinesPerEvent, line)
		}
		for _, l := range lines {
			if n := len([]rune(strings.TrimSpace(l))); n > composite.SoftMaxASSLineChars {
				t.Fatalf("line %q has %d chars (max %d)", l, n, composite.SoftMaxASSLineChars)
			}
		}
	}
	if seen == 0 {
		t.Fatal("rendered ass contains no dialogue events")
	}
}

// TestASSTape exercises the frozen ASS tape API of ass_tape.go end to end.
// Pre-conditions: the package exposes the frozen tape and composite contracts unchanged.
// Post-conditions: parsing, editing, timestamp, render, view and concurrency invariants all hold.
func TestASSTape(t *testing.T) {
	t.Parallel()
	t.Run("ParseWordTimingsJSON", func(t *testing.T) {
		t.Parallel()
		for _, raw := range []string{"", "{", "not json", `{"words":[{"index":0`, timingsJSON(1, "12")} {
			_, err := ParseWordTimingsJSON([]byte(raw))
			requireInvalid(t, err)
		}
		for _, duration := range []string{"-1", "NaN", "1e999"} {
			_, err := ParseWordTimingsJSON([]byte(timingsJSON(1, duration, spacedTokens(3, 0.4)...)))
			requireInvalid(t, err)
		}
		for _, tc := range []struct {
			name      string
			at, field int
			token     string
		}{
			{"negative start", 1, 1, "-0.5"}, {"nan start", 1, 1, "NaN"}, {"inf end", 1, 2, "1e999"},
			{"end before start", 1, 2, "0.10"}, {"non monotonic start", 2, 1, "0.20"},
			{"blank word", 1, 0, "   "}, {"open brace", 1, 0, "a{b"}, {"close brace", 1, 0, "a}b"},
			{"ass newline tag", 1, 0, `a\Nb`},
		} {
			words := spacedTokens(3, 0.4)
			words[tc.at][tc.field] = tc.token
			_, err := ParseWordTimingsJSON([]byte(timingsJSON(1, "12", words...)))
			requireInvalid(t, err)
		}
		bulk := spacedTokens(MaxASSTapeWords+1, 0.001)
		if _, err := ParseWordTimingsJSON([]byte(timingsJSON(1, "60", bulk...))); !errors.Is(err, ErrASSTapeInvalid) {
			t.Fatalf("over word cap: expected ErrASSTapeInvalid, got %v", err)
		}
		accepted, err := ParseWordTimingsJSON([]byte(timingsJSON(1, "60", bulk[:MaxASSTapeWords]...)))
		if err != nil || len(accepted.Words) != MaxASSTapeWords {
			t.Fatalf("exact cap: %d words accepted, err %v", len(accepted.Words), err)
		}
		for _, version := range []int{0, -7} {
			got, err := ParseWordTimingsJSON([]byte(timingsJSON(version, "12", spacedTokens(2, 0.4)...)))
			if err != nil || got.SchemaVersion != 1 {
				t.Fatalf("schema version %d: normalised to %d, err %v", version, got.SchemaVersion, err)
			}
		}
	})
	t.Run("ParseASSCues", func(t *testing.T) {
		t.Parallel()
		header := validASSHeader(assFontFamily, assFontSize)
		cues, err := ParseASSCues(header +
			assDialogue("0:00:04.00", "0:00:06.00", assFontFamily, `{\b1}later{\b0} text`) +
			assDialogue("0:00:00.00", "0:00:02.00", assFontFamily, `first line\Nsecond line`))
		if err != nil || len(cues) != 2 {
			t.Fatalf("valid ass: %d cues, err %v", len(cues), err)
		}
		first, second := cues[0], cues[1]
		if first.CueNumber != 1 || second.CueNumber != 2 || first.StartSec != 0 || first.EndSec != 2 || second.StartSec != 4 {
			t.Fatalf("cue numbering or ordering: %+v", cues)
		}
		if first.StartFormatted != "0:00:00.00" || first.EndFormatted != "0:00:02.00" {
			t.Fatalf("formatted stamps: %q / %q", first.StartFormatted, first.EndFormatted)
		}
		if strings.ContainsAny(first.Text, `{}\`) || !strings.Contains(first.Text, "first line second line") ||
			strings.Contains(first.Text, "  ") {
			t.Fatalf("overrides or newline tag not normalised: %q", first.Text)
		}
		if len(first.Words) == 0 || first.Words[0].Word != "first" {
			t.Fatalf("words not populated: %+v", first.Words)
		}
		for _, w := range first.Words {
			if w.StartAttr == "" || w.EndAttr == "" || w.StartFormatted == "" {
				t.Fatalf("word attributes missing: %+v", w)
			}
		}
		breaching := strings.Replace(header, "PlayResX: 1080", "PlayResX: 1920", 1)
		breaching = strings.Replace(breaching, ",2,180,180,480", ",5,179,180,480", 1)
		breaching += assDialogue("0:00:00.00", "0:00:02.00", assFontFamily, "wide margin")
		_, err = ParseASSCues(breaching)
		if !errors.Is(err, ErrASSTapeSafeZone) || !errors.Is(err, composite.ErrSafeZoneViolation) {
			t.Fatalf("safe zone: expected ErrASSTapeSafeZone wrapping composite.ErrSafeZoneViolation, got %v", err)
		}
		for _, line := range []string{
			assDialogue("0:00:01.0", "0:00:03.00", assFontFamily, "short fraction"),
			assDialogue("0-00-01.00", "0:00:03.00", assFontFamily, "dash separated"),
		} {
			_, err := ParseASSCues(header + line)
			requireInvalid(t, err)
		}
	})
	t.Run("ApplyWordEdits", func(t *testing.T) {
		t.Parallel()
		doc := newTestTimings("alpha", "beta", "gamma")
		before := append([]WordTiming(nil), doc.Words...)
		edited, err := ApplyWordEdits(doc, []WordLexicalEdit{{Index: 0, Word: "Alpha"}, {Index: 2, Word: "Gamma!"}})
		if err != nil {
			t.Fatalf("apply edits: unexpected error %v", err)
		}
		if doc.Words[0].Word != "alpha" || doc.Words[2].Word != "gamma" {
			t.Fatalf("caller slice mutated: %+v", doc.Words)
		}
		if edited.Words[0].Word != "Alpha" || edited.Words[2].Word != "Gamma!" {
			t.Fatalf("edits not applied: %+v", edited.Words)
		}
		for i := range before {
			if edited.Words[i].Start != before[i].Start || edited.Words[i].End != before[i].End ||
				edited.Words[i].Score != before[i].Score || edited.Words[i].Interpolated != before[i].Interpolated {
				t.Fatalf("timing fields changed for word %d", i)
			}
		}
		for _, edits := range [][]WordLexicalEdit{
			{{Index: -1, Word: "bad"}}, {{Index: len(doc.Words), Word: "bad"}},
			{{Index: 0, Word: ""}}, {{Index: 0, Word: "   "}},
			{{Index: 0, Word: "a{b"}}, {{Index: 0, Word: `a\Nb`}},
		} {
			_, err := ApplyWordEdits(doc, edits)
			requireInvalid(t, err)
		}
	})
	t.Run("TimestampsAndActiveWord", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			in   float64
			want string
		}{{0, "0:00:00.00"}, {-0.5, "0:00:00.00"}, {59.995, "0:01:00.00"}, {3661.25, "1:01:01.25"}} {
			if got := FormatASSTimestamp(tc.in); got != tc.want {
				t.Fatalf("FormatASSTimestamp(%v) = %q, want %q", tc.in, got, tc.want)
			}
		}
		for _, tc := range []struct {
			in   string
			want float64
		}{{"0:00:00.00", 0}, {"01:01.50", 61.5}, {"1:01:01.25", 3661.25}} {
			got, err := ParseASSTimestamp(tc.in)
			if err != nil || math.Abs(got-tc.want) > 1e-9 {
				t.Fatalf("ParseASSTimestamp(%q) = %v, want %v, err %v", tc.in, got, tc.want, err)
			}
		}
		for _, bad := range []string{"", "-0:00:01.00", "0:60:00.00", "0:00:01.0", "bad"} {
			_, err := ParseASSTimestamp(bad)
			requireInvalid(t, err)
		}
		words := newTestTimings("one", "two", "three").Words
		last := len(words) - 1
		for _, tc := range []struct {
			name string
			at   float64
			want int
		}{
			{"before start", -0.01, -1}, {"nan", math.NaN(), -1}, {"exact start", words[1].Start, 1},
			{"inter-word gap", words[0].End + 0.02, -1}, {"final end", words[last].End, last},
			{"past end", words[last].End + 1, -1},
		} {
			if got := FindActiveWordIndex(words, tc.at); got != tc.want {
				t.Fatalf("%s: got %d, want %d", tc.name, got, tc.want)
			}
		}
		for _, empty := range [][]WordTiming{nil, {}} {
			if got := FindActiveWordIndex(empty, 1); got != -1 {
				t.Fatalf("empty words: got %d, want -1", got)
			}
		}
	})
	t.Run("RenderSafeZoneASS", func(t *testing.T) {
		t.Parallel()
		long := newTestTimings("spectacular", "extraordinary", "communication", "transformation")
		rendered, err := RenderSafeZoneASS(long, ASSBrandStyle{})
		if err != nil {
			t.Fatalf("render default style: unexpected error %v", err)
		}
		if _, err := composite.ValidateASS(rendered); err != nil {
			t.Fatalf("validate rendered ass: %v", err)
		}
		if !strings.Contains(rendered, DefaultASSFontFamily) || !strings.Contains(rendered, fmt.Sprint(DefaultASSFontSize)) {
			t.Fatalf("default brand style not applied: %q", rendered)
		}
		assertWrapLimits(t, rendered)
		roundTrip, err := ParseASSCues(rendered)
		total := 0
		for _, c := range roundTrip {
			total += len(c.Words)
		}
		if err != nil || len(roundTrip) == 0 || total != len(long.Words) {
			t.Fatalf("round trip lost words: %d words in %d cues, want %d, err %v", total, len(roundTrip), len(long.Words), err)
		}
		custom, err := RenderSafeZoneASS(long, ASSBrandStyle{FontFamily: "Inter", FontSize: 48})
		if err != nil {
			t.Fatalf("render custom style: unexpected error %v", err)
		}
		if !strings.Contains(custom, "Inter") || !strings.Contains(custom, ",48,") {
			t.Fatalf("custom brand style not applied: %q", custom)
		}
		if _, err := composite.ValidateASS(custom); err != nil {
			t.Fatalf("validate custom ass: %v", err)
		}
		assertWrapLimits(t, custom)
	})
	t.Run("BuildASSTapeViewAndConcurrency", func(t *testing.T) {
		t.Parallel()
		for _, doc := range []*WordTimingsDocument{nil, {SchemaVersion: 1}} {
			for _, readOnly := range []bool{false, true} {
				view := BuildASSTapeView(doc, assDuration, readOnly)
				if view.Available || view.Editable || view.ActiveWordIndex != -1 || view.WordCount != 0 ||
					len(view.Cues) != 0 || view.DegradedMessage != degradedMsg {
					t.Fatalf("empty doc readOnly=%v: got %+v", readOnly, view)
				}
			}
		}
		tokens := make([]string, 0, MaxASSChunkWords*2+1)
		for i := 0; i < MaxASSChunkWords*2+1; i++ {
			tokens = append(tokens, fmt.Sprintf("token%d", i))
		}
		doc := newTestTimings(tokens...)
		doc.Words[MaxASSChunkWords].SceneNumber++
		for _, readOnly := range []bool{false, true} {
			view := BuildASSTapeView(&doc, assDuration, readOnly)
			if !view.Available || view.Editable != !readOnly || view.DegradedMessage != "" {
				t.Fatalf("readOnly=%v: got %+v", readOnly, view)
			}
			if view.WordCount != len(doc.Words) || len(view.Cues) < 3 {
				t.Fatalf("readOnly=%v: %d words, %d cues (want %d words, >=3 cues)",
					readOnly, view.WordCount, len(view.Cues), len(doc.Words))
			}
			for _, cue := range view.Cues {
				if len(cue.Words) == 0 || len(cue.Words) > MaxASSChunkWords {
					t.Fatalf("cue %d holds %d words (max %d)", cue.CueNumber, len(cue.Words), MaxASSChunkWords)
				}
				for _, w := range cue.Words {
					if w.StartAttr == "" || w.EndAttr == "" {
						t.Fatalf("cue %d missing timing attributes: %+v", cue.CueNumber, w)
					}
					if len(w.StartFormatted) != 8 || w.StartFormatted[2] != ':' || w.StartFormatted[5] != '.' {
						t.Fatalf("cue %d start %q not MM:SS.cc", cue.CueNumber, w.StartFormatted)
					}
				}
			}
		}
		active := BuildASSTapeView(&doc, doc.Words[5].Start+0.05, true)
		highlighted := 0
		for _, cue := range active.Cues {
			for _, w := range cue.Words {
				if !w.Active {
					continue
				}
				highlighted++
				if w.Index != active.ActiveWordIndex {
					t.Fatalf("highlighted wrong word: %d vs %d", w.Index, active.ActiveWordIndex)
				}
			}
		}
		if active.ActiveWordIndex != 5 || highlighted != 1 {
			t.Fatalf("active index %d with %d highlights, want 5 and 1", active.ActiveWordIndex, highlighted)
		}
		script, err := RenderSafeZoneASS(doc, ASSBrandStyle{})
		if err != nil {
			t.Fatalf("render for concurrency: %v", err)
		}
		payload := []byte(timingsJSON(1, "60", spacedTokens(4, 0.4)...))
		snapshot := append([]WordTiming(nil), doc.Words...)
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if v := BuildASSTapeView(&doc, float64(i)*0.4, true); v.WordCount != len(snapshot) {
					t.Errorf("concurrent view word count: %d", v.WordCount)
				}
				if _, err := RenderSafeZoneASS(doc, ASSBrandStyle{FontFamily: "Inter", FontSize: 48}); err != nil {
					t.Errorf("concurrent render: %v", err)
				}
				if _, err := ParseWordTimingsJSON(payload); err != nil {
					t.Errorf("concurrent json parse: %v", err)
				}
				if _, err := ParseASSCues(script); err != nil {
					t.Errorf("concurrent ass parse: %v", err)
				}
			}(i)
		}
		wg.Wait()
		for i := range snapshot {
			if doc.Words[i] != snapshot[i] {
				t.Fatalf("doc mutated at %d: %+v vs %+v", i, doc.Words[i], snapshot[i])
			}
		}
	})
}
