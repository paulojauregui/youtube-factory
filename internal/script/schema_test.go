package script

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

const testHook = "one two three four five six seven eight nine"

// newSchemaTestScript builds a fully valid ShortScript for table-driven tests.
//
// Pre-conditions: sceneCount >= 1 and durationPerScene >= 1; (5, 6) yields the
// minimal valid 30s script and (10, 6) the maximal valid 60s script.
// Post-conditions: the result has sequential scene numbers, a nine-word hook
// aligned with Scenes[0].Narration, tags containing ShortsTag, and every string
// field long enough to satisfy the schema minimums.
func newSchemaTestScript(sceneCount, durationPerScene int) *ShortScript {
	scenes := make([]Scene, 0, sceneCount)
	for i := 0; i < sceneCount; i++ {
		narr := fmt.Sprintf("scene %d narration content goes here", i+1)
		if i == 0 {
			narr = testHook + " plus additional narration content"
		}
		scenes = append(scenes, Scene{
			SceneNumber: i + 1, Narration: narr,
			VisualPrompt:     "a vivid visual prompt for the scene",
			BRollSearchQuery: "broll query", DurationSec: durationPerScene,
		})
	}
	return &ShortScript{
		Title: "A perfectly valid short title", Hook: testHook, Scenes: scenes,
		Tags:            []string{"tech", ShortsTag},
		Description:     "A sufficiently long description for the short video.",
		ThumbnailPrompt: "bold thumbnail prompt with text",
		Niche:           "tech", Model: "test-model", SchemaVersion: CurrentSchemaVersion,
	}
}

// hasIssue reports whether err carries a validation issue for field and code.
//
// Pre-conditions: err originates from ShortScript.Validate.
// Post-conditions: true only if some issue has the exact code and a field that
// equals or path-overlaps field; the test fails if err is not *ValidationError.
func hasIssue(t *testing.T, err error, field, code string) bool {
	t.Helper()
	var ve *ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *ValidationError, got %T (%v)", err, err)
	}
	for _, is := range ve.Issues {
		if is.Code == code && leafField(is.Field) == leafField(field) {
			return true
		}
	}
	return false
}

// leafField reduces an issue field path to its index-free leaf key.
//
// Pre-conditions: field is a dotted path such as "scenes[0].duration_sec".
// Post-conditions: returns "duration_sec" so paths that differ only in index
// notation or parent prefix compare equal.
func leafField(field string) string {
	for {
		open := strings.Index(field, "[")
		if open < 0 {
			break
		}
		closing := strings.Index(field[open:], "]")
		if closing < 0 {
			break
		}
		field = field[:open] + field[open+closing+1:]
	}
	if i := strings.LastIndex(field, "."); i >= 0 {
		field = field[i+1:]
	}
	return field
}

// mustIssue fails the test unless err reports the expected validation issue.
//
// Pre-conditions: field and code identify one issue the script must trigger.
// Post-conditions: the test is fatal-failed when err is nil or lacks that
// issue; otherwise the test continues unaffected.
func mustIssue(t *testing.T, err error, field, code string) {
	t.Helper()
	if err == nil {
		t.Fatalf("Validate() = nil, want issue %s/%s", field, code)
	}
	if !hasIssue(t, err, field, code) {
		t.Fatalf("Validate() missing issue %s/%s: %v", field, code, err)
	}
}

func TestShortScriptValidateBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name   string
		scenes int
		per    int
	}{
		{"min total 30s", 5, 6},
		{"max total 60s", 10, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSchemaTestScript(tc.scenes, tc.per)
			if got := s.TotalDurationSec(); got != tc.scenes*tc.per {
				t.Fatalf("TotalDurationSec() = %d, want %d", got, tc.scenes*tc.per)
			}
			if err := s.Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}

	for _, tc := range []struct {
		name      string
		scenes    int
		per       int
		durations []int
		code      string
	}{
		{"total 29s", 5, 6, []int{7, 6, 6, 5, 5}, CodeInvalidRange},
		{"total 61s", 10, 6, []int{7, 6, 6, 6, 6, 6, 6, 6, 6, 6}, CodeInvalidRange},
		{"too few scenes", 4, 8, nil, CodeCountTooSmall},
		{"too many scenes", 11, 6, nil, CodeCountTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSchemaTestScript(tc.scenes, tc.per)
			for i, d := range tc.durations {
				s.Scenes[i].DurationSec = d
			}
			mustIssue(t, s.Validate(), "scenes", tc.code)
		})
	}
}

func TestShortScriptHookValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		hook string
		want float64
		gt   bool
	}{
		{"empty", "", 0, false},
		{"whitespace", "   ", 0, false},
		{"nine words", testHook, 3.0, false},
		{"ten words", testHook + " ten", 3.0, true},
	} {
		t.Run("estimate "+tc.name, func(t *testing.T) {
			got := EstimateHookDurationSec(tc.hook)
			if tc.gt && got <= tc.want {
				t.Fatalf("EstimateHookDurationSec(%q) = %v, want > %v", tc.hook, got, tc.want)
			}
			if !tc.gt && got != tc.want {
				t.Fatalf("EstimateHookDurationSec(%q) = %v, want %v", tc.hook, got, tc.want)
			}
		})
	}

	const aligned = testHook + " and more narration here"
	for _, tc := range []struct {
		name    string
		hook    string
		narr0   string
		wantErr bool
		code    string
	}{
		{"valid nine word hook", testHook, aligned, false, ""},
		{"ten word hook", testHook + " ten", testHook + " ten and more narration here", true, CodeHookTooLong},
		{"hook over 90 runes", strings.Repeat("a", MaxHookChars+1), aligned, true, CodeTooLong},
		{"blank hook", "   ", aligned, true, CodeMissing},
		{"scene one mismatch", "completely different hook words here today folks bye", aligned, true, CodeHookMismatch},
		{"case and space insensitive", "  ONE   two THREE four five six seven eight nine  ", "one two three four five six seven eight nine extra narration words", false, ""},
		{"trailing period", testHook + ".", aligned, false, ""},
		{"trailing bang", testHook + "!", aligned, false, ""},
		{"trailing question", testHook + "?", aligned, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSchemaTestScript(5, 6)
			s.Hook, s.Scenes[0].Narration = tc.hook, tc.narr0
			err := s.Validate()
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			field := "hook"
			if tc.code == CodeHookMismatch {
				field = "scenes[0].narration"
			}
			mustIssue(t, err, field, tc.code)
		})
	}
}

func TestShortScriptFieldValidation(t *testing.T) {
	for _, tc := range []struct {
		name  string
		field string
		code  string
		mut   func(s *ShortScript)
	}{
		{"non sequential scene number", "scenes[2].scene_number", CodeInvalidSequence, func(s *ShortScript) { s.Scenes[2].SceneNumber = 9 }},
		{"scene duration too small", "scenes[0].duration_sec", CodeInvalidRange, func(s *ShortScript) { s.Scenes[0].DurationSec = MinSceneDurationSec - 1 }},
		{"scene duration too large", "scenes[0].duration_sec", CodeInvalidRange, func(s *ShortScript) { s.Scenes[0].DurationSec = MaxSceneDurationSec + 1 }},
		{"title too short", "title", CodeTooShort, func(s *ShortScript) { s.Title = strings.Repeat("a", MinTitleChars-1) }},
		{"title too long", "title", CodeTooLong, func(s *ShortScript) { s.Title = strings.Repeat("t", MaxTitleChars+1) }},
		{"narration too short", "scenes[1].narration", CodeTooShort, func(s *ShortScript) { s.Scenes[1].Narration = strings.Repeat("x", MinNarrationChars-1) }},
		{"visual prompt too short", "scenes[1].visual_prompt", CodeTooShort, func(s *ShortScript) { s.Scenes[1].VisualPrompt = strings.Repeat("v", MinVisualPromptChars-1) }},
		{"visual prompt blank", "scenes[1].visual_prompt", CodeMissing, func(s *ShortScript) { s.Scenes[1].VisualPrompt = "   " }},
		{"broll query too short", "scenes[1].broll_search_query", CodeTooShort, func(s *ShortScript) { s.Scenes[1].BRollSearchQuery = strings.Repeat("q", MinBRollQueryChars-1) }},
		{"broll query blank", "scenes[1].broll_search_query", CodeMissing, func(s *ShortScript) { s.Scenes[1].BRollSearchQuery = "  " }},
		{"description blank", "description", CodeMissing, func(s *ShortScript) { s.Description = "   " }},
		{"thumbnail prompt too short", "thumbnail_prompt", CodeTooShort, func(s *ShortScript) { s.ThumbnailPrompt = "tiny" }},
		{"tags empty", "tags", CodeCountTooSmall, func(s *ShortScript) { s.Tags = []string{} }},
		{"tag entry blank", "tags", CodeMissing, func(s *ShortScript) { s.Tags = []string{"tech", "  ", ShortsTag} }},
		{"missing shorts tag", "tags", CodeMissingShortsTag, func(s *ShortScript) { s.Tags = []string{"tech", "ai"} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSchemaTestScript(5, 6)
			tc.mut(s)
			mustIssue(t, s.Validate(), tc.field, tc.code)
		})
	}
}

func TestShortScriptNormalizeAndMultiIssue(t *testing.T) {
	t.Run("normalize trims dedupes and stamps version", func(t *testing.T) {
		s := newSchemaTestScript(5, 6)
		s.Title, s.Description = "  spaced title  ", "  padded description  "
		s.ThumbnailPrompt = "  padded thumbnail  "
		s.Hook = "  " + s.Hook + "  "
		s.Scenes[0].Narration = "  " + s.Scenes[0].Narration + " \t"
		s.Tags = []string{"  Tech ", "tech", "", "#shorts", "  ", "AI", "#SHORTS", "ai"}
		s.SchemaVersion = 0
		s.Normalize()

		if s.Title != "spaced title" || s.Description != "padded description" || s.ThumbnailPrompt != "padded thumbnail" {
			t.Errorf("string fields not trimmed: %q %q %q", s.Title, s.Description, s.ThumbnailPrompt)
		}
		if want := testHook + " plus additional narration content"; s.Scenes[0].Narration != want {
			t.Errorf("Scenes[0].Narration = %q, want %q", s.Scenes[0].Narration, want)
		}
		if got, want := strings.Join(s.Tags, "|"), "Tech|"+ShortsTag+"|AI"; got != want {
			t.Errorf("Tags = %q, want %q (first-seen order, canonical shorts tag)", got, want)
		}
		if s.SchemaVersion != CurrentSchemaVersion {
			t.Errorf("SchemaVersion = %d, want %d", s.SchemaVersion, CurrentSchemaVersion)
		}
		if err := s.Validate(); err != nil {
			t.Errorf("Validate() after Normalize() = %v, want nil", err)
		}
	})

	t.Run("normalize does not invent shorts tag", func(t *testing.T) {
		s := newSchemaTestScript(5, 6)
		s.Tags = []string{"tech", "ai"}
		s.Normalize()
		for _, tag := range s.Tags {
			if strings.EqualFold(tag, ShortsTag) {
				t.Fatalf("Normalize() invented %q in %q", ShortsTag, s.Tags)
			}
		}
	})

	t.Run("normalize keeps nil tags nil", func(t *testing.T) {
		s := newSchemaTestScript(5, 6)
		s.Tags = nil
		s.Normalize()
		if s.Tags != nil {
			t.Errorf("Tags = %q, want nil", s.Tags)
		}
	})

	t.Run("multi issue validation", func(t *testing.T) {
		s := newSchemaTestScript(5, 6)
		s.Title, s.Description, s.ThumbnailPrompt = "x", "", "tiny"
		s.Tags = []string{"tech"}
		err := s.Validate()
		var ve *ValidationError
		if !errors.As(err, &ve) {
			t.Fatalf("Validate() = %v, want *ValidationError", err)
		}
		if len(ve.Issues) <= 1 {
			t.Fatalf("len(Issues) = %d, want > 1", len(ve.Issues))
		}
		if !errors.Is(err, ErrInvalidScript) {
			t.Error("errors.Is(err, ErrInvalidScript) = false, want true")
		}
		msg := ve.Error()
		if msg == "" || msg != ve.Error() || !strings.Contains(msg, "title") {
			t.Errorf("Error() = %q, want deterministic non-empty text naming issues", msg)
		}
	})

	t.Run("nil validation error receivers", func(t *testing.T) {
		var ve *ValidationError
		if ve.Error() == "" {
			t.Error("(*ValidationError)(nil).Error() = empty, want non-empty")
		}
		_ = ve.Unwrap()
		if !errors.Is(ve, ErrInvalidScript) {
			t.Error("errors.Is(nil ValidationError, ErrInvalidScript) = false, want true")
		}
	})

	t.Run("nil script receivers", func(t *testing.T) {
		var s *ShortScript
		var ve *ValidationError
		if err := s.Validate(); !errors.As(err, &ve) || !errors.Is(err, ErrInvalidScript) {
			t.Fatalf("Validate() = %v, want *ValidationError matching ErrInvalidScript", err)
		}
		s.Normalize()
		if got := s.TotalDurationSec(); got != 0 {
			t.Errorf("TotalDurationSec() = %d, want 0", got)
		}
		if got := s.FullNarration(); got != "" {
			t.Errorf("FullNarration() = %q, want empty", got)
		}
	})

	t.Run("full narration joins trimmed narrations", func(t *testing.T) {
		s := newSchemaTestScript(3, 10)
		s.Scenes[0].Narration, s.Scenes[1].Narration, s.Scenes[2].Narration = "  first narration text  ", "   ", "third narration text"
		if got, want := s.FullNarration(), "first narration text third narration text"; got != want {
			t.Errorf("FullNarration() = %q, want %q", got, want)
		}
	})
}

// wordsOf returns a deterministic space-separated string of exactly n words.
//
// Pre-conditions: n >= 0.
// Post-conditions: len(strings.Fields(result)) == n.
func wordsOf(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf("w%d", i+1)
	}
	return strings.Join(parts, " ")
}

func TestShortScriptWordBudgetValidation(t *testing.T) {
	t.Run("per-scene 18 words accepted and 19 words rejected", func(t *testing.T) {
		s := newSchemaTestScript(5, 6)
		s.Scenes[1].Narration = wordsOf(MaxSceneWords)
		if err := s.Validate(); err != nil {
			t.Fatalf("Validate() at %d scene words = %v, want nil", MaxSceneWords, err)
		}

		s.Scenes[1].Narration = wordsOf(MaxSceneWords + 1)
		mustIssue(t, s.Validate(), "scenes[1].narration", CodeSceneNarrationTooLong)
	})

	t.Run("total 130 words accepted and 131 words rejected without tripping per-scene limit", func(t *testing.T) {
		// 8 scenes * 6s = 48s.
		// Scene 0: 9-word hook + 7 extra = 16 words.
		// Scenes 1..6: 16 words each (96 words).
		// Scene 7: 18 words. Total = 16 + 96 + 18 = 130 words.
		s := newSchemaTestScript(8, 6)
		s.Scenes[0].Narration = testHook + " " + wordsOf(7)
		for i := 1; i <= 6; i++ {
			s.Scenes[i].Narration = wordsOf(16)
		}
		s.Scenes[7].Narration = wordsOf(18)

		if err := s.Validate(); err != nil {
			t.Fatalf("Validate() at %d total words = %v, want nil", MaxTotalWords, err)
		}

		// Increase scene 1 from 16 to 17 words (still <= MaxSceneWords=18); total becomes 131.
		s.Scenes[1].Narration = wordsOf(17)
		err := s.Validate()
		mustIssue(t, err, "scenes", CodeTotalNarrationTooLong)
		if hasIssue(t, err, "scenes[1].narration", CodeSceneNarrationTooLong) {
			t.Fatalf("unexpected %s issue when scene has 17 words: %v", CodeSceneNarrationTooLong, err)
		}
	})
}
