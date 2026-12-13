package web

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/paulojauregui/youtube-factory/internal/composite"
)

// Chunking and branding defaults for the subtitle ("ASS") tape editor.
// Pre-conditions: none (compile-time constants).
// Post-conditions: values are the stable wire/UI contract for templates and tests.
const (
	// MaxASSTapeWords caps the number of word timings accepted per document.
	MaxASSTapeWords = 2000
	// MaxASSChunkWords caps the words rendered on a single subtitle cue.
	MaxASSChunkWords = 4
	// DefaultASSFontFamily is used when a caller supplies an empty style.
	DefaultASSFontFamily = "Outfit"
	// DefaultASSFontSize is used when a caller supplies a non-positive size.
	DefaultASSFontSize = 64
)

// Sentinel errors returned by every ASS tape entry point.
// Pre-conditions: none.
// Post-conditions: callers branch with errors.Is, never on rendered error text.
var (
	// ErrASSTapeInvalid signals a malformed word-timing payload or cue text.
	ErrASSTapeInvalid = errors.New("web: invalid ass tape payload")
	// ErrASSTapeSafeZone signals cue text that would breach the safe zone.
	ErrASSTapeSafeZone = errors.New("web: ass subtitle safe-zone violation")
)

// WordTiming is a single aligned word with its playback window.
// Pre-conditions: produced by an aligner stage or by ParseWordTimingsJSON.
// Post-conditions: Start <= End, both finite and non-negative, Word non-blank.
type WordTiming struct {
	Index        int     `json:"index"`
	SceneNumber  int     `json:"scene_number"`
	Word         string  `json:"word"`
	Start        float64 `json:"start"`
	End          float64 `json:"end"`
	Score        float64 `json:"score"`
	Interpolated bool    `json:"interpolated"`
}

// WordTimingsDocument is the persisted alignment artifact driving the tape UI.
// Pre-conditions: decoded from JSON emitted by the aligner stage.
// Post-conditions: a validated document holds a non-empty ordered Words slice.
type WordTimingsDocument struct {
	SchemaVersion    int          `json:"schema_version"`
	Language         string       `json:"language"`
	AudioDurationSec float64      `json:"audio_duration_sec"`
	Model            string       `json:"model"`
	Words            []WordTiming `json:"words"`
}

// WordLexicalEdit is a user text correction addressed by word index.
// Pre-conditions: Index is either a positional offset or a WordTiming.Index.
// Post-conditions: Word holds the replacement text, trimmed by ApplyWordEdits.
type WordLexicalEdit struct {
	Index int    `json:"index"`
	Word  string `json:"word"`
}

// ASSBrandStyle carries the brand knobs used when rendering safe-zone ASS text.
// Pre-conditions: callers may leave every field zero valued.
// Post-conditions: RenderSafeZoneASS substitutes the package defaults as needed.
type ASSBrandStyle struct {
	FontFamily string
	FontSize   int
}

// ASSTapeWord is one editable word cell rendered by the tape UI.
// Pre-conditions: built by BuildASSTapeView or ParseASSCues only.
// Post-conditions: *Attr fields are millisecond decimals, *Formatted MM:SS.cc.
type ASSTapeWord struct {
	Index, SceneNumber int
	Word, StartAttr    string
	EndAttr            string
	StartFormatted     string
	StartSec, EndSec   float64
	Active             bool
	Interpolated       bool
}

// ASSTapeCue is a grouped, display-ready subtitle line for the tape UI.
// Pre-conditions: built by BuildASSTapeView or ParseASSCues only.
// Post-conditions: CueNumber is 1-based and Words covers every word of the cue.
type ASSTapeCue struct {
	CueNumber, SceneNumber             int
	StartSec, EndSec                   float64
	StartFormatted, EndFormatted, Text string
	Words                              []ASSTapeWord
}

// ASSTapeView is the template-facing projection of the subtitle tape.
// Pre-conditions: produced by BuildASSTapeView.
// Post-conditions: Available false implies Editable false and ActiveWordIndex -1.
type ASSTapeView struct {
	Available, Editable bool
	DegradedMessage     string
	WordCount           int
	DurationFormatted   string
	Cues                []ASSTapeCue
	ActiveWordIndex     int
}

// ParseWordTimingsJSON decodes and validates a word alignment document.
// Pre-conditions: raw is the JSON body of a word-timings artifact (may be nil).
// Post-conditions: on success SchemaVersion >= 1 and Words is valid and ordered;
// on failure a zero document plus an ErrASSTapeInvalid wrapped cause is returned.
func ParseWordTimingsJSON(raw []byte) (WordTimingsDocument, error) {
	var doc WordTimingsDocument
	if len(strings.TrimSpace(string(raw))) == 0 {
		return WordTimingsDocument{}, fmt.Errorf("%w: empty payload", ErrASSTapeInvalid)
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return WordTimingsDocument{}, fmt.Errorf("%w: %v", ErrASSTapeInvalid, err)
	}
	if doc.SchemaVersion <= 0 {
		doc.SchemaVersion = 1
	}
	if doc.AudioDurationSec < 0 || math.IsNaN(doc.AudioDurationSec) || math.IsInf(doc.AudioDurationSec, 0) {
		return WordTimingsDocument{}, fmt.Errorf("%w: audio_duration_sec=%v", ErrASSTapeInvalid, doc.AudioDurationSec)
	}
	if len(doc.Words) == 0 || len(doc.Words) > MaxASSTapeWords {
		return WordTimingsDocument{}, fmt.Errorf("%w: word count=%d", ErrASSTapeInvalid, len(doc.Words))
	}
	for i := range doc.Words {
		if err := validateASSWord(doc.Words[i]); err != nil {
			return WordTimingsDocument{}, fmt.Errorf("%w: word %d: %v", ErrASSTapeInvalid, i, err)
		}
		if i > 0 && doc.Words[i].Start < doc.Words[i-1].Start {
			return WordTimingsDocument{}, fmt.Errorf("%w: word %d out of order", ErrASSTapeInvalid, i)
		}
	}
	return doc, nil
}

// ParseASSCues extracts display cues from rendered ASS subtitle text.
// Pre-conditions: assText is a complete ASS document produced by the render stage.
// Post-conditions: cues are sorted by ascending StartSec with 1-based CueNumber
// and formatted timestamps; failures carry ErrASSTapeSafeZone or ErrASSTapeInvalid.
func ParseASSCues(assText string) ([]ASSTapeCue, error) {
	if _, err := composite.ValidateASS(assText); err != nil {
		if errors.Is(err, composite.ErrSafeZoneViolation) {
			return nil, fmt.Errorf("%w: %w", ErrASSTapeSafeZone, err)
		}
		return nil, fmt.Errorf("%w: %w", ErrASSTapeInvalid, err)
	}
	var (
		cues                      []ASSTapeCue
		inEvents                  bool
		startIdx, endIdx, textIdx = 1, 2, 9
	)
	for _, line := range strings.Split(assText, "\n") {
		trimmed := strings.TrimSpace(strings.TrimSuffix(line, "\r"))
		switch {
		case strings.EqualFold(trimmed, "[Events]"):
			inEvents = true
			continue
		case strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]"):
			inEvents = false
			continue
		case !inEvents:
			continue
		}
		if after, ok := strings.CutPrefix(trimmed, "Format:"); ok {
			for i, col := range strings.Split(after, ",") {
				switch strings.ToLower(strings.TrimSpace(col)) {
				case "":
					continue
				case "start":
					startIdx = i
				case "end":
					endIdx = i
				case "text":
					textIdx = i
				}
			}
			continue
		}
		after, ok := strings.CutPrefix(trimmed, "Dialogue:")
		if !ok {
			continue
		}
		fields := strings.SplitN(after, ",", textIdx+1)
		if len(fields) <= textIdx {
			continue
		}
		startSec, err := ParseASSTimestamp(strings.TrimSpace(fields[startIdx]))
		if err != nil {
			return nil, fmt.Errorf("%w: start %q: %v", ErrASSTapeInvalid, fields[startIdx], err)
		}
		endSec, err := ParseASSTimestamp(strings.TrimSpace(fields[endIdx]))
		if err != nil {
			return nil, fmt.Errorf("%w: end %q: %v", ErrASSTapeInvalid, fields[endIdx], err)
		}
		text := strings.TrimSpace(fields[textIdx])
		for _, repl := range []string{`\N`, `\n`, `\h`, "\n", "\r", "\t"} {
			text = strings.ReplaceAll(text, repl, " ")
		}
		text = strings.Join(strings.Fields(stripASSOverrideBlocks(text)), " ")
		cues = append(cues, ASSTapeCue{
			StartSec: startSec,
			EndSec:   endSec,
			Text:     text,
			Words:    layoutASSWordCells(nil, strings.Fields(text), startSec, endSec, 0, -1),
		})
	}
	sort.SliceStable(cues, func(i, j int) bool { return cues[i].StartSec < cues[j].StartSec })
	for i := range cues {
		cues[i].CueNumber = i + 1
		cues[i].StartFormatted = FormatASSTimestamp(cues[i].StartSec)
		cues[i].EndFormatted = FormatASSTimestamp(cues[i].EndSec)
	}
	return cues, nil
}

// BuildASSTapeView projects an alignment document into tape UI view models.
// Pre-conditions: doc may be nil; activeAtSec is the current playback position.
// Post-conditions: at most one word cell is Active and matches ActiveWordIndex;
// a nil or empty document yields the unavailable degraded view.
func BuildASSTapeView(doc *WordTimingsDocument, activeAtSec float64, readOnly bool) ASSTapeView {
	if doc == nil || len(doc.Words) == 0 {
		return ASSTapeView{
			Available:       false,
			Editable:        false,
			DegradedMessage: "Alignment metadata unavailable -- full script shown",
			ActiveWordIndex: -1,
		}
	}
	view := ASSTapeView{
		Available:         true,
		Editable:          !readOnly,
		WordCount:         len(doc.Words),
		DurationFormatted: FormatASSTimestamp(doc.AudioDurationSec),
		ActiveWordIndex:   FindActiveWordIndex(doc.Words, activeAtSec),
	}
	offset := 0
	for _, group := range groupWordsIntoCues(doc.Words) {
		startSec, endSec := group[0].Start, group[len(group)-1].End
		if endSec < startSec {
			endSec = startSec
		}
		texts := make([]string, len(group))
		for i := range group {
			texts[i] = strings.TrimSpace(group[i].Word)
		}
		view.Cues = append(view.Cues, ASSTapeCue{
			SceneNumber:    group[0].SceneNumber,
			StartSec:       startSec,
			EndSec:         endSec,
			StartFormatted: FormatASSTimestamp(startSec),
			EndFormatted:   FormatASSTimestamp(endSec),
			Text:           strings.Join(texts, " "),
			Words:          layoutASSWordCells(group, texts, startSec, endSec, offset, view.ActiveWordIndex),
		})
		offset += len(group)
	}
	for i := range view.Cues {
		view.Cues[i].CueNumber = i + 1
	}
	return view
}

// FindActiveWordIndex returns the word highlighted at a playback position.
// Pre-conditions: words is chronologically ordered as enforced at parse time.
// Post-conditions: -1 for empty input or invalid atSec; the matching index when
// atSec falls in [Start, End); the final index when atSec equals the last End.
func FindActiveWordIndex(words []WordTiming, atSec float64) int {
	if len(words) == 0 || atSec < 0 || math.IsNaN(atSec) || math.IsInf(atSec, 0) {
		return -1
	}
	last := len(words) - 1
	if atSec == words[last].End && words[last].End >= words[last].Start {
		return last
	}
	for i := range words {
		if atSec >= words[i].Start && atSec < words[i].End {
			return i
		}
	}
	return -1
}

// ApplyWordEdits returns a copy of doc carrying the requested lexical corrections.
// Pre-conditions: doc holds validated words; edits address entries either by
// positional offset or by their WordTiming.Index value.
// Post-conditions: doc.Words is untouched and the result holds a fresh slice;
// unknown indexes or invalid replacement words yield ErrASSTapeInvalid.
func ApplyWordEdits(doc WordTimingsDocument, edits []WordLexicalEdit) (WordTimingsDocument, error) {
	out := doc
	if len(doc.Words) > 0 {
		out.Words = make([]WordTiming, len(doc.Words))
		copy(out.Words, doc.Words)
	}
	for _, edit := range edits {
		target := -1
		for i := range out.Words {
			if out.Words[i].Index == edit.Index {
				target = i
				break
			}
		}
		if target < 0 && edit.Index >= 0 && edit.Index < len(out.Words) {
			target = edit.Index
		}
		if target < 0 {
			return WordTimingsDocument{}, fmt.Errorf("%w: unknown word index %d", ErrASSTapeInvalid, edit.Index)
		}
		trimmed := strings.TrimSpace(edit.Word)
		if trimmed == "" || strings.ContainsAny(trimmed, "{}\n\r\t") ||
			strings.Contains(strings.ToLower(trimmed), "\\n") ||
			strings.Contains(strings.ToLower(trimmed), "\\r") ||
			strings.Contains(strings.ToLower(trimmed), "\\t") {
			return WordTimingsDocument{}, fmt.Errorf("%w: invalid edit word %q", ErrASSTapeInvalid, edit.Word)
		}
		out.Words[target].Word = trimmed
	}
	return out, nil
}

// RenderSafeZoneASS serialises a document as safe-zone compliant ASS subtitle text.
// Pre-conditions: doc holds validated words; style may be zero valued.
// Post-conditions: the output declares a 1080x1920 bottom-centred layout and
// passes composite.ValidateASS; invalid input yields ErrASSTapeInvalid.
func RenderSafeZoneASS(doc WordTimingsDocument, style ASSBrandStyle) (string, error) {
	if len(doc.Words) == 0 {
		return "", fmt.Errorf("%w: no words to render", ErrASSTapeInvalid)
	}
	for i := range doc.Words {
		if err := validateASSWord(doc.Words[i]); err != nil {
			return "", fmt.Errorf("%w: word %d: %v", ErrASSTapeInvalid, i, err)
		}
		if i > 0 && doc.Words[i].Start < doc.Words[i-1].Start {
			return "", fmt.Errorf("%w: word %d out of order", ErrASSTapeInvalid, i)
		}
	}
	fontFamily := strings.TrimSpace(style.FontFamily)
	if fontFamily == "" {
		fontFamily = DefaultASSFontFamily
	}
	fontSize := style.FontSize
	if fontSize <= 0 {
		fontSize = DefaultASSFontSize
	}
	var b strings.Builder
	b.WriteString("[Script Info]\n")
	b.WriteString("ScriptType: v4.00+\n")
	b.WriteString("PlayResX: 1080\n")
	b.WriteString("PlayResY: 1920\n")
	b.WriteString("WrapStyle: 2\n")
	b.WriteString("\n[V4+ Styles]\n")
	b.WriteString("Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, " +
		"BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, " +
		"Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\n")
	fmt.Fprintf(&b, "Style: Default,%s,%d,&H00FFFFFF,&H000000FF,&H00000000,&H80000000,0,0,0,0,100,100,0,0,1,3,1,2,180,180,480,1\n",
		fontFamily, fontSize)
	b.WriteString("\n[Events]\n")
	b.WriteString("Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n")
	for _, group := range groupWordsIntoCues(doc.Words) {
		startSec, endSec := group[0].Start, group[len(group)-1].End
		if endSec < startSec {
			endSec = startSec
		}
		lines := make([]string, 0, composite.MaxASSLinesPerEvent)
		for _, w := range group {
			word := strings.TrimSpace(w.Word)
			if word == "" {
				continue
			}
			if len(lines) == 0 {
				lines = append(lines, word)
				continue
			}
			curLine := lines[len(lines)-1]
			switch {
			case utf8.RuneCountInString(curLine)+1+utf8.RuneCountInString(word) <= composite.SoftMaxASSLineChars:
				lines[len(lines)-1] = curLine + " " + word
			case len(lines) < composite.MaxASSLinesPerEvent:
				lines = append(lines, word)
			default:
				lines[len(lines)-1] = curLine + " " + word
			}
		}
		fmt.Fprintf(&b, "Dialogue: 0,%s,%s,%s,,0,0,0,,%s\n",
			FormatASSTimestamp(startSec), FormatASSTimestamp(endSec), "Default",
			strings.Join(lines, `\N`))
	}
	out := b.String()
	if _, err := composite.ValidateASS(out); err != nil {
		if errors.Is(err, composite.ErrSafeZoneViolation) {
			return "", fmt.Errorf("%w: %w", ErrASSTapeSafeZone, err)
		}
		return "", fmt.Errorf("%w: %w", ErrASSTapeInvalid, err)
	}
	return out, nil
}

// FormatASSTimestamp renders a playback position as an ASS H:MM:SS.cc stamp.
// Pre-conditions: sec is expressed in seconds.
// Post-conditions: NaN, Inf and non-positive values render as "0:00:00.00";
// centisecond rounding carries (59.995 becomes "0:01:00.00").
func FormatASSTimestamp(sec float64) string {
	if math.IsNaN(sec) || math.IsInf(sec, 0) || sec <= 0 {
		return "0:00:00.00"
	}
	total := int64(math.Round(sec * 100))
	cs := total % 100
	total /= 100
	seconds := total % 60
	total /= 60
	minutes := total % 60
	hours := total / 60
	return fmt.Sprintf("%d:%02d:%02d.%02d", hours, minutes, seconds, cs)
}

// ParseASSTimestamp parses an ASS "H:MM:SS.cc" or "MM:SS.cc" stamp into seconds.
// Pre-conditions: raw holds no surrounding whitespace or field separators.
// Post-conditions: hour is 1-2 digits, minute and second are 2 digits within
// 0..59 and the fraction holds 2-3 digits; malformed input yields ErrASSTapeInvalid.
func ParseASSTimestamp(raw string) (float64, error) {
	parts := strings.Split(strings.TrimSpace(raw), ":")
	var hour, minute, tail string
	switch len(parts) {
	case 2:
		hour, minute, tail = "0", parts[0], parts[1]
	case 3:
		hour, minute, tail = parts[0], parts[1], parts[2]
	default:
		return 0, fmt.Errorf("%w: timestamp %q", ErrASSTapeInvalid, raw)
	}
	if len(hour) < 1 || len(hour) > 2 || len(minute) != 2 || len(tail) < 5 || len(tail) > 6 {
		return 0, fmt.Errorf("%w: timestamp %q", ErrASSTapeInvalid, raw)
	}
	for i := 3; i < len(tail); i++ {
		if tail[i] < '0' || tail[i] > '9' {
			return 0, fmt.Errorf("%w: fraction %q", ErrASSTapeInvalid, tail[2:])
		}
	}
	hours, err := strconv.ParseUint(hour, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%w: hour %q", ErrASSTapeInvalid, hour)
	}
	minutes, err := strconv.ParseUint(minute, 10, 32)
	if err != nil || minutes > 59 {
		return 0, fmt.Errorf("%w: minute %q", ErrASSTapeInvalid, minute)
	}
	seconds, err := strconv.ParseUint(tail[:2], 10, 32)
	if err != nil || seconds > 59 {
		return 0, fmt.Errorf("%w: second %q", ErrASSTapeInvalid, tail[:2])
	}
	if tail[2] != '.' {
		return 0, fmt.Errorf("%w: fraction %q", ErrASSTapeInvalid, tail[2:])
	}
	frac, err := strconv.ParseFloat("0"+tail[2:], 64)
	if err != nil {
		return 0, fmt.Errorf("%w: fraction %q", ErrASSTapeInvalid, tail[2:])
	}
	return float64(hours)*3600 + float64(minutes)*60 + float64(seconds) + frac, nil
}

// validateASSWord reports whether a single word timing is safe to render.
// Pre-conditions: w comes from an alignment document or an edit round trip.
// Post-conditions: nil means the word may be embedded directly in ASS text.
func validateASSWord(w WordTiming) error {
	if strings.TrimSpace(w.Word) == "" {
		return errors.New("blank word")
	}
	if strings.ContainsAny(w.Word, "{}\n\r\t") {
		return errors.New("word contains ASS control characters")
	}
	lowered := strings.ToLower(w.Word)
	if strings.Contains(lowered, "\\n") || strings.Contains(lowered, "\\r") || strings.Contains(lowered, "\\t") {
		return errors.New("word contains escaped whitespace")
	}
	for _, v := range []float64{w.Start, w.End} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return errors.New("non-finite or negative timing")
		}
	}
	if w.End < w.Start {
		return errors.New("end precedes start")
	}
	return nil
}

// groupWordsIntoCues buckets words into cues honouring word, scene and line caps.
// Pre-conditions: words is chronologically ordered and non-empty.
// Post-conditions: every cue holds <= MaxASSChunkWords words, one SceneNumber and
// <= composite.MaxASSLinesPerEvent lines of composite.SoftMaxASSLineChars runes.
func groupWordsIntoCues(words []WordTiming) [][]WordTiming {
	var groups [][]WordTiming
	var current []WordTiming
	lineRunes, lines := 0, 0
	for _, w := range words {
		runes := utf8.RuneCountInString(strings.TrimSpace(w.Word))
		if len(current) == 0 {
			current, lineRunes, lines = []WordTiming{w}, runes, 1
			continue
		}
		wraps := lineRunes > 0 && lineRunes+1+runes > composite.SoftMaxASSLineChars
		if len(current) >= MaxASSChunkWords ||
			w.SceneNumber != current[len(current)-1].SceneNumber ||
			(wraps && lines+1 > composite.MaxASSLinesPerEvent) {
			groups = append(groups, current)
			current, lineRunes, lines = []WordTiming{w}, runes, 1
			continue
		}
		if wraps {
			lineRunes, lines = runes, lines+1
		} else {
			lineRunes += 1 + runes
		}
		current = append(current, w)
	}
	if len(current) > 0 {
		groups = append(groups, current)
	}
	return groups
}

// layoutASSWordCells spaces words evenly across a cue window and flags the active one.
// Pre-conditions: texts aligns with words when words is non-nil; baseIndex is the
// document index of the first cell and activeIndex is -1 when nothing is active.
// Post-conditions: cells carry millisecond *Attr values and MM:SS.cc StartFormatted,
// at most one cell is Active, and the final cell is pinned to endSec.
func layoutASSWordCells(words []WordTiming, texts []string, startSec, endSec float64, baseIndex, activeIndex int) []ASSTapeWord {
	cells := make([]ASSTapeWord, 0, len(texts))
	if len(texts) == 0 {
		return cells
	}
	span := endSec - startSec
	if span < 0 {
		span = 0
	}
	step := span / float64(len(texts))
	for i, text := range texts {
		cellStart := startSec + float64(i)*step
		cellEnd := cellStart + step
		if i == len(texts)-1 {
			cellEnd = endSec
		}
		if i < len(words) {
			cellStart, cellEnd = words[i].Start, words[i].End
		}
		totalCS := int64(math.Round(math.Max(0, cellStart) * 100))
		cell := ASSTapeWord{
			Index:     baseIndex + i,
			Word:      text,
			StartAttr: strconv.FormatFloat(cellStart, 'f', 3, 64),
			EndAttr:   strconv.FormatFloat(cellEnd, 'f', 3, 64),
			StartFormatted: fmt.Sprintf("%02d:%02d.%02d",
				(totalCS/100/60)%60, (totalCS/100)%60, totalCS%100),
			StartSec: cellStart,
			EndSec:   cellEnd,
			Active:   activeIndex >= 0 && baseIndex+i == activeIndex,
		}
		if i < len(words) {
			cell.SceneNumber = words[i].SceneNumber
			cell.Interpolated = words[i].Interpolated
		}
		cells = append(cells, cell)
	}
	return cells
}

// stripASSOverrideBlocks removes ASS override blocks, including a trailing
// unterminated block.
// Pre-conditions: text is a raw ASS Dialogue Text field.
// Post-conditions: the returned string contains no "{" or "}" characters.
func stripASSOverrideBlocks(text string) string {
	var b strings.Builder
	inside := false
	for i := 0; i < len(text); i++ {
		switch text[i] {
		case '{':
			inside = true
		case '}':
			inside = false
		default:
			if !inside {
				b.WriteByte(text[i])
			}
		}
	}
	return b.String()
}
