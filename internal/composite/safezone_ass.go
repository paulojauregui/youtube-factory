package composite

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"unicode/utf8"
)

// ASSStyle is the subset of a [V4+ Styles] entry that safe-zone rules consume.
// Pre-conditions: fields are parsed from an ASS V4+ Style line with positive FontSize and integer margins.
// Post-conditions: validated instances satisfy Alignment == 2 and safe-zone margin bounds.
type ASSStyle struct {
	Name      string
	FontName  string
	FontSize  float64
	Alignment int
	MarginL   int
	MarginR   int
	MarginV   int
}

// ASSReport captures the safe-zone posture of one ASS document.
// Pre-conditions: produced by ValidateASS or ValidateASSFile.
// Post-conditions: Styles is non-nil and DialogueCount equals the number of parsed Dialogue events.
type ASSReport struct {
	PlayResX      int
	PlayResY      int
	Styles        map[string]ASSStyle
	DialogueCount int
	Warnings      []string
}

const szAssBOM = "\xef\xbb\xbf"

const szAssDefaultStyle = "Default"

const szAssLineHeightFactor = 1.35

// szAssStyleFormatDefault is the canonical V4+ Style Format header, used only
// when the document omits its own Format line.
var szAssStyleFormatDefault = []string{
	"Name", "Fontname", "Fontsize", "PrimaryColour", "SecondaryColour",
	"OutlineColour", "BackColour", "Bold", "Italic", "Underline", "StrikeOut",
	"Spacing", "Angle", "BorderStyle", "Outline", "Shadow", "Alignment",
	"MarginL", "MarginR", "MarginV", "Encoding",
}

// szAssEventFormatDefault is the canonical Events Format header.
var szAssEventFormatDefault = []string{
	"Layer", "Start", "End", "Style", "Name", "MarginL", "MarginR", "MarginV",
	"Effect", "Text",
}

// szAssDialogue is a Dialogue row captured while parsing the Events section.
type szAssDialogue struct {
	line    int
	style   string
	marginL int
	marginR int
	marginV int
	text    string
}

// szAssParser accumulates report state while walking the document, then runs
// the geometry checks once PlayRes is known.
type szAssParser struct {
	report      *ASSReport
	violations  []SafeZoneViolation
	styleFormat []string
	eventFormat []string
	styles      []ASSStyle
	dialogues   []szAssDialogue
	line        int
}

// ValidateASS audits ASS subtitle text against the vertical safe zones.
//
// Pre-conditions: content holds raw ASS text; a UTF-8 BOM and CRLF endings are
// tolerated.
// Post-conditions: the report is always non-nil and carries PlayRes, styles and
// dialogue counts; the error is nil when no violations were found, otherwise a
// *SafeZoneError listing every violation.
func ValidateASS(content string) (*ASSReport, error) {
	content = strings.TrimPrefix(content, szAssBOM)
	content = strings.ReplaceAll(content, "\r", "")

	p := &szAssParser{
		report:      &ASSReport{Styles: make(map[string]ASSStyle)},
		styleFormat: append([]string(nil), szAssStyleFormatDefault...),
		eventFormat: append([]string(nil), szAssEventFormatDefault...),
	}
	p.walk(strings.Split(content, "\n"))
	p.finish()

	if len(p.violations) > 0 {
		return p.report, &SafeZoneError{Violations: p.violations}
	}
	return p.report, nil
}

// ValidateASSFile reads path and audits the ASS document it holds.
//
// Pre-conditions: path addresses a readable ASS file on local storage.
// Post-conditions: equivalent to ValidateASS on the file bytes; a read failure
// yields (nil, *SafeZoneError) tagged with the "ass_file" rule.
func ValidateASSFile(path string) (*ASSReport, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, &SafeZoneError{Violations: []SafeZoneViolation{{
			Rule:     "ass_file",
			Location: path,
			Message:  err.Error(),
		}}}
	}
	return ValidateASS(string(data))
}

// walk performs a single section-aware pass, recording raw styles and
// dialogues without yet depending on PlayRes.
//
// Pre-conditions: lines holds the document split on "\n".
// Post-conditions: report.PlayRes*, p.styles and p.dialogues are populated in
// document order.
func (p *szAssParser) walk(lines []string) {
	section := ""
	for i, raw := range lines {
		p.line = i + 1
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, ";") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			section = strings.ToLower(strings.Trim(line, "[]"))
			continue
		}
		key, value, ok := szAssKeyValue(line)
		if !ok {
			continue
		}
		switch {
		case strings.HasPrefix(section, "script info"):
			p.scriptInfo(key, value)
		case strings.HasPrefix(section, "v4") && strings.Contains(section, "styl"):
			p.style(key, value)
		case section == "events":
			p.event(key, value)
		}
	}
}

// finish runs every rule after the full document has been parsed.
//
// Pre-conditions: walk has completed.
// Post-conditions: p.violations holds all breaches, in document order.
func (p *szAssParser) finish() {
	if p.report.PlayResX != FrameWidth {
		p.fail("ass_playres", "Script Info:PlayResX", fmt.Sprintf("%d, want %d", p.report.PlayResX, FrameWidth))
	}
	if p.report.PlayResY != FrameHeight {
		p.fail("ass_playres", "Script Info:PlayResY", fmt.Sprintf("%d, want %d", p.report.PlayResY, FrameHeight))
	}
	if len(p.report.Styles) < 1 {
		p.fail("ass_styles", "V4+ Styles", "document declares no styles")
	}
	for _, style := range p.styles {
		p.checkStyle(style)
	}
	for _, dialogue := range p.dialogues {
		p.checkDialogue(dialogue)
	}
}

func (p *szAssParser) scriptInfo(key, value string) {
	switch strings.ToLower(key) {
	case "playresx":
		p.report.PlayResX = szAssInt(value)
	case "playresy":
		p.report.PlayResY = szAssInt(value)
	}
}

func (p *szAssParser) style(key, value string) {
	switch strings.ToLower(key) {
	case "format":
		if cols := szAssColumns(value); len(cols) > 0 {
			p.styleFormat = cols
		}
	case "style":
		style := szAssParseStyle(value, p.styleFormat)
		p.styles = append(p.styles, style)
		p.report.Styles[style.Name] = style
	}
}

func (p *szAssParser) event(key, value string) {
	switch strings.ToLower(key) {
	case "format":
		if cols := szAssColumns(value); len(cols) > 0 {
			p.eventFormat = cols
		}
	case "dialogue":
		cols := strings.SplitN(value, ",", len(p.eventFormat))
		style := szAssColumnValue(cols, p.eventFormat, "Style")
		if style == "" {
			style = szAssDefaultStyle
		}
		text := szAssColumnValue(cols, p.eventFormat, "Text")
		if !szAssHasColumn(p.eventFormat, "Text") && len(cols) > 0 {
			text = strings.TrimSpace(cols[len(cols)-1])
		}
		p.report.DialogueCount++
		p.dialogues = append(p.dialogues, szAssDialogue{
			line:    p.line,
			style:   style,
			marginL: szAssInt(szAssColumnValue(cols, p.eventFormat, "MarginL")),
			marginR: szAssInt(szAssColumnValue(cols, p.eventFormat, "MarginR")),
			marginV: szAssInt(szAssColumnValue(cols, p.eventFormat, "MarginV")),
			text:    text,
		})
	}
}

// checkStyle validates one declared style against the dead-zone geometry.
//
// Pre-conditions: PlayRes is already resolved on p.report.
// Post-conditions: breaches for alignment, margins and estimated box height are
// appended to p.violations.
func (p *szAssParser) checkStyle(style ASSStyle) {
	loc := fmt.Sprintf("Style:%s", style.Name)
	if style.Name == "" {
		p.fail("ass_style_name", loc, "style declares an empty Name")
	}
	if style.Alignment != RequiredASSAlignment {
		p.fail("ass_alignment", loc, fmt.Sprintf("Alignment=%d, want %d", style.Alignment, RequiredASSAlignment))
	}
	if style.FontSize <= 0 {
		p.fail("ass_fontsize", loc, fmt.Sprintf("Fontsize=%v, want > 0", style.FontSize))
	}
	if style.MarginL < MinASSMarginL {
		p.fail("ass_margin_l", loc, fmt.Sprintf("MarginL=%d, want >= %d", style.MarginL, MinASSMarginL))
	}
	if style.MarginR < MinASSMarginR {
		p.fail("ass_margin_r", loc, fmt.Sprintf("MarginR=%d, want >= %d", style.MarginR, MinASSMarginR))
	}
	if style.MarginV < MinASSMarginV {
		p.fail("ass_margin_v", loc, fmt.Sprintf("MarginV=%d, want >= %d", style.MarginV, MinASSMarginV))
	}
	right := p.report.PlayResX - style.MarginR
	bottom := p.report.PlayResY - style.MarginV
	if style.MarginL >= right {
		p.fail("ass_margin_overlap", loc, fmt.Sprintf("MarginL=%d leaves no usable width ending at x=%d", style.MarginL, right))
	}
	if right > RightDeadZoneMinX {
		p.fail("ass_right_deadzone", loc, fmt.Sprintf("text box right edge x=%d, want <= %d", right, RightDeadZoneMinX))
	}
	if bottom > BottomDeadZoneMinY {
		p.fail("ass_bottom_deadzone", loc, fmt.Sprintf("text box bottom edge y=%d, want <= %d", bottom, BottomDeadZoneMinY))
	}
	estTop := bottom - int(math.Ceil(float64(MaxASSLinesPerEvent)*style.FontSize*szAssLineHeightFactor))
	if estTop < TopDeadZoneMaxY {
		p.fail("ass_top_deadzone", loc, fmt.Sprintf("estimated top edge y=%d with %d lines, want >= %d", estTop, MaxASSLinesPerEvent, TopDeadZoneMaxY))
	}
}

// checkDialogue validates one Dialogue row: resolved style, effective margins,
// override blocks and the rendered line layout.
//
// Pre-conditions: dialogue comes from p.dialogues and PlayRes is resolved.
// Post-conditions: breaches are appended to p.violations and soft length
// overruns to report.Warnings.
func (p *szAssParser) checkDialogue(dialogue szAssDialogue) {
	loc := fmt.Sprintf("Events:Dialogue:%d", dialogue.line)
	style, known := p.report.Styles[dialogue.style]
	if !known {
		p.fail("ass_style_unknown", loc, fmt.Sprintf("style %q is not declared in [V4+ Styles]", dialogue.style))
	}

	marginL, marginR, marginV := dialogue.marginL, dialogue.marginR, dialogue.marginV
	if marginL == 0 {
		marginL = style.MarginL
	}
	if marginR == 0 {
		marginR = style.MarginR
	}
	if marginV == 0 {
		marginV = style.MarginV
	}

	right := p.report.PlayResX - marginR
	bottom := p.report.PlayResY - marginV
	if marginL < MinASSMarginL {
		p.fail("ass_margin_l", loc, fmt.Sprintf("effective MarginL=%d, want >= %d", marginL, MinASSMarginL))
	}
	if marginR < MinASSMarginR {
		p.fail("ass_margin_r", loc, fmt.Sprintf("effective MarginR=%d, want >= %d", marginR, MinASSMarginR))
	}
	if marginV < MinASSMarginV {
		p.fail("ass_margin_v", loc, fmt.Sprintf("effective MarginV=%d, want >= %d", marginV, MinASSMarginV))
	}
	if right > RightDeadZoneMinX {
		p.fail("ass_right_deadzone", loc, fmt.Sprintf("text box right edge x=%d, want <= %d", right, RightDeadZoneMinX))
	}
	if bottom > BottomDeadZoneMinY {
		p.fail("ass_bottom_deadzone", loc, fmt.Sprintf("text box bottom edge y=%d, want <= %d", bottom, BottomDeadZoneMinY))
	}

	for _, block := range szAssOverrideBlocks(dialogue.text) {
		p.checkOverrides(block, loc)
	}
	p.checkLayout(dialogue, style, marginL, right, bottom, loc)
}

// checkLayout splits the rendered text and audits line count, line length and
// the estimated text box.
//
// Pre-conditions: margins are the effective (dialogue- or style-resolved) ones.
// Post-conditions: line-count and line-length breaches are recorded; lines
// between the soft and hard limits add a warning instead of a violation.
func (p *szAssParser) checkLayout(dialogue szAssDialogue, style ASSStyle, left, right, bottom int, loc string) {
	text := strings.ReplaceAll(szAssStripOverrides(dialogue.text), `\h`, " ")
	lines := strings.Split(strings.ReplaceAll(text, `\n`, `\N`), `\N`)

	if len(lines) > MaxASSLinesPerEvent {
		p.fail("ass_line_count", loc, fmt.Sprintf("%d lines, want <= %d", len(lines), MaxASSLinesPerEvent))
	}
	for i, line := range lines {
		count := utf8.RuneCountInString(strings.TrimSpace(line))
		switch {
		case count > HardMaxASSLineChars:
			p.fail("ass_line_chars", fmt.Sprintf("%s,line=%d", loc, i+1),
				fmt.Sprintf("%d chars, want <= %d", count, HardMaxASSLineChars))
		case count > SoftMaxASSLineChars:
			p.report.Warnings = append(p.report.Warnings, fmt.Sprintf(
				"dialogue line %d (document line %d) holds %d chars, soft limit is %d",
				i+1, dialogue.line, count, SoftMaxASSLineChars))
		}
	}

	top := bottom - int(math.Ceil(float64(len(lines))*style.FontSize*szAssLineHeightFactor))
	if top < TopDeadZoneMaxY {
		p.fail("ass_top_deadzone", loc, fmt.Sprintf("estimated top edge y=%d, want >= %d", top, TopDeadZoneMaxY))
	}
	if bottom > BottomDeadZoneMinY {
		p.fail("ass_bottom_deadzone", loc, fmt.Sprintf("estimated bottom edge y=%d, want <= %d", bottom, BottomDeadZoneMinY))
	}
	if right > RightDeadZoneMinX {
		p.fail("ass_right_deadzone", loc, fmt.Sprintf("estimated right edge x=%d, want <= %d", right, RightDeadZoneMinX))
	}
	if left < LeftOverscanMaxX {
		p.fail("ass_left_overscan", loc, fmt.Sprintf("estimated left edge x=%d, want >= %d", left, LeftOverscanMaxX))
	}
}

// checkOverrides audits the tags inside one {...} block.
//
// Pre-conditions: block is the brace-free content of an override block.
// Post-conditions: out-of-zone \pos and \move points and any \an other than the
// required alignment are recorded.
func (p *szAssParser) checkOverrides(block, loc string) {
	lowered := strings.ToLower(block)
	if args, ok := szAssTagArgs(lowered, `\pos`); ok {
		p.checkPoints(args, 1, loc+` \pos`)
	}
	if args, ok := szAssTagArgs(lowered, `\move`); ok {
		p.checkPoints(args, 2, loc+` \move`)
	}
	if n, ok := szAssTagInt(lowered, `\an`); ok && n != RequiredASSAlignment {
		p.fail("ass_override_alignment", loc, fmt.Sprintf(`\an%d, want \an%d`, n, RequiredASSAlignment))
	}
}

// checkPoints rejects every coordinate pair that leaves the safe area.
//
// Pre-conditions: args holds comma-split tag arguments, coordinates first.
// Post-conditions: points outside the dead zones or unparsable pairs are
// recorded.
func (p *szAssParser) checkPoints(args []string, points int, loc string) {
	for i := 0; i+1 < len(args) && i/2 < points; i += 2 {
		x, errX := strconv.ParseFloat(args[i], 64)
		y, errY := strconv.ParseFloat(args[i+1], 64)
		if errX != nil || errY != nil {
			p.fail("ass_override_coords", loc, fmt.Sprintf("unparsable coordinate pair %q,%q", args[i], args[i+1]))
			continue
		}
		if y < TopDeadZoneMaxY || y > BottomDeadZoneMinY || x > RightDeadZoneMinX || x < LeftOverscanMaxX {
			p.fail("ass_override_position", loc, fmt.Sprintf("(%.0f,%.0f) is outside the safe zone", x, y))
		}
	}
}

func (p *szAssParser) fail(rule, location, message string) {
	p.violations = append(p.violations, SafeZoneViolation{Rule: rule, Location: location, Message: message})
}

// szAssParseStyle maps a Style payload onto ASSStyle using the active format.
//
// Pre-conditions: value is the text after "Style:", format lists the columns
// declared by the section Format line.
// Post-conditions: missing or malformed columns yield zero values so the
// caller can reject them.
func szAssParseStyle(value string, format []string) ASSStyle {
	cols := szAssColumnsFull(value)
	return ASSStyle{
		Name:      szAssColumnValue(cols, format, "Name"),
		FontName:  szAssColumnValue(cols, format, "Fontname"),
		FontSize:  szAssFloat(szAssColumnValue(cols, format, "Fontsize")),
		Alignment: szAssInt(szAssColumnValue(cols, format, "Alignment")),
		MarginL:   szAssInt(szAssColumnValue(cols, format, "MarginL")),
		MarginR:   szAssInt(szAssColumnValue(cols, format, "MarginR")),
		MarginV:   szAssInt(szAssColumnValue(cols, format, "MarginV")),
	}
}

// szAssKeyValue splits an ASS "Key: Value" line on its first colon.
//
// Pre-conditions: line is a non-empty, trimmed document line.
// Post-conditions: ok is false when the line carries no colon.
func szAssKeyValue(line string) (string, string, bool) {
	i := strings.IndexByte(line, ':')
	if i < 0 {
		return "", "", false
	}
	return strings.TrimSpace(line[:i]), strings.TrimSpace(line[i+1:]), true
}

// szAssColumns splits a Format header into trimmed, non-empty columns.
//
// Pre-conditions: value is the text after "Format:".
// Post-conditions: the result preserves declaration order.
func szAssColumns(value string) []string {
	cols := szAssColumnsFull(value)
	out := make([]string, 0, len(cols))
	for _, col := range cols {
		if col != "" {
			out = append(out, col)
		}
	}
	return out
}

// szAssColumnsFull splits a comma-separated payload, trimming each cell.
//
// Pre-conditions: value is a comma-separated ASS payload.
// Post-conditions: every cell is trimmed and the cell count is preserved.
func szAssColumnsFull(value string) []string {
	cols := strings.Split(value, ",")
	for i := range cols {
		cols[i] = strings.TrimSpace(cols[i])
	}
	return cols
}

// szAssColumnValue returns the payload cell for a named column.
//
// Pre-conditions: cols and format share column order.
// Post-conditions: "" is returned when the column is absent or out of range.
func szAssColumnValue(cols, format []string, name string) string {
	for i, col := range format {
		if strings.EqualFold(col, name) {
			if i < len(cols) {
				return cols[i]
			}
			return ""
		}
	}
	return ""
}

// szAssHasColumn reports whether a Format header declares name.
//
// Pre-conditions: format lists Format-header columns.
// Post-conditions: the match is case-insensitive.
func szAssHasColumn(format []string, name string) bool {
	for _, col := range format {
		if strings.EqualFold(col, name) {
			return true
		}
	}
	return false
}

// szAssOverrideBlocks returns the content of each {...} override block.
//
// Pre-conditions: text is raw dialogue text.
// Post-conditions: unterminated blocks are ignored.
func szAssOverrideBlocks(text string) []string {
	var blocks []string
	for {
		open := strings.IndexByte(text, '{')
		if open < 0 {
			return blocks
		}
		rel := strings.IndexByte(text[open:], '}')
		if rel < 0 {
			return blocks
		}
		blocks = append(blocks, text[open+1:open+rel])
		text = text[open+rel+1:]
	}
}

// szAssStripOverrides removes every {...} override block from text.
//
// Pre-conditions: text is raw dialogue text.
// Post-conditions: an unterminated block is kept verbatim.
func szAssStripOverrides(text string) string {
	var b strings.Builder
	for {
		open := strings.IndexByte(text, '{')
		if open < 0 {
			b.WriteString(text)
			return b.String()
		}
		rel := strings.IndexByte(text[open:], '}')
		if rel < 0 {
			b.WriteString(text)
			return b.String()
		}
		b.WriteString(text[:open])
		text = text[open+rel+1:]
	}
}

// szAssTagArgs returns the parenthesised arguments of a tag.
//
// Pre-conditions: block is lowercased override-block content, tag starts with
// a backslash.
// Post-conditions: ok is false when the tag or its parentheses are missing.
func szAssTagArgs(block, tag string) ([]string, bool) {
	i := strings.Index(block, tag)
	if i < 0 {
		return nil, false
	}
	rest := block[i+len(tag):]
	if !strings.HasPrefix(rest, "(") {
		return nil, false
	}
	end := strings.Index(rest, ")")
	if end < 0 {
		return nil, false
	}
	body := strings.TrimSpace(rest[1:end])
	if body == "" {
		return nil, true
	}
	return szAssColumnsFull(body), true
}

// szAssTagInt reads the unsigned integer immediately following a tag.
//
// Pre-conditions: block is lowercased override-block content, tag starts with
// a backslash.
// Post-conditions: ok is false when no digits follow the tag.
func szAssTagInt(block, tag string) (int, bool) {
	i := strings.Index(block, tag)
	if i < 0 {
		return 0, false
	}
	rest := block[i+len(tag):]
	end := 0
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}
	if end == 0 {
		return 0, false
	}
	n, err := strconv.Atoi(rest[:end])
	if err != nil {
		return 0, false
	}
	return n, true
}

// szAssInt parses an ASS integer field, defaulting to 0.
//
// Pre-conditions: value is a trimmed numeric field.
// Post-conditions: unparsable input yields 0.
func szAssInt(value string) int {
	n, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return 0
	}
	return n
}

// szAssFloat parses an ASS float field, defaulting to 0.
//
// Pre-conditions: value is a trimmed numeric field.
// Post-conditions: unparsable input yields 0.
func szAssFloat(value string) float64 {
	f, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil {
		return 0
	}
	return f
}
