package discovery

import (
	"encoding/xml"
	"fmt"
	"io"
	"strings"
)

// feedRSS models an RSS 2.0 document.
//
// Pre-conditions: decoded from <rss> only.
// Post-conditions: read-only intermediate representation.
type feedRSS struct {
	Channel feedRSSChannel `xml:"channel"`
}

// feedRSSChannel models an RSS channel.
//
// Pre-conditions: decoded from <channel> only.
// Post-conditions: read-only intermediate representation.
type feedRSSChannel struct {
	Title string        `xml:"title"`
	Items []feedRSSItem `xml:"item"`
}

// feedRSSItem models an RSS item.
//
// Pre-conditions: decoded from <item> only.
// Post-conditions: read-only intermediate representation.
type feedRSSItem struct {
	Title          string `xml:"title"`
	Link           string `xml:"link"`
	Description    string `xml:"description"`
	Content        string `xml:"content"`
	ContentEncoded string `xml:"encoded"`
	Author         string `xml:"author"`
	PubDate        string `xml:"pubDate"`
	Date           string `xml:"date"`
	GUID           string `xml:"guid"`
}

// feedAtom models an Atom 1.0 document.
//
// Pre-conditions: decoded from <feed> only.
// Post-conditions: read-only intermediate representation.
type feedAtom struct {
	Title   string          `xml:"title"`
	Entries []feedAtomEntry `xml:"entry"`
}

// feedAtomEntry models an Atom entry.
//
// Pre-conditions: decoded from <entry> only.
// Post-conditions: read-only intermediate representation.
type feedAtomEntry struct {
	Title     string         `xml:"title"`
	ID        string         `xml:"id"`
	Links     []feedAtomLink `xml:"link"`
	Summary   string         `xml:"summary"`
	Content   string         `xml:"content"`
	Author    string         `xml:"author>name"`
	Published string         `xml:"published"`
	Updated   string         `xml:"updated"`
}

// feedAtomLink models an Atom link element.
//
// Pre-conditions: decoded from <link> only.
// Post-conditions: read-only intermediate representation.
type feedAtomLink struct {
	Rel  string `xml:"rel,attr"`
	Href string `xml:"href,attr"`
	Type string `xml:"type,attr"`
}

// ParseFeedXML parses an RSS 2.0 or Atom 1.0 document into RawCandidates.
//
// Pre-conditions: r must be non-nil (ErrInvalidInput otherwise), niche must be
// Valid (ErrInvalidNiche otherwise) and limit must be >= 0 (ErrInvalidInput
// otherwise, 0 selects DefaultFetchLimit).
// Post-conditions: returns at most limit candidates tagged with niche and
// sourceName, ordered as in the document, with blank-title entries skipped.
// Every Summary is HTML-stripped, entity-decoded, whitespace-collapsed and
// truncated to DefaultMaxSummaryRunes runes, falling back to the Title when
// empty. Atom links prefer rel="alternate" or an empty rel, then the first
// non-empty href, then <id>, then fallbackURL. Malformed or unknown-root XML
// returns a wrapped ErrFeedDecode.
func ParseFeedXML(r io.Reader, niche Niche, sourceName, fallbackURL string, limit int) ([]RawCandidate, error) {
	if r == nil {
		return nil, fmt.Errorf("%w: nil reader", ErrInvalidInput)
	}
	if !niche.Valid() {
		return nil, fmt.Errorf("%w: %q", ErrInvalidNiche, string(niche))
	}
	if limit < 0 {
		return nil, fmt.Errorf("%w: limit must be >= 0", ErrInvalidInput)
	}
	limit = resolveLimit(limit, DefaultFetchLimit)

	raw, err := io.ReadAll(io.LimitReader(r, DefaultMaxBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %s", ErrFeedDecode, sanitizeURLString(err.Error()))
	}
	if int64(len(raw)) > DefaultMaxBodyBytes {
		return nil, fmt.Errorf("%w: limit %d bytes", ErrFeedPayloadTooLarge, DefaultMaxBodyBytes)
	}

	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty payload", ErrFeedDecode)
	}

	var probe struct {
		XMLName xml.Name
	}
	if err := xml.Unmarshal([]byte(trimmed), &probe); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrFeedDecode, sanitizeURLString(err.Error()))
	}

	switch strings.ToLower(probe.XMLName.Local) {
	case "rss":
		var doc feedRSS
		if err := xml.Unmarshal([]byte(trimmed), &doc); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrFeedDecode, sanitizeURLString(err.Error()))
		}
		items := doc.Channel.Items
		out := make([]RawCandidate, 0, len(items))
		for _, it := range items {
			if len(out) >= limit {
				break
			}
			title := cleanText(it.Title)
			if title == "" {
				continue
			}
			summary := firstNonEmpty(cleanText(it.Description), cleanText(it.ContentEncoded), cleanText(it.Content))
			sourceURL := firstNonEmpty(it.Link, it.GUID, fallbackURL)
			out = append(out, buildFeedCandidate(niche, sourceName, title, summary, sourceURL,
				firstNonEmpty(it.PubDate, it.Date)))
		}
		return out, nil
	case "feed":
		var doc feedAtom
		if err := xml.Unmarshal([]byte(trimmed), &doc); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrFeedDecode, sanitizeURLString(err.Error()))
		}
		entries := doc.Entries
		out := make([]RawCandidate, 0, len(entries))
		for _, en := range entries {
			if len(out) >= limit {
				break
			}
			title := cleanText(en.Title)
			if title == "" {
				continue
			}
			summary := firstNonEmpty(cleanText(en.Summary), cleanText(en.Content))
			sourceURL := pickAtomLink(en.Links, en.ID, fallbackURL)
			out = append(out, buildFeedCandidate(niche, sourceName, title, summary, sourceURL,
				firstNonEmpty(en.Published, en.Updated)))
		}
		return out, nil
	default:
		return nil, fmt.Errorf("%w: unsupported root element %q", ErrFeedDecode, probe.XMLName.Local)
	}
}

// buildFeedCandidate assembles a normalized candidate from feed fields.
//
// Pre-conditions: niche must be Valid; title must be non-blank after cleaning.
// Post-conditions: returns a candidate whose Summary is cleaned, truncated to
// DefaultMaxSummaryRunes runes and never blank (Title is used when empty) and
// whose PublishedAt is the first parseable date among dateValue or is zero.
func buildFeedCandidate(niche Niche, sourceName, title, summary, sourceURL, dateValue string) RawCandidate {
	if strings.TrimSpace(summary) == "" {
		summary = title
	}
	summary = truncateRunes(cleanText(summary), DefaultMaxSummaryRunes)
	cand := RawCandidate{
		Niche:      niche,
		Title:      title,
		Summary:    summary,
		SourceURL:  strings.TrimSpace(sourceURL),
		SourceName: sourceName,
	}
	if t := parseDate(dateValue, feedDateLayouts...); !t.IsZero() {
		cand.PublishedAt = t.UTC()
	}
	return cand
}

// pickAtomLink resolves the canonical URL of an Atom entry.
//
// Pre-conditions: links may be empty; id and fallbackURL may be blank.
// Post-conditions: prefers a rel="alternate" or empty-rel href, then the first
// non-empty href, then id, then fallbackURL.
func pickAtomLink(links []feedAtomLink, id, fallbackURL string) string {
	for _, l := range links {
		rel := strings.ToLower(strings.TrimSpace(l.Rel))
		if (rel == "alternate" || rel == "") && strings.TrimSpace(l.Href) != "" {
			return strings.TrimSpace(l.Href)
		}
	}
	for _, l := range links {
		if strings.TrimSpace(l.Href) != "" {
			return strings.TrimSpace(l.Href)
		}
	}
	return firstNonEmpty(id, fallbackURL)
}
