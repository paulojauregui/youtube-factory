package broll

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/paulojauregui/youtube-factory/internal/config"
)

// DefaultArchiveBaseURL is the canonical base URL for the archive music source.
//
// Pre-conditions: none.
// Post-conditions: callers may append search paths without normalizing scheme.
const (
	DefaultArchiveBaseURL = "https://archive.org"
)

// MusicLicense enumerates the license identifiers recognised for music tracks.
//
// Pre-conditions: values are matched verbatim, case-sensitively.
// Post-conditions: only the listed identifiers can be reported commercial-safe.
type MusicLicense string

// Supported music license identifiers.
//
// Pre-conditions: none.
// Post-conditions: each constant is a stable wire value used by providers.
const (
	LicenseYTALNoAttribution  MusicLicense = "ytal_no_attribution"
	LicenseCC0                MusicLicense = "cc0_1_0"
	LicensePixabayNoContentID MusicLicense = "pixabay_no_content_id"
)

// Sentinel errors reported by the music catalogue helpers.
//
// Pre-conditions: callers compare with errors.Is rather than string matching.
// Post-conditions: the messages are stable and prefixed with the package name.
var (
	ErrUnknownNiche  = errors.New("broll: unknown niche or music genre")
	ErrUnsafeLicense = errors.New("broll: music track license is not commercial-safe CC0/YTAL")
	ErrNoMusicTracks = errors.New("broll: no commercial-safe music tracks available for genre")
)

// IsCommercialSafeLicense reports whether a license permits commercial use.
//
// Pre-conditions: license must be a value supplied by a provider, not free text.
// Post-conditions: returns true only for the CC0, YTAL and Pixabay no-Content-ID
// identifiers; every other value, including the empty string, returns false.
func IsCommercialSafeLicense(license MusicLicense) bool {
	switch license {
	case LicenseYTALNoAttribution, LicenseCC0, LicensePixabayNoContentID:
		return true
	default:
		return false
	}
}

// DuckingProfile describes the side-chain compression applied to music beds
// under narration.
//
// Pre-conditions: fields are populated from a GenreProfile or equivalent config.
// Post-conditions: the filter helpers render deterministic ffmpeg filter strings.
type DuckingProfile struct {
	PreDuckGainDB float64 `json:"pre_duck_gain_db"`
	Threshold     float64 `json:"threshold"`
	Ratio         float64 `json:"ratio"`
	AttackMS      int     `json:"attack_ms"`
	ReleaseMS     int     `json:"release_ms"`
}

// SidechainFilter renders the ffmpeg sidechaincompress filter for the profile.
//
// Pre-conditions: Threshold and Ratio are finite positive numbers; AttackMS and
// ReleaseMS are non-negative milliseconds.
// Post-conditions: returns a string such as
// "sidechaincompress=threshold=0.015:ratio=6:attack=15:release=400" using the
// shortest round-trip representation of the float fields.
func (d DuckingProfile) SidechainFilter() string {
	return fmt.Sprintf(
		"sidechaincompress=threshold=%s:ratio=%s:attack=%d:release=%d",
		strconv.FormatFloat(d.Threshold, 'g', -1, 64),
		strconv.FormatFloat(d.Ratio, 'g', -1, 64),
		d.AttackMS,
		d.ReleaseMS,
	)
}

// VolumeFilter renders the ffmpeg volume filter for the pre-duck gain.
//
// Pre-conditions: PreDuckGainDB is a finite decibel value, typically negative.
// Post-conditions: returns a string such as "volume=-18dB" using the shortest
// round-trip representation of the gain.
func (d DuckingProfile) VolumeFilter() string {
	return fmt.Sprintf("volume=%sdB", strconv.FormatFloat(d.PreDuckGainDB, 'g', -1, 64))
}

// GenreProfile maps a content niche to a music genre, tempo bounds, ducking
// settings and archive search keywords.
//
// Pre-conditions: built from the canonical table or an equivalent unmarshalled
// config; ArchiveKeywords must not be mutated by callers of the lookup helpers.
// Post-conditions: the profile is safe to hand to the renderer and search layers.
type GenreProfile struct {
	Genre           string         `json:"genre"`
	Niche           string         `json:"niche"`
	DisplayName     string         `json:"display_name"`
	MinBPM          int            `json:"min_bpm"`
	MaxBPM          int            `json:"max_bpm"`
	Ducking         DuckingProfile `json:"ducking"`
	ArchiveKeywords []string       `json:"archive_keywords"`
}

// genreProfiles is the canonical table mapping the seven content channels to
// their music genres.
//
// Pre-conditions: entries are keyed by lowercase hyphenated niche identifiers;
// do not mutate in place, always copy via the lookup helpers.
// Post-conditions: every niche and genre in the table is unique.
var genreProfiles = []GenreProfile{
	{
		Genre:       "orchestral_tension",
		Niche:       "history",
		DisplayName: "Orchestral Tension",
		MinBPM:      70,
		MaxBPM:      90,
		Ducking:     DuckingProfile{-18, 0.015, 6, 15, 400},
		ArchiveKeywords: []string{
			"orchestral",
			"cinematic",
			"strings",
		},
	},
	{
		Genre:       "synth_minimal",
		Niche:       "tech-news",
		DisplayName: "Synth Minimal",
		MinBPM:      105,
		MaxBPM:      120,
		Ducking:     DuckingProfile{-18, 0.015, 6, 10, 300},
		ArchiveKeywords: []string{
			"synth",
			"minimal",
			"electronic",
		},
	},
	{
		Genre:       "corporate_pulse",
		Niche:       "stock-market",
		DisplayName: "Corporate Pulse",
		MinBPM:      95,
		MaxBPM:      115,
		Ducking:     DuckingProfile{-19, 0.015, 6, 12, 320},
		ArchiveKeywords: []string{
			"electronic",
			"ambient",
			"pulse",
		},
	},
	{
		Genre:       "upbeat_pop_beat",
		Niche:       "celebrity",
		DisplayName: "Upbeat Pop Beat",
		MinBPM:      110,
		MaxBPM:      125,
		Ducking:     DuckingProfile{-18, 0.015, 5, 10, 250},
		ArchiveKeywords: []string{
			"pop",
			"funk",
			"groove",
		},
	},
	{
		Genre:       "newsroom_underscore",
		Niche:       "politics-laws",
		DisplayName: "Newsroom Underscore",
		MinBPM:      75,
		MaxBPM:      90,
		Ducking:     DuckingProfile{-20, 0.012, 7, 15, 450},
		ArchiveKeywords: []string{
			"ambient",
			"piano",
			"underscore",
		},
	},
	{
		Genre:       "ambient_sci_synth",
		Niche:       "science",
		DisplayName: "Ambient Sci Synth",
		MinBPM:      85,
		MaxBPM:      105,
		Ducking:     DuckingProfile{-18, 0.015, 6, 15, 350},
		ArchiveKeywords: []string{
			"space",
			"ambient",
			"synth",
		},
	},
	{
		Genre:       "dark_drone_suspense",
		Niche:       "true-crime",
		DisplayName: "Dark Drone Suspense",
		MinBPM:      65,
		MaxBPM:      80,
		Ducking:     DuckingProfile{-19, 0.012, 7, 15, 500},
		ArchiveKeywords: []string{
			"dark",
			"drone",
			"suspense",
		},
	},
}

// copyGenreProfile duplicates a profile including its keyword slice.
//
// Pre-conditions: src comes from the canonical table.
// Post-conditions: the returned value shares no backing array with src.
func copyGenreProfile(src GenreProfile) GenreProfile {
	out := src
	out.ArchiveKeywords = append([]string(nil), src.ArchiveKeywords...)
	return out
}

// normalizeNicheKey canonicalises a niche identifier for table matching.
//
// Pre-conditions: key may be any user- or config-supplied string.
// Post-conditions: returns a trimmed, lowercased value with underscores turned
// into hyphens.
func normalizeNicheKey(key string) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimSpace(key)), "_", "-")
}

// normalizeGenreKey canonicalises a genre identifier for table matching.
//
// Pre-conditions: key may be any user- or config-supplied string.
// Post-conditions: returns a trimmed, lowercased value with hyphens turned into
// underscores.
func normalizeGenreKey(key string) string {
	return strings.ReplaceAll(strings.ToLower(strings.TrimSpace(key)), "-", "_")
}

// ProfileForNiche resolves the genre profile assigned to a content niche.
//
// Pre-conditions: niche may be empty or oddly cased; it is normalised before
// matching.
// Post-conditions: returns the matching profile with a defensive copy of
// ArchiveKeywords and true, or the zero profile and false when unknown.
func ProfileForNiche(niche string) (GenreProfile, bool) {
	want := normalizeNicheKey(niche)
	for _, p := range genreProfiles {
		if normalizeNicheKey(p.Niche) == want {
			return copyGenreProfile(p), true
		}
	}
	return GenreProfile{}, false
}

// ProfileForGenre resolves the genre profile by music genre identifier.
//
// Pre-conditions: genre may be empty or oddly cased; it is normalised before
// matching.
// Post-conditions: returns the matching profile with a defensive copy of
// ArchiveKeywords and true, or the zero profile and false when unknown.
func ProfileForGenre(genre string) (GenreProfile, bool) {
	want := normalizeGenreKey(genre)
	for _, p := range genreProfiles {
		if normalizeGenreKey(p.Genre) == want {
			return copyGenreProfile(p), true
		}
	}
	return GenreProfile{}, false
}

// AllGenreProfiles returns every canonical genre profile sorted by niche.
//
// Pre-conditions: none.
// Post-conditions: returns a fresh slice, each element with its own
// ArchiveKeywords backing array, ordered by Niche ascending.
func AllGenreProfiles() []GenreProfile {
	out := make([]GenreProfile, 0, len(genreProfiles))
	for _, p := range genreProfiles {
		out = append(out, copyGenreProfile(p))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Niche < out[j].Niche })
	return out
}

// MusicTrack is one licensed music bed available to a genre.
//
// Pre-conditions: License is a provider-supplied MusicLicense value and at
// least one of FilePath, S3Key or DownloadURL identifies the audio bytes.
// Post-conditions: the JSON shape is stable for catalog.json persistence and
// Genre/Niche always match a canonical GenreProfile once validated.
type MusicTrack struct {
	ID            string       `json:"id"`
	Title         string       `json:"title"`
	Genre         string       `json:"genre"`
	Niche         string       `json:"niche"`
	License       MusicLicense `json:"license"`
	Source        string       `json:"source"`
	FilePath      string       `json:"file_path,omitempty"`
	S3Key         string       `json:"s3_key,omitempty"`
	DownloadURL   string       `json:"download_url,omitempty"`
	BPM           int          `json:"bpm,omitempty"`
	DurationSec   int          `json:"duration_sec,omitempty"`
	ContentIDFree bool         `json:"content_id_free"`
}

// MusicSelection is a track paired with the profile it was selected for.
//
// Pre-conditions: produced only by MusicSelector selection methods.
// Post-conditions: Profile carries its own ArchiveKeywords copy so callers may
// mutate it without touching the canonical table.
type MusicSelection struct {
	Track   MusicTrack   `json:"track"`
	Profile GenreProfile `json:"profile"`
}

// musicOptions is the resolved configuration for a MusicSelector.
//
// Pre-conditions: only populated by NewMusicSelector and LoadMusicPoolFromDir.
// Post-conditions: archiveBaseURL is non-empty before validation runs.
type musicOptions struct {
	httpClient     *http.Client
	archiveBaseURL string
}

// MusicOption mutates music options before MusicSelector validation.
//
// Pre-conditions: options are applied in the order supplied; later options win.
// Post-conditions: invalid arguments are ignored rather than causing failure.
type MusicOption func(*musicOptions)

// WithMusicHTTPClient overrides the HTTP client used for archive discovery.
//
// Pre-conditions: hc must be usable; a nil hc is ignored and the tuned default
// client is retained.
// Post-conditions: the selector issues all archive traffic through hc.
func WithMusicHTTPClient(hc *http.Client) MusicOption {
	return func(o *musicOptions) {
		if hc == nil {
			return
		}
		o.httpClient = hc
	}
}

// WithArchiveBaseURL overrides the Internet Archive base URL.
//
// Pre-conditions: rawURL must be an absolute http or https URL with a host;
// validation happens in NewMusicSelector and LoadMusicPoolFromDir.
// Post-conditions: trailing slashes are removed by validateBaseURL.
func WithArchiveBaseURL(rawURL string) MusicOption {
	return func(o *musicOptions) {
		o.archiveBaseURL = rawURL
	}
}

// maxArchiveSearchBodyBytes caps the archive search payload read into memory.
//
// Pre-conditions: none.
// Post-conditions: oversized responses fail decoding instead of exhausting
// memory.
const maxArchiveSearchBodyBytes int64 = 8 << 20

// musicAudioExtensions lists the file extensions accepted by the directory
// scanner.
//
// Pre-conditions: keys are lowercase extensions including the leading dot.
// Post-conditions: lookup is case-insensitive via strings.ToLower on the ext.
var musicAudioExtensions = map[string]struct{}{
	".mp3":  {},
	".wav":  {},
	".flac": {},
	".ogg":  {},
	".m4a":  {},
}

// isAudioFileName reports whether a directory entry names supported audio.
//
// Pre-conditions: name may be any file name, including one with no extension.
// Post-conditions: returns true only for .mp3, .wav, .flac, .ogg and .m4a,
// compared case-insensitively.
func isAudioFileName(name string) bool {
	_, ok := musicAudioExtensions[strings.ToLower(filepath.Ext(name))]
	return ok
}

// nonEmpty returns the trimmed primary value or a trimmed fallback.
//
// Pre-conditions: both arguments may be empty or whitespace only.
// Post-conditions: the result is never the primary when it is blank; the
// fallback is returned trimmed instead.
func nonEmpty(primary, fallback string) string {
	if trimmed := strings.TrimSpace(primary); trimmed != "" {
		return trimmed
	}
	return strings.TrimSpace(fallback)
}

// resolveProfile resolves a profile from a niche/genre pair, tolerating values
// that were swapped by a caller.
//
// Pre-conditions: either argument may be empty or oddly cased.
// Post-conditions: tries niche then genre against both tables and returns a
// defensive profile copy, or the zero profile and false when nothing matched.
func resolveProfile(niche, genre string) (GenreProfile, bool) {
	for _, candidate := range []string{niche, genre} {
		if strings.TrimSpace(candidate) == "" {
			continue
		}
		if profile, ok := ProfileForNiche(candidate); ok {
			return profile, true
		}
		if profile, ok := ProfileForGenre(candidate); ok {
			return profile, true
		}
	}
	return GenreProfile{}, false
}

// newMusicHTTPClient builds the default timeout-bound discovery client.
//
// Pre-conditions: none.
// Post-conditions: the client bounds whole requests to 30s with 10s dial and
// TLS handshake timeouts and a 15s response-header timeout.
func newMusicHTTPClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DialContext = (&net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext
	transport.TLSHandshakeTimeout = 10 * time.Second
	transport.ResponseHeaderTimeout = 15 * time.Second
	transport.IdleConnTimeout = 60 * time.Second
	return &http.Client{Timeout: 30 * time.Second, Transport: transport}
}

// MusicSelector serves commercial-safe music tracks grouped by genre.
//
// Pre-conditions: built only via NewMusicSelector or LoadMusicPoolFromDir; the
// zero value is not usable.
// Post-conditions: the selector is safe for concurrent use and every stored
// track is licensed CC0/YTAL/Pixabay-safe with a resolvable locator.
type MusicSelector struct {
	mu             sync.RWMutex
	byGenre        map[string][]MusicTrack
	httpClient     *http.Client
	archiveBaseURL string
}

// NewMusicSelector validates a track pool and builds a MusicSelector.
//
// Pre-conditions: every track must carry a non-empty ID, a Genre or Niche that
// resolves to one canonical profile, ContentIDFree with a commercial-safe
// license, and one of FilePath, S3Key or DownloadURL; archiveBaseURL must be an
// absolute http/https URL.
// Post-conditions: tracks are grouped and sorted by ID per genre, duplicate IDs
// inside a genre fail with ErrInvalidInput, unknown profiles fail with
// ErrUnknownNiche, unsafe licenses fail with ErrUnsafeLicense, and the selector
// is ready for concurrent selection.
func NewMusicSelector(tracks []MusicTrack, opts ...MusicOption) (*MusicSelector, error) {
	o := &musicOptions{archiveBaseURL: DefaultArchiveBaseURL}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		opt(o)
	}

	archiveBase, err := validateBaseURL(o.archiveBaseURL, "archiveBaseURL")
	if err != nil {
		return nil, err
	}
	httpClient := o.httpClient
	if httpClient == nil {
		httpClient = newMusicHTTPClient()
	}

	byGenre := make(map[string][]MusicTrack)
	seen := make(map[string]map[string]struct{})
	for _, track := range tracks {
		track.ID = strings.TrimSpace(track.ID)
		if track.ID == "" {
			return nil, fmt.Errorf("%w: track id is empty", ErrInvalidInput)
		}

		var genreProfile, nicheProfile GenreProfile
		var genreOK, nicheOK bool
		if strings.TrimSpace(track.Genre) != "" {
			genreProfile, genreOK = ProfileForGenre(track.Genre)
		}
		if strings.TrimSpace(track.Niche) != "" {
			nicheProfile, nicheOK = ProfileForNiche(track.Niche)
		}

		var profile GenreProfile
		switch {
		case genreOK && nicheOK:
			if genreProfile.Genre != nicheProfile.Genre {
				return nil, fmt.Errorf("%w: track %q genre %q and niche %q resolve to different profiles",
					ErrUnknownNiche, track.ID, track.Genre, track.Niche)
			}
			profile = genreProfile
		case genreOK:
			profile = genreProfile
		case nicheOK:
			profile = nicheProfile
		default:
			resolved, ok := resolveProfile(track.Niche, track.Genre)
			if !ok {
				return nil, fmt.Errorf("%w: track %q", ErrUnknownNiche, track.ID)
			}
			profile = resolved
		}
		track.Genre = profile.Genre
		track.Niche = profile.Niche

		if !track.ContentIDFree || !IsCommercialSafeLicense(track.License) {
			return nil, fmt.Errorf("%w: track %q", ErrUnsafeLicense, track.ID)
		}
		if strings.TrimSpace(track.FilePath) == "" &&
			strings.TrimSpace(track.S3Key) == "" &&
			strings.TrimSpace(track.DownloadURL) == "" {
			return nil, fmt.Errorf("%w: track %q has no file path, s3 key or download url", ErrInvalidInput, track.ID)
		}

		group := seen[profile.Genre]
		if group == nil {
			group = make(map[string]struct{})
			seen[profile.Genre] = group
		}
		if _, dup := group[track.ID]; dup {
			return nil, fmt.Errorf("%w: duplicate track id %q for genre %q", ErrInvalidInput, track.ID, profile.Genre)
		}
		group[track.ID] = struct{}{}
		byGenre[profile.Genre] = append(byGenre[profile.Genre], track)
	}

	for genre := range byGenre {
		items := byGenre[genre]
		sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	}

	return &MusicSelector{
		byGenre:        byGenre,
		httpClient:     httpClient,
		archiveBaseURL: archiveBase,
	}, nil
}

// LoadMusicPoolFromDir builds a MusicSelector from a music pool directory.
//
// Pre-conditions: rootDir must name an existing directory; when it holds a
// catalog.json, every entry must decode into []MusicTrack without unknown
// fields or trailing JSON, and each declared FilePath must stay inside rootDir
// and name an existing regular file. Without catalog.json only subdirectories
// whose names match a canonical niche or genre are scanned for audio files.
// Post-conditions: returns a validated selector whose local tracks carry
// absolute FilePath values, or an error wrapping ErrInvalidInput.
func LoadMusicPoolFromDir(rootDir string, opts ...MusicOption) (*MusicSelector, error) {
	trimmed := strings.TrimSpace(rootDir)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: rootDir is empty", ErrInvalidInput)
	}
	info, err := os.Stat(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: rootDir %q: %v", ErrInvalidInput, trimmed, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: rootDir %q is not a directory", ErrInvalidInput, trimmed)
	}
	absRoot, err := filepath.Abs(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve rootDir %q: %v", ErrInvalidInput, trimmed, err)
	}

	catalogPath := filepath.Join(absRoot, "catalog.json")
	catalog, err := os.Open(catalogPath)
	switch {
	case err == nil:
		defer func() { _ = catalog.Close() }()
		tracks, decodeErr := decodeMusicCatalog(catalog, catalogPath)
		if decodeErr != nil {
			return nil, decodeErr
		}
		if resolveErr := resolveMusicTrackPaths(tracks, absRoot); resolveErr != nil {
			return nil, resolveErr
		}
		return NewMusicSelector(tracks, opts...)
	case os.IsNotExist(err):
		return loadMusicPoolFromTree(absRoot, opts...)
	default:
		return nil, fmt.Errorf("%w: open %s: %v", ErrInvalidInput, catalogPath, err)
	}
}

// decodeMusicCatalog strictly decodes a catalog.json stream.
//
// Pre-conditions: r must stream a JSON array of MusicTrack objects using only
// known field names.
// Post-conditions: returns the decoded tracks, or an error wrapping
// ErrInvalidInput for malformed JSON, unknown fields or trailing content.
func decodeMusicCatalog(r io.Reader, name string) ([]MusicTrack, error) {
	dec := json.NewDecoder(r)
	dec.DisallowUnknownFields()
	var tracks []MusicTrack
	if err := dec.Decode(&tracks); err != nil {
		return nil, fmt.Errorf("%w: decode %s: %v", ErrInvalidInput, name, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: %s contains trailing JSON content", ErrInvalidInput, name)
	}
	return tracks, nil
}

// resolveMusicTrackPaths anchors and sandboxes catalog FilePaths under root.
//
// Pre-conditions: tracks may hold relative or absolute FilePaths; root must be
// an absolute directory path. Tracks without a FilePath are left untouched.
// Post-conditions: each FilePath becomes absolute under root, or the function
// returns an error wrapping ErrInvalidInput for traversal attempts, missing
// paths, or directories.
func resolveMusicTrackPaths(tracks []MusicTrack, root string) error {
	for i := range tracks {
		fp := strings.TrimSpace(tracks[i].FilePath)
		if fp == "" {
			continue
		}
		resolved := fp
		if !filepath.IsAbs(fp) {
			resolved = filepath.Join(root, fp)
		} else {
			resolved = filepath.Clean(fp)
		}
		absTarget, err := filepath.Abs(resolved)
		if err != nil {
			return fmt.Errorf("%w: track %q path %q: %v", ErrInvalidInput, tracks[i].ID, fp, err)
		}
		rel, err := filepath.Rel(root, absTarget)
		if err != nil {
			return fmt.Errorf("%w: track %q path %q: %v", ErrInvalidInput, tracks[i].ID, fp, err)
		}
		if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			return fmt.Errorf("%w: track %q path %q escapes music pool root", ErrInvalidInput, tracks[i].ID, fp)
		}
		targetInfo, err := os.Stat(absTarget)
		if err != nil {
			return fmt.Errorf("%w: track %q file %q: %v", ErrInvalidInput, tracks[i].ID, fp, err)
		}
		if targetInfo.IsDir() {
			return fmt.Errorf("%w: track %q file %q is not a regular file", ErrInvalidInput, tracks[i].ID, fp)
		}
		tracks[i].FilePath = absTarget
	}
	return nil
}

// loadMusicPoolFromTree scans a music pool directory tree without a catalog.
//
// Pre-conditions: absRoot must be an absolute directory path whose immediate
// subdirectories may be named after canonical niches or genres.
// Post-conditions: returns a selector built from every supported audio file in
// matching subdirectories, tagged as YTAL no-attribution, or an error wrapping
// ErrInvalidInput when a matching directory cannot be read.
func loadMusicPoolFromTree(absRoot string, opts ...MusicOption) (*MusicSelector, error) {
	entries, err := os.ReadDir(absRoot)
	if err != nil {
		return nil, fmt.Errorf("%w: read music pool root %q: %v", ErrInvalidInput, absRoot, err)
	}

	var tracks []MusicTrack
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		profile, ok := ProfileForNiche(entry.Name())
		if !ok {
			profile, ok = ProfileForGenre(entry.Name())
		}
		if !ok {
			continue
		}
		dir := filepath.Join(absRoot, entry.Name())
		files, readErr := os.ReadDir(dir)
		if readErr != nil {
			return nil, fmt.Errorf("%w: read genre directory %q: %v", ErrInvalidInput, dir, readErr)
		}
		for _, file := range files {
			if file.IsDir() || !isAudioFileName(file.Name()) {
				continue
			}
			tracks = append(tracks, MusicTrack{
				ID:            profile.Genre + "/" + file.Name(),
				Title:         strings.TrimSuffix(file.Name(), filepath.Ext(file.Name())),
				Genre:         profile.Genre,
				Niche:         profile.Niche,
				License:       LicenseYTALNoAttribution,
				Source:        "ytal",
				FilePath:      filepath.Join(dir, file.Name()),
				ContentIDFree: true,
			})
		}
	}
	return NewMusicSelector(tracks, opts...)
}

// SelectForNiche deterministically picks a track for a niche or genre key.
//
// Pre-conditions: niche must resolve through ProfileForNiche or
// ProfileForGenre; seed is any caller-stable string, including empty.
// Post-conditions: the same niche and seed always return the same track from
// that genre's ID-sorted pool, with a defensive Profile copy; an unknown key
// fails with ErrUnknownNiche and an empty pool with ErrNoMusicTracks.
func (s *MusicSelector) SelectForNiche(niche, seed string) (MusicSelection, error) {
	profile, ok := ProfileForNiche(niche)
	if !ok {
		profile, ok = ProfileForGenre(niche)
	}
	if !ok {
		return MusicSelection{}, fmt.Errorf("%w: %q", ErrUnknownNiche, niche)
	}

	s.mu.RLock()
	tracks := s.byGenre[profile.Genre]
	s.mu.RUnlock()

	if len(tracks) == 0 {
		return MusicSelection{}, fmt.Errorf("%w: %q", ErrNoMusicTracks, profile.Genre)
	}
	sum := sha256.Sum256([]byte(profile.Genre + ":" + seed))
	idx := binary.BigEndian.Uint64(sum[:8]) % uint64(len(tracks))
	return MusicSelection{Track: tracks[idx], Profile: copyGenreProfile(profile)}, nil
}

// SelectForChannel picks the music bed configured for a channel.
//
// Pre-conditions: ch must be a loaded channel config; the selector must be
// built. Channel MusicGenre wins over Niche when both are set.
// Post-conditions: behaves exactly like SelectForNiche for the resolved key and
// surfaces the same ErrUnknownNiche or ErrNoMusicTracks failures.
func (s *MusicSelector) SelectForChannel(ch config.ChannelConfig, seed string) (MusicSelection, error) {
	key := strings.TrimSpace(ch.MusicGenre)
	if key == "" {
		key = strings.TrimSpace(ch.Niche)
	}
	return s.SelectForNiche(key, seed)
}

// TracksForGenre returns a detached copy of a genre's track pool.
//
// Pre-conditions: genre may be a genre or niche identifier, possibly oddly
// cased; the selector must be built.
// Post-conditions: returns a fresh slice that callers may sort or mutate
// freely, or nil when the key resolves to no known profile.
func (s *MusicSelector) TracksForGenre(genre string) []MusicTrack {
	profile, ok := ProfileForGenre(genre)
	if !ok {
		profile, ok = ProfileForNiche(genre)
	}
	if !ok {
		return nil
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	src := s.byGenre[profile.Genre]
	out := make([]MusicTrack, len(src))
	copy(out, src)
	return out
}

// archiveSearchDoc is one Internet Archive advancedsearch row.
//
// Pre-conditions: decoded from the fields requested by DiscoverArchiveCC0.
// Post-conditions: Identifier, Title and LicenseURL are raw provider values.
type archiveSearchDoc struct {
	Identifier string `json:"identifier"`
	Title      string `json:"title"`
	LicenseURL string `json:"licenseurl"`
}

// archiveSearchResponse is the envelope returned by advancedsearch.php.
//
// Pre-conditions: JSON produced with output=json.
// Post-conditions: only Response.Docs is consumed; other fields are ignored.
type archiveSearchResponse struct {
	Response struct {
		Docs []archiveSearchDoc `json:"docs"`
	} `json:"response"`
}

// DiscoverArchiveCC0 searches the Internet Archive for CC0 music candidates.
//
// Pre-conditions: ctx must not be nil, niche must resolve to a canonical
// profile, and limit must be >= 1; only items whose licenseurl names the
// CC0 1.0 or public-domain mark 1.0 deeds are accepted.
// Post-conditions: returns at most limit tracks tagged cc0_1_0 from
// internet_archive with archive-prefixed IDs and mp3 download URLs, or an error
// wrapping ErrInvalidInput, ErrUnknownNiche or ErrProviderUnavailable; the
// returned tracks are candidates and must be re-validated before playback.
func (s *MusicSelector) DiscoverArchiveCC0(ctx context.Context, niche string, limit int) ([]MusicTrack, error) {
	if isTypedNil(ctx) {
		return nil, fmt.Errorf("%w: ctx is nil", ErrInvalidInput)
	}
	profile, ok := ProfileForNiche(niche)
	if !ok {
		profile, ok = ProfileForGenre(niche)
	}
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownNiche, niche)
	}
	if limit < 1 {
		return nil, fmt.Errorf("%w: limit must be >= 1, got %d", ErrInvalidInput, limit)
	}

	q := fmt.Sprintf("collection:freemusicarchive AND licenseurl:*publicdomain* AND (%s)",
		strings.Join(profile.ArchiveKeywords, " OR "))
	params := url.Values{}
	params.Set("q", q)
	params.Add("fl[]", "identifier")
	params.Add("fl[]", "title")
	params.Add("fl[]", "licenseurl")
	params.Set("rows", strconv.Itoa(limit*2))
	params.Set("output", "json")
	endpoint := s.archiveBaseURL + "/advancedsearch.php?" + params.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: build archive search request: %v", ErrInvalidInput, sanitizeURLError(err))
	}
	req.Header.Set("Accept", "application/json")

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: archive search request failed: %v", ErrProviderUnavailable, sanitizeURLError(err))
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%w: archive search returned HTTP %d for %s",
			ErrProviderUnavailable, resp.StatusCode, redactURL(endpoint))
	}

	var payload archiveSearchResponse
	dec := json.NewDecoder(io.LimitReader(resp.Body, maxArchiveSearchBodyBytes))
	if err := dec.Decode(&payload); err != nil {
		return nil, fmt.Errorf("%w: decode archive search response: %v", ErrProviderUnavailable, err)
	}

	const (
		cc0ZeroDeed = "creativecommons.org/publicdomain/zero/1.0"
		ccMarkDeed  = "creativecommons.org/publicdomain/mark/1.0"
	)
	out := make([]MusicTrack, 0, limit)
	for _, doc := range payload.Response.Docs {
		if len(out) >= limit {
			break
		}
		id := strings.TrimSpace(doc.Identifier)
		if id == "" || strings.ContainsAny(id, `/\`) || strings.Contains(id, "..") {
			continue
		}
		lic := strings.ToLower(strings.TrimSpace(doc.LicenseURL))
		if !strings.Contains(lic, cc0ZeroDeed) && !strings.Contains(lic, ccMarkDeed) {
			continue
		}
		out = append(out, MusicTrack{
			ID:            "archive:" + id,
			Title:         nonEmpty(doc.Title, id),
			Genre:         profile.Genre,
			Niche:         profile.Niche,
			License:       LicenseCC0,
			Source:        "internet_archive",
			DownloadURL:   fmt.Sprintf("%s/download/%s/%s.mp3", s.archiveBaseURL, url.PathEscape(id), url.PathEscape(id)),
			ContentIDFree: true,
		})
	}
	return out, nil
}
