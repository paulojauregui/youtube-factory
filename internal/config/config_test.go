package config

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Fixture secrets. Every value is a fake, but it is the exact string the
// redaction assertions look for in marshalled output and in error text.
const (
	testRepoChannelsPath = "../../config/channels.yaml"

	testS3AccessKey    = "seaweedfs-access-key-A1B2C3"
	testS3SecretKey    = "seaweedfs-secret-key-X9Y8Z7"
	testDBUser         = "ytf"
	testDBPassword     = "cnpg-hunter2-passphrase"
	testPexelsKey      = "pexels-api-key-0123456789"
	testPixabayKey     = "pixabay-api-key-0123456789"
	testTelegramToken  = "7654321:AAHTelegramBotTokenSecretValue"
	testTelegramSecret = "telegram-webhook-secret-value-0001"
	testOAuthClient    = `{"client_id":"client.apps.googleusercontent.com"}`
	testOAuthTokens    = `{"access_token":"ya29.access.token.placeholder"}`
)

// testDatabaseURL is the DATABASE_URL fixture, a secret that must never reach
// JSON output or an error message.
var testDatabaseURL = "postgres://" + testDBUser + ":" + testDBPassword +
	"@cnpg-rw.postgres.svc.cluster.local:5432/ytf?sslmode=require"

// secretPairs enumerates every secret-bearing environment variable alongside
// the value the fixtures inject, so assertions can name the offending variable
// without ever printing the value that leaked.
//
// Post-conditions:
//   - Each pair carries a non-empty name and value; the slice order is stable.
func secretPairs() []struct{ Name, Value string } {
	return []struct{ Name, Value string }{
		{"S3_ACCESS_KEY", testS3AccessKey},
		{"S3_SECRET_KEY", testS3SecretKey},
		{"DATABASE_URL", testDatabaseURL},
		{"PEXELS_API_KEY", testPexelsKey},
		{"PIXABAY_API_KEY", testPixabayKey},
		{"TELEGRAM_BOT_TOKEN", testTelegramToken},
		{"TELEGRAM_WEBHOOK_SECRET", testTelegramSecret},
		{"YOUTUBE_OAUTH_CLIENT_JSON", testOAuthClient},
		{"YOUTUBE_OAUTH_TOKENS_JSON", testOAuthTokens},
		{"OAUTH_TOKEN_ENCRYPTION_KEY", base64Key(oauthTokenKeyLen)},
	}
}

// base64Key builds a deterministic standard-base64 payload of size bytes.
//
// Pre-conditions:
//   - size >= 0.
//
// Post-conditions:
//   - The result decodes with base64.StdEncoding to exactly size bytes and
//     contains no '$', so it survives environment expansion untouched.
func base64Key(size int) string {
	buf := make([]byte, size)
	for i := range buf {
		buf[i] = byte('a' + i%26)
	}
	return base64.StdEncoding.EncodeToString(buf)
}

// validEnv returns a minimal environment that satisfies every contract,
// relying on LoadFrom defaults for everything that is not required.
//
// Post-conditions:
//   - LoadFrom(mapLookup(validEnv())) succeeds when CHANNELS_CONFIG_PATH (the
//     repo manifest) is reachable from the package directory.
func validEnv() map[string]string {
	return map[string]string{
		"TEMPORAL_HOST":              "127.0.0.1:7233",
		"S3_ENDPOINT":                "http://127.0.0.1:8333",
		"S3_BUCKET":                  "youtube-factory",
		"S3_ACCESS_KEY":              testS3AccessKey,
		"S3_SECRET_KEY":              testS3SecretKey,
		"DATABASE_URL":               testDatabaseURL,
		"VLLM_URL":                   "http://127.0.0.1:8000",
		"PEXELS_API_KEY":             testPexelsKey,
		"PIXABAY_API_KEY":            testPixabayKey,
		"TELEGRAM_BOT_TOKEN":         testTelegramToken,
		"TELEGRAM_CHAT_ID":           "-1001234567890",
		"TELEGRAM_WEBHOOK_SECRET":    testTelegramSecret,
		"YOUTUBE_OAUTH_CLIENT_JSON":  testOAuthClient,
		"YOUTUBE_OAUTH_TOKENS_JSON":  testOAuthTokens,
		"OAUTH_TOKEN_ENCRYPTION_KEY": base64Key(oauthTokenKeyLen),
		"CHANNELS_CONFIG_PATH":       filepath.FromSlash(testRepoChannelsPath),
	}
}

// mapLookup adapts a map into a LookupFunc without touching process state.
//
// Pre-conditions:
//   - env may be nil, which behaves as a fully absent environment.
//
// Post-conditions:
//   - The returned function is side-effect free and never mutates env.
func mapLookup(env map[string]string) LookupFunc {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

// TestLoadFromValidEnvAndRepoChannels asserts the happy path: defaults, the
// seven-channel manifest, ${VAR} expansion, slug lookup and secret redaction.
func TestLoadFromValidEnvAndRepoChannels(t *testing.T) {
	env := validEnv()
	env["YT_CHANNEL_ID_HISTORY"] = "UC-history-channel-id-0000000001"

	cfg, err := LoadFrom(mapLookup(env))
	if err != nil {
		t.Fatalf("LoadFrom(valid env) returned unexpected error: %v", err)
	}
	if cfg == nil {
		t.Fatal("LoadFrom(valid env) returned a nil Config with a nil error")
	}

	wantSlugs := []string{
		"history", "tech-news", "stock-market", "celebrity",
		"politics-laws", "science", "true-crime",
	}
	if len(cfg.Channels) != len(wantSlugs) {
		t.Fatalf("len(Channels) = %d, want %d", len(cfg.Channels), len(wantSlugs))
	}
	for i, want := range wantSlugs {
		if got := cfg.Channels[i].Slug; got != want {
			t.Errorf("Channels[%d].Slug = %q, want %q", i, got, want)
		}
	}

	for _, tc := range []struct {
		name string
		got  any
		want any
	}{
		{"Temporal.Host", cfg.Temporal.Host, "127.0.0.1:7233"},
		{"Temporal.Namespace", cfg.Temporal.Namespace, "default"},
		{"Temporal.CPUQueue", cfg.Temporal.CPUQueue, "yt-cpu-queue"},
		{"Temporal.GPUQueue", cfg.Temporal.GPUQueue, "yt-gpu-queue"},
		{"S3.UsePathStyle", cfg.S3.UsePathStyle, true},
		{"S3.Bucket", cfg.S3.Bucket, "youtube-factory"},
		{"S3.AccessKey", cfg.S3.AccessKey, testS3AccessKey},
		{"S3.SecretKey", cfg.S3.SecretKey, testS3SecretKey},
		{"Database.DSN", cfg.Database.DSN, testDatabaseURL},
		{"GPUWindow.StartPT", cfg.GPUWindow.StartPT, "00:30"},
		{"GPUWindow.CutoffPT", cfg.GPUWindow.CutoffPT, "05:30"},
		{"GPUWindow.HardEndPT", cfg.GPUWindow.HardEndPT, "05:45"},
		{"GPUWindow.Timezone", cfg.GPUWindow.Timezone, "America/Los_Angeles"},
		{"GPUWindow.MaxShortsPerNight", cfg.GPUWindow.MaxShortsPerNight, 6},
		{"GPUWindow.MaxConcurrentActivities", cfg.GPUWindow.MaxConcurrentActivities, 1},
		{"GPUWindow.Executor", cfg.GPUWindow.Executor, GPUExecutorDocker},
		{"BRoll.PexelsAPIKey", cfg.BRoll.PexelsAPIKey, testPexelsKey},
		{"BRoll.PixabayAPIKey", cfg.BRoll.PixabayAPIKey, testPixabayKey},
		{"Telegram.WebhookSecret", cfg.Telegram.WebhookSecret, testTelegramSecret},
		{"YouTube.DailyQuotaLimit", cfg.YouTube.DailyQuotaLimit, 10000},
		{"YouTube.UploadQuotaCost", cfg.YouTube.UploadQuotaCost, 1650},
		{"YouTube.MaxDailyUploads", cfg.YouTube.MaxDailyUploads(), 6},
		{"Dashboard.Port", cfg.Dashboard.Port, 8080},
		{"Dashboard.HealthPort", cfg.Dashboard.HealthPort, 8081},
	} {
		if tc.got != tc.want {
			t.Errorf("%s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}

	decoded, decErr := base64.StdEncoding.DecodeString(cfg.Security.OAuthTokenKey)
	if decErr != nil {
		t.Fatalf("Security.OAuthTokenKey is not standard base64: %v", decErr)
	}
	if len(decoded) != oauthTokenKeyLen {
		t.Errorf("len(decoded OAuthTokenKey) = %d, want %d", len(decoded), oauthTokenKeyLen)
	}
	if want := base64.StdEncoding.EncodedLen(oauthTokenKeyLen); len(cfg.Security.OAuthTokenKey) != want {
		t.Errorf("len(Security.OAuthTokenKey) = %d, want %d", len(cfg.Security.OAuthTokenKey), want)
	}

	history, ok := cfg.ChannelBySlug("history")
	if !ok {
		t.Fatal("ChannelBySlug(\"history\") returned false")
	}
	if history.YTChannelID != env["YT_CHANNEL_ID_HISTORY"] {
		t.Errorf("history.YTChannelID = %q, want the expanded %q",
			history.YTChannelID, env["YT_CHANNEL_ID_HISTORY"])
	}
	if history.GatePolicy != GatePolicyGateScriptAndFinal || history.ReservedDailySlots != 1 {
		t.Errorf("history manifest row mis-loaded: gate_policy=%q reserved=%d",
			string(history.GatePolicy), history.ReservedDailySlots)
	}
	if missing, found := cfg.ChannelBySlug("missing"); found {
		t.Errorf("ChannelBySlug(\"missing\") returned true with %+v", missing)
	}
	if tech, found := cfg.ChannelBySlug("tech-news"); !found {
		t.Fatal("ChannelBySlug(\"tech-news\") returned false")
	} else if tech.YTChannelID != "" {
		t.Errorf("unset ${YT_CHANNEL_ID_TECH_NEWS} = %q, want the empty string", tech.YTChannelID)
	}

	envUnset := validEnv()
	cfgUnset, err := LoadFrom(mapLookup(envUnset))
	if err != nil {
		t.Fatalf("LoadFrom without YT_CHANNEL_ID_HISTORY returned error: %v", err)
	}
	if ch, found := cfgUnset.ChannelBySlug("history"); !found {
		t.Fatal("ChannelBySlug(\"history\") returned false on the unset load")
	} else if ch.YTChannelID != "" {
		t.Errorf("unresolved ${YT_CHANNEL_ID_HISTORY} = %q, want the empty string", ch.YTChannelID)
	}

	payload, marshalErr := json.Marshal(cfg)
	if marshalErr != nil {
		t.Fatalf("json.Marshal(cfg) failed: %v", marshalErr)
	}
	body := string(payload)
	for _, secret := range secretPairs() {
		if strings.Contains(body, secret.Value) {
			t.Errorf("marshalled config leaked the value of %s", secret.Name)
		}
	}
	if !strings.Contains(body, "yt-cpu-queue") || !strings.Contains(body, "yt-gpu-queue") {
		t.Error("marshalled config dropped the non-secret task queue names")
	}

	broken := *cfg
	broken.ChannelsConfigPath = "   "
	if err := broken.Validate(); err == nil || !strings.Contains(err.Error(), "CHANNELS_CONFIG_PATH") {
		t.Errorf("Validate with a blank ChannelsConfigPath = %v, want a CHANNELS_CONFIG_PATH error", err)
	}
}

// TestLoadFromValidationErrors drives every environment contract violation
// through LoadFrom and asserts the joined error names the offending variable
// without ever echoing a secret value.
func TestLoadFromValidationErrors(t *testing.T) {
	cases := []struct {
		name      string
		nilLookup bool
		mutate    func(env map[string]string)
		wantSub   string
	}{
		{"nil lookup", true, nil, "non-nil LookupFunc"},
		{"temporal host without port", false, func(e map[string]string) { e["TEMPORAL_HOST"] = "temporal-frontend" }, "TEMPORAL_HOST"},
		{"temporal host port zero", false, func(e map[string]string) { e["TEMPORAL_HOST"] = "127.0.0.1:0" }, "TEMPORAL_HOST port must be a number"},
		{"temporal host port overflow", false, func(e map[string]string) { e["TEMPORAL_HOST"] = "127.0.0.1:70000" }, "TEMPORAL_HOST port must be a number"},
		{"s3 endpoint scheme", false, func(e map[string]string) { e["S3_ENDPOINT"] = "ftp://seaweedfs-s3:8333" }, "S3_ENDPOINT must use the http or https scheme"},
		{"s3 bucket too short", false, func(e map[string]string) { e["S3_BUCKET"] = "ab" }, "S3_BUCKET must be 3..63 characters"},
		{"s3 bucket invalid chars", false, func(e map[string]string) { e["S3_BUCKET"] = "YouTube_Factory" }, "S3_BUCKET must match"},
		{"s3 access key missing", false, func(e map[string]string) { delete(e, "S3_ACCESS_KEY") }, "S3_ACCESS_KEY is required"},
		{"s3 secret key missing", false, func(e map[string]string) { delete(e, "S3_SECRET_KEY") }, "S3_SECRET_KEY is required"},
		{"database url missing", false, func(e map[string]string) { delete(e, "DATABASE_URL") }, "DATABASE_URL is required"},
		{"database url scheme", false, func(e map[string]string) { e["DATABASE_URL"] = "mysql://cnpg:3306/ytf" }, "DATABASE_URL must use the postgres or postgresql scheme"},
		{"database url host", false, func(e map[string]string) { e["DATABASE_URL"] = "postgres://" }, "DATABASE_URL must include a non-empty host"},
		{"vllm url scheme", false, func(e map[string]string) { e["VLLM_URL"] = "vllm-dgx:8000" }, "VLLM_URL must use the http or https scheme"},
		{"quota timezone", false, func(e map[string]string) { e["QUOTA_TIMEZONE"] = "Mars/Olympus_Mons" }, "QUOTA_TIMEZONE"},
		{"gpu window start malformed", false, func(e map[string]string) { e["GPU_WINDOW_START_PT"] = "25:00" }, "GPU_WINDOW_START_PT"},
		{"gpu window cutoff unpadded", false, func(e map[string]string) { e["GPU_WINDOW_CUTOFF_PT"] = "5:30" }, "GPU_WINDOW_CUTOFF_PT"},
		{"gpu window hard end malformed", false, func(e map[string]string) { e["GPU_WINDOW_HARD_END_PT"] = "25:00" }, "GPU_WINDOW_HARD_END_PT"},
		{"gpu window start after cutoff", false, func(e map[string]string) {
			e["GPU_WINDOW_START_PT"] = "06:00"
			e["GPU_WINDOW_CUTOFF_PT"] = "05:30"
		}, "strictly earlier"},
		{"gpu window cutoff after hard end", false, func(e map[string]string) { e["GPU_WINDOW_CUTOFF_PT"] = "06:00" }, "must not be later than"},
		{"gpu window max shorts zero", false, func(e map[string]string) { e["GPU_WINDOW_MAX_SHORTS"] = "0" }, "GPU_WINDOW_MAX_SHORTS must be between 1 and 24"},
		{"gpu window max shorts not a number", false, func(e map[string]string) { e["GPU_WINDOW_MAX_SHORTS"] = "six" }, "GPU_WINDOW_MAX_SHORTS must be an integer"},
		{"gpu executor unknown", false, func(e map[string]string) { e["GPU_EXECUTOR"] = "nomad" }, "GPU_EXECUTOR"},
		{"ai models host dir relative", false, func(e map[string]string) { e["AI_MODELS_HOST_DIR"] = "var/lib/ai-models" }, "AI_MODELS_HOST_DIR must be a non-empty absolute path"},
		{"max concurrent activities two", false, func(e map[string]string) { e["MAX_CONCURRENT_ACTIVITIES"] = "2" }, "MAX_CONCURRENT_ACTIVITIES must be exactly 1"},
		{"pexels key omitted optional", true, func(e map[string]string) { delete(e, "PEXELS_API_KEY") }, ""},
		{"pixabay key omitted optional", true, func(e map[string]string) { delete(e, "PIXABAY_API_KEY") }, ""},
		{"both broll keys omitted optional", true, func(e map[string]string) {
			delete(e, "PEXELS_API_KEY")
			delete(e, "PIXABAY_API_KEY")
		}, ""},
		{"pexels key whitespace rejected", false, func(e map[string]string) { e["PEXELS_API_KEY"] = "   " }, "PEXELS_API_KEY must not be whitespace-only"},
		{"all telegram keys omitted optional", true, func(e map[string]string) {
			delete(e, "TELEGRAM_BOT_TOKEN")
			delete(e, "TELEGRAM_CHAT_ID")
			delete(e, "TELEGRAM_WEBHOOK_SECRET")
		}, ""},
		{"partial telegram bot token missing", false, func(e map[string]string) { delete(e, "TELEGRAM_BOT_TOKEN") }, "TELEGRAM_BOT_TOKEN is required"},
		{"partial telegram chat id missing", false, func(e map[string]string) { delete(e, "TELEGRAM_CHAT_ID") }, "TELEGRAM_CHAT_ID is required"},
		{"partial telegram webhook secret missing", false, func(e map[string]string) { delete(e, "TELEGRAM_WEBHOOK_SECRET") }, "TELEGRAM_WEBHOOK_SECRET is required"},
		{"telegram webhook secret short", false, func(e map[string]string) { e["TELEGRAM_WEBHOOK_SECRET"] = "1234567890abcde" }, "TELEGRAM_WEBHOOK_SECRET must be at least 16 characters"},
		{"youtube quota below upload cost", false, func(e map[string]string) { e["YOUTUBE_DAILY_QUOTA_LIMIT"] = "1000" }, "YOUTUBE_DAILY_QUOTA_LIMIT"},
		{"oauth key not base64", false, func(e map[string]string) { e["OAUTH_TOKEN_ENCRYPTION_KEY"] = "not-valid-base64!!" }, "OAUTH_TOKEN_ENCRYPTION_KEY must be standard base64"},
		{"oauth key sixteen bytes", false, func(e map[string]string) { e["OAUTH_TOKEN_ENCRYPTION_KEY"] = base64Key(16) }, "must decode to exactly 32 bytes"},
		{"oauth key thirty three bytes", false, func(e map[string]string) { e["OAUTH_TOKEN_ENCRYPTION_KEY"] = base64Key(33) }, "must decode to exactly 32 bytes"},
		{"dashboard base url scheme", false, func(e map[string]string) { e["DASHBOARD_BASE_URL"] = "shorts.paulojauregui.com" }, "DASHBOARD_BASE_URL must use the http or https scheme"},
		{"dashboard port zero", false, func(e map[string]string) { e["DASHBOARD_PORT"] = "0" }, "DASHBOARD_PORT must be between 1 and 65535"},
		{"dashboard port overflow", false, func(e map[string]string) { e["DASHBOARD_PORT"] = "70000" }, "DASHBOARD_PORT must be between 1 and 65535"},
		{"health port not a number", false, func(e map[string]string) { e["HEALTH_PORT"] = "healthz" }, "HEALTH_PORT must be an integer"},
		{"channels path unreadable", false, func(e map[string]string) { e["CHANNELS_CONFIG_PATH"] = "no/such/channels.yaml" }, "read channels manifest"},
		{"channels path blank", false, func(e map[string]string) { e["CHANNELS_CONFIG_PATH"] = "" }, "channels manifest path must not be empty"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := validEnv()
			if tc.mutate != nil {
				tc.mutate(env)
			}
			lookup := mapLookup(env)
			if tc.nilLookup {
				lookup = nil
			}

			cfg, err := LoadFrom(lookup)
			if err == nil {
				t.Fatalf("LoadFrom succeeded, want an error mentioning %q", tc.wantSub)
			}
			if cfg != nil {
				t.Errorf("LoadFrom returned a non-nil Config alongside an error")
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error = %q, want it to mention %q", err.Error(), tc.wantSub)
			}
			for _, secret := range secretPairs() {
				if strings.Contains(err.Error(), secret.Value) {
					t.Errorf("error leaked the value of %s", secret.Name)
				}
			}
		})
	}
}

// channelEntry is one fully valid manifest entry, indented for use inside
// channelsDoc.
const channelEntry = `  - slug: history
    niche: history
    yt_channel_id: "UC0000000000000000000000001"
    voice_preset: "orpheus:leo"
    music_genre: "orchestral_tension"
    gate_policy: "gate_script_and_final"
    script_gate_timeout_hours: 24
    final_gate_timeout_hours: 168
    timeout_action: "expire_and_archive"
    reserved_daily_slots: 1
    priority_weight: 8
    publish_cadence_hours: 6
    max_daily_uploads: 2
    enabled: true
    brand_tokens:
      font_family: "Cinzel"
      font_file: "Cinzel-Bold.ttf"
      primary_color: "#F5E6C8"
      active_word_color: "#D4AF37"
      lut_name: "archival_amber_film.cube"
      flux_style_anchor: "archival celluloid grain"
      wan_motion_profile: "slow majestic dolly-in"
      series_badge_label: "ARCHIVES"
      voice_fallback: "0.65*am_adam+0.35*bm_george"
`

// channelsDoc wraps channel entries in the manifest envelope.
//
// Post-conditions:
//   - The result parses as channelsFile; passing no entries yields an empty
//     channel list.
func channelsDoc(entries ...string) string {
	return "channels:\n" + strings.Join(entries, "")
}

// writeChannelsDoc persists doc into a per-test temporary directory.
//
// Pre-conditions:
//   - doc is the full manifest text, possibly empty or malformed.
//
// Post-conditions:
//   - The returned path is readable and is cleaned up when the test ends.
func writeChannelsDoc(t *testing.T, doc string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "channels.yaml")
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatalf("write temporary channels manifest: %v", err)
	}
	return path
}

// mustReplace rewrites old with new inside src, failing when old is absent so
// a drifted template is reported instead of silently passing.
func mustReplace(t *testing.T, src, old, new string) string {
	t.Helper()
	if !strings.Contains(src, old) {
		t.Fatalf("channel entry template does not contain %q", old)
	}
	return strings.ReplaceAll(src, old, new)
}

// dropLine removes the first line of src whose key matches key.
func dropLine(t *testing.T, src, key string) string {
	t.Helper()
	for _, line := range strings.Split(src, "\n") {
		if strings.Contains(line, key+":") {
			return strings.Replace(src, line+"\n", "", 1)
		}
	}
	t.Fatalf("channel entry template has no %q field", key)
	return ""
}

// TestLoadChannelsValidationErrors exercises the strict manifest decoder and
// the per-channel plus cross-channel contracts.
func TestLoadChannelsValidationErrors(t *testing.T) {
	cases := []struct {
		name    string
		doc     string
		wantSub string
	}{
		{"empty channel list", "channels: []\n", "at least one channel must be configured"},
		{"empty file", "", "is empty"},
		{"duplicate slug", channelsDoc(channelEntry, channelEntry), "duplicate slug"},
		{"invalid slug format", channelsDoc(mustReplace(t, channelEntry, "slug: history", `slug: "History Docs"`)), "must match ^[a-z0-9]"},
		{"invalid gate policy", channelsDoc(mustReplace(t, channelEntry, `gate_policy: "gate_script_and_final"`, `gate_policy: "ship_it"`)), "gate_policy"},
		{"invalid timeout action", channelsDoc(mustReplace(t, channelEntry, `timeout_action: "expire_and_archive"`, `timeout_action: "explode"`)), "timeout_action"},
		{"zero script gate timeout", channelsDoc(mustReplace(t, channelEntry, "script_gate_timeout_hours: 24", "script_gate_timeout_hours: 0")), "script_gate_timeout_hours must be greater than 0"},
		{"negative final gate timeout", channelsDoc(mustReplace(t, channelEntry, "final_gate_timeout_hours: 168", "final_gate_timeout_hours: -1")), "final_gate_timeout_hours must be greater than 0"},
		{"zero publish cadence", channelsDoc(mustReplace(t, channelEntry, "publish_cadence_hours: 6", "publish_cadence_hours: 0")), "publish_cadence_hours must be greater than 0"},
		{"zero max daily uploads", channelsDoc(mustReplace(t, channelEntry, "max_daily_uploads: 2", "max_daily_uploads: 0")), "max_daily_uploads must be at least 1"},
		{"priority weight below range", channelsDoc(mustReplace(t, channelEntry, "priority_weight: 8", "priority_weight: 0")), "priority_weight must be between 1 and 100"},
		{"priority weight above range", channelsDoc(mustReplace(t, channelEntry, "priority_weight: 8", "priority_weight: 101")), "priority_weight must be between 1 and 100"},
		{"invalid primary color", channelsDoc(mustReplace(t, channelEntry, `primary_color: "#F5E6C8"`, `primary_color: "#GGGGGG"`)), "brand_tokens.primary_color"},
		{"invalid active word color", channelsDoc(mustReplace(t, channelEntry, `active_word_color: "#D4AF37"`, `active_word_color: "gold"`)), "must match #RRGGBB"},
		{"invalid font file extension", channelsDoc(mustReplace(t, channelEntry, `font_file: "Cinzel-Bold.ttf"`, `font_file: "Cinzel-Bold.woff"`)), "must end in .ttf or .otf"},
		{"invalid lut extension", channelsDoc(mustReplace(t, channelEntry, `lut_name: "archival_amber_film.cube"`, `lut_name: "archival_amber_film.png"`)), "must end in .cube"},
		{"missing font family", channelsDoc(dropLine(t, channelEntry, "font_family")), "brand_tokens.font_family is required"},
		{"missing voice fallback", channelsDoc(dropLine(t, channelEntry, "voice_fallback")), "brand_tokens.voice_fallback is required"},
		{"missing series badge label", channelsDoc(dropLine(t, channelEntry, "series_badge_label")), "brand_tokens.series_badge_label is required"},
		{"reserved above max daily uploads", channelsDoc(mustReplace(t, channelEntry, "reserved_daily_slots: 1", "reserved_daily_slots: 3")), "must not exceed max_daily_uploads"},
		{"unknown yaml field", channelsDoc(channelEntry + `    unknown_field: "nope"` + "\n"), "unknown_field"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			channels, err := LoadChannels(writeChannelsDoc(t, tc.doc), mapLookup(nil))
			if err == nil {
				t.Fatalf("LoadChannels succeeded, want an error mentioning %q", tc.wantSub)
			}
			if channels != nil {
				t.Errorf("LoadChannels returned %d channels alongside an error", len(channels))
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error = %q, want it to mention %q", err.Error(), tc.wantSub)
			}
		})
	}

	t.Run("empty path", func(t *testing.T) {
		if _, err := LoadChannels("   ", mapLookup(nil)); err == nil ||
			!strings.Contains(err.Error(), "path must not be empty") {
			t.Errorf("LoadChannels(blank path) error = %v, want a path error", err)
		}
	})
	t.Run("nil lookup", func(t *testing.T) {
		if _, err := LoadChannels(writeChannelsDoc(t, channelsDoc(channelEntry)), nil); err == nil ||
			!strings.Contains(err.Error(), "non-nil LookupFunc") {
			t.Errorf("LoadChannels(nil lookup) error = %v, want a LookupFunc error", err)
		}
	})

	// The repo roster reserves 4 slots; the two budget invariants below are
	// enforced by Config.Validate rather than LoadChannels.
	reservedRoster := func(t *testing.T) *Config {
		t.Helper()
		cfg, err := LoadFrom(mapLookup(validEnv()))
		if err != nil {
			t.Fatalf("LoadFrom(valid env) returned error: %v", err)
		}
		return cfg
	}

	t.Run("reserved slots exceed daily upload allowance", func(t *testing.T) {
		cfg := reservedRoster(t)
		cfg.YouTube.DailyQuotaLimit = 3 * cfg.YouTube.UploadQuotaCost
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "exceeds the daily upload allowance") {
			t.Errorf("Validate error = %v, want the daily upload allowance violation", err)
		}
		if err != nil && strings.Contains(err.Error(), "GPU_WINDOW_MAX_SHORTS") {
			t.Errorf("Validate reported an unrelated GPU window violation: %v", err)
		}
	})

	t.Run("reserved slots exceed gpu window", func(t *testing.T) {
		cfg := reservedRoster(t)
		cfg.GPUWindow.MaxShortsPerNight = 2
		err := cfg.Validate()
		if err == nil || !strings.Contains(err.Error(), "exceeds GPU_WINDOW_MAX_SHORTS") {
			t.Errorf("Validate error = %v, want the GPU window violation", err)
		}
		if err != nil && strings.Contains(err.Error(), "daily upload allowance") {
			t.Errorf("Validate reported an unrelated quota violation: %v", err)
		}
	})
}

// TestGPUWindowTimeChecks pins the window boundaries in both Pacific seasons.
func TestGPUWindowTimeChecks(t *testing.T) {
	const zone = "America/Los_Angeles"
	window := GPUWindowConfig{
		Timezone:  zone,
		StartPT:   "00:30",
		CutoffPT:  "05:30",
		HardEndPT: "05:45",
	}

	loc, err := window.Location()
	if err != nil {
		t.Fatalf("Location() returned error: %v", err)
	}

	markers := []struct {
		clock    string
		within   bool
		canStart bool
	}{
		{"00:29", false, false},
		{"00:30", true, true},
		{"05:29", true, true},
		{"05:30", true, false},
		{"05:44", true, false},
		{"05:45", false, false},
	}

	for _, season := range []struct {
		name        string
		year        int
		month       time.Month
		day         int
		offsetHours int
	}{
		{"PST", 2026, time.January, 15, -8},
		{"PDT", 2026, time.July, 15, -7},
	} {
		for _, marker := range markers {
			name := season.name + " " + marker.clock
			t.Run(name, func(t *testing.T) {
				hour := int(marker.clock[0]-'0')*10 + int(marker.clock[1]-'0')
				minute := int(marker.clock[3]-'0')*10 + int(marker.clock[4]-'0')
				at := time.Date(season.year, season.month, season.day, hour, minute, 0, 0, loc)
				if _, offset := at.Zone(); offset != season.offsetHours*3600 {
					t.Fatalf("fixture zone offset = %d seconds, want %d", offset, season.offsetHours*3600)
				}

				within, withinErr := window.IsWithinWindow(at)
				if withinErr != nil {
					t.Fatalf("IsWithinWindow returned error: %v", withinErr)
				}
				if within != marker.within {
					t.Errorf("IsWithinWindow(%s) = %v, want %v", at.Format(time.RFC3339), within, marker.within)
				}
				utcEquivalent, utcErr := window.IsWithinWindow(at.UTC())
				if utcErr != nil {
					t.Fatalf("IsWithinWindow(UTC instant) returned error: %v", utcErr)
				}
				if utcEquivalent != within {
					t.Errorf("IsWithinWindow disagrees across zones: %v vs %v", within, utcEquivalent)
				}

				canStart, startErr := window.CanStartNewScene(at)
				if startErr != nil {
					t.Fatalf("CanStartNewScene returned error: %v", startErr)
				}
				if canStart != marker.canStart {
					t.Errorf("CanStartNewScene(%s) = %v, want %v", at.Format(time.RFC3339), canStart, marker.canStart)
				}
			})
		}
	}

	badWindow := window
	badWindow.Timezone = "Mars/Olympus_Mons"
	if within, err := badWindow.IsWithinWindow(time.Unix(0, 0)); err == nil || within {
		t.Errorf("IsWithinWindow with an invalid zone = %v, %v, want false and an error", within, err)
	}
	if canStart, err := badWindow.CanStartNewScene(time.Unix(0, 0)); err == nil || canStart {
		t.Errorf("CanStartNewScene with an invalid zone = %v, %v, want false and an error", canStart, err)
	}
	badWindow.Timezone = zone
	badWindow.StartPT = "25:00"
	if within, err := badWindow.IsWithinWindow(time.Unix(0, 0)); err == nil || within {
		t.Errorf("IsWithinWindow with a malformed marker = %v, %v, want false and an error", within, err)
	}
}

// TestLLMPauseModeAndVideoDefaultTier validates LLM_PAUSE_MODE and
// VIDEO_DEFAULT_TIER defaults, accepted values and rejection of unknown values.
func TestLLMPauseModeAndVideoDefaultTier(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		cfg, err := LoadFrom(mapLookup(validEnv()))
		if err != nil {
			t.Fatalf("LoadFrom default env error: %v", err)
		}
		if cfg.GPUWindow.LLMPauseMode != LLMPauseModeAuto {
			t.Errorf("LLMPauseMode = %q, want %q", cfg.GPUWindow.LLMPauseMode, LLMPauseModeAuto)
		}
		if cfg.GPUWindow.DefaultVideoModelTier != "" {
			t.Errorf("DefaultVideoModelTier = %q, want empty", cfg.GPUWindow.DefaultVideoModelTier)
		}
	})

	for _, mode := range []string{"", LLMPauseModeAuto, LLMPauseModeNone} {
		t.Run("pause_mode_valid_"+mode, func(t *testing.T) {
			env := validEnv()
			env["LLM_PAUSE_MODE"] = mode
			cfg, err := LoadFrom(mapLookup(env))
			if err != nil {
				t.Fatalf("LoadFrom(LLM_PAUSE_MODE=%q) error: %v", mode, err)
			}
			if cfg.GPUWindow.LLMPauseMode != mode {
				t.Errorf("LLMPauseMode = %q, want %q", cfg.GPUWindow.LLMPauseMode, mode)
			}
		})
	}

	for _, bad := range []string{"invalid", "   ", "sleep"} {
		t.Run("pause_mode_invalid_"+bad, func(t *testing.T) {
			env := validEnv()
			env["LLM_PAUSE_MODE"] = bad
			if _, err := LoadFrom(mapLookup(env)); err == nil || !strings.Contains(err.Error(), "LLM_PAUSE_MODE") {
				t.Fatalf("LoadFrom(LLM_PAUSE_MODE=%q) err = %v, want LLM_PAUSE_MODE error", bad, err)
			}
		})
	}

	for _, tier := range []string{"", VideoModelTierA14B, VideoModelTier5B, VideoModelTierStock} {
		t.Run("video_tier_valid_"+tier, func(t *testing.T) {
			env := validEnv()
			env["VIDEO_DEFAULT_TIER"] = tier
			cfg, err := LoadFrom(mapLookup(env))
			if err != nil {
				t.Fatalf("LoadFrom(VIDEO_DEFAULT_TIER=%q) error: %v", tier, err)
			}
			if cfg.GPUWindow.DefaultVideoModelTier != tier {
				t.Errorf("DefaultVideoModelTier = %q, want %q", cfg.GPUWindow.DefaultVideoModelTier, tier)
			}
		})
	}

	for _, bad := range []string{"wan2.1", "   ", "unknown"} {
		t.Run("video_tier_invalid_"+bad, func(t *testing.T) {
			env := validEnv()
			env["VIDEO_DEFAULT_TIER"] = bad
			if _, err := LoadFrom(mapLookup(env)); err == nil || !strings.Contains(err.Error(), "VIDEO_DEFAULT_TIER") {
				t.Fatalf("LoadFrom(VIDEO_DEFAULT_TIER=%q) err = %v, want VIDEO_DEFAULT_TIER error", bad, err)
			}
		})
	}
}
