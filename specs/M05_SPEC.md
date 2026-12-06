# Milestone M05 Specification: Go Repo Scaffold & Typed Config Loader

**Target Repository:** `/home/tron/workspace/youtube-factory`
**Branch:** `feat/youtube-factory-v1`
**Primary Owner:** `@spark-coder`
**Target Files:**
- `go.mod` (and `go.sum` via `go mod tidy`)
- `internal/config/config.go`
- `internal/config/config_test.go`

**Exit-Criteria Verification Command:**
```bash
gofmt -l internal/config && go vet ./internal/config/... && go test -v -race ./internal/config/...
```

---

## 1. Module & Dependency Contract (`go.mod` / `go.sum`)

- Module path: `github.com/paulojauregui/youtube-factory`
- Go toolchain directive: `go 1.27` (if `go mod init` emits a patch version, normalize with `go mod edit -go=1.27`).
- Required direct dependency: `gopkg.in/yaml.v3 v3.0.1` (available in local `GOMODCACHE`).
- Run `go mod tidy` and `go mod verify` after implementing `internal/config/config.go` and `internal/config/config_test.go` so `go.sum` is complete and verified.

---

## 2. General Engineering Invariants (`internal/config/config.go`)

1. **Embedded Timezone Data:** Must include `import _ "time/tzdata"` so IANA timezones (specifically `America/Los_Angeles`) load deterministically inside minimal or distroless containers lacking host zoneinfo files.
2. **Design by Contract (DbC):** Every exported type, constant type/group, function, and method MUST include a structured Go doc comment containing explicit `Pre-conditions:` and `Post-conditions:` sections.
3. **Zero Emojis:** No emojis in source code, comments, error messages, or tests.
4. **Secret Hygiene:** Every secret/credential field MUST carry a `json:"-"` struct tag (`S3.AccessKey`, `S3.SecretKey`, `Database.DSN`, `BRoll.PexelsAPIKey`, `BRoll.PixabayAPIKey`, `Telegram.BotToken`, `Telegram.WebhookSecret`, `YouTube.OAuthClientJSON`, `YouTube.OAuthTokensJSON`, `Security.OAuthTokenKey`). Error messages must never echo raw secret values.
5. **Formatting & Linting:** Clean under `gofmt -l internal/config` and `go vet ./internal/config/...`.

---

## 3. Types, Environment Variable Mapping & Validation Rules

### 3.1 Core Types & Enums

- `type LookupFunc func(key string) (string, bool)`
  - Function type compatible with `os.LookupEnv` for deterministic environment variable injection in tests.
- `type GatePolicy string`
  - `GatePolicyAutoRender GatePolicy = "auto_render"`
  - `GatePolicyGateScript GatePolicy = "gate_script"`
  - `GatePolicyGateScriptAndFinal GatePolicy = "gate_script_and_final"`
- `type TimeoutAction string`
  - `TimeoutActionExpireAndArchive TimeoutAction = "expire_and_archive"`
  - `TimeoutActionAutoAdvance TimeoutAction = "auto_advance"`
- `type GPUExecutorMode string`
  - `GPUExecutorDocker GPUExecutorMode = "docker"`
  - `GPUExecutorK8s GPUExecutorMode = "k8s"`

### 3.2 `Config` Struct

```go
type Config struct {
	Temporal           TemporalConfig
	S3                 S3Config
	Database           DatabaseConfig
	VLLM               VLLMConfig
	GPUWindow          GPUWindowConfig
	BRoll              BRollConfig
	Telegram           TelegramConfig
	YouTube            YouTubeConfig
	Security           SecurityConfig
	Dashboard          DashboardConfig
	ChannelsConfigPath string
	Channels           []ChannelConfig
}
```
- `ChannelsConfigPath`: env `CHANNELS_CONFIG_PATH`, default `"config/channels.yaml"`. Non-empty.

### 3.3 `TemporalConfig`

| Field | Env Var | Default | Validation |
| :--- | :--- | :--- | :--- |
| `Host` | `TEMPORAL_HOST` | `"temporal-frontend.temporal-system.svc.cluster.local:7233"` | Validated via `net.SplitHostPort`: non-empty host, numeric port in `1..65535` |
| `Namespace` | `TEMPORAL_NAMESPACE` | `"default"` | Non-empty after trim |
| `CPUQueue` | `TEMPORAL_TASK_QUEUE_CPU` | `"yt-cpu-queue"` | Non-empty after trim |
| `GPUQueue` | `TEMPORAL_TASK_QUEUE_GPU` | `"yt-gpu-queue"` | Non-empty after trim |

### 3.4 `S3Config`

| Field | Env Var | Default | Tag / Validation |
| :--- | :--- | :--- | :--- |
| `Endpoint` | `S3_ENDPOINT` | `"http://seaweedfs-s3.seaweedfs.svc.cluster.local:8333"` | Valid `http` or `https` URL with non-empty host |
| `Bucket` | `S3_BUCKET` | `"youtube-factory"` | Length `3..63`, matches `^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$` |
| `AccessKey` | `S3_ACCESS_KEY` | required | `json:"-"`, non-empty |
| `SecretKey` | `S3_SECRET_KEY` | required | `json:"-"`, non-empty |
| `Region` | `S3_REGION` | `"us-east-1"` | Non-empty |
| `UsePathStyle` | `S3_USE_PATH_STYLE` | `true` | Valid boolean (`strconv.ParseBool` when set) |

### 3.5 `DatabaseConfig`

| Field | Env Var | Default | Tag / Validation |
| :--- | :--- | :--- | :--- |
| `DSN` | `DATABASE_URL` | required | `json:"-"`, non-empty, valid URL with scheme `postgres` or `postgresql` and non-empty host |

### 3.6 `VLLMConfig`

| Field | Env Var | Default | Validation |
| :--- | :--- | :--- | :--- |
| `URL` | `VLLM_URL` | `"http://vllm-dgx.ai-infra.svc.cluster.local:8000"` | Valid `http` or `https` URL with non-empty host |
| `Model` | `VLLM_MODEL` | `"nvidia/Qwen3.8-Flash-Next-FP4-Local"` | Non-empty |

### 3.7 `GPUWindowConfig`

| Field | Env Var | Default | Validation |
| :--- | :--- | :--- | :--- |
| `Timezone` | `QUOTA_TIMEZONE` | `"America/Los_Angeles"` | Valid IANA timezone via `time.LoadLocation` |
| `StartPT` | `GPU_WINDOW_START_PT` | `"00:30"` | Strict `HH:MM` 24-hour (`00:00`..`23:59`, exact 5 chars) |
| `CutoffPT` | `GPU_WINDOW_CUTOFF_PT` | `"05:30"` | Strict `HH:MM` 24-hour |
| `HardEndPT` | `GPU_WINDOW_HARD_END_PT` | `"05:45"` | Strict `HH:MM` 24-hour |
| `MaxShortsPerNight` | `GPU_WINDOW_MAX_SHORTS` | `6` | Integer `>= 1` and `<= 24` |
| `Executor` | `GPU_EXECUTOR` | `"docker"` | `"docker"` or `"k8s"` |
| `AIModelsHostDir` | `AI_MODELS_HOST_DIR` | `"/var/lib/ai-models"` | Non-empty absolute path (`filepath.IsAbs`) |
| `VLLMBaseURL` | `VLLM_BASE_URL` | `"http://127.0.0.1:8000"` | Valid `http` or `https` URL with non-empty host |
| `VLLMServiceName` | `VLLM_SERVICE_NAME` | `"vllm-qwen38.service"` | Non-empty |
| `MaxConcurrentActivities` | `MAX_CONCURRENT_ACTIVITIES` | `1` | Must equal `1` (single-concurrency GB10 invariant) |

Ordering invariant: in minutes since midnight (`HH*60 + MM`), `startMin < cutoffMin <= hardEndMin`.

Methods on `GPUWindowConfig`:
- `(w GPUWindowConfig) Location() (*time.Location, error)`
- `(w GPUWindowConfig) IsWithinWindow(t time.Time) (bool, error)`: converts `t` to `w.Timezone` and returns `true` iff `startMin <= minuteOfDay < hardEndMin`.
- `(w GPUWindowConfig) CanStartNewScene(t time.Time) (bool, error)`: converts `t` to `w.Timezone` and returns `true` iff `startMin <= minuteOfDay < cutoffMin`.

### 3.8 `BRollConfig`

| Field | Env Var | Default | Tag / Validation |
| :--- | :--- | :--- | :--- |
| `PexelsAPIKey` | `PEXELS_API_KEY` | required | `json:"-"`, non-empty |
| `PixabayAPIKey` | `PIXABAY_API_KEY` | required | `json:"-"`, non-empty |

### 3.9 `TelegramConfig`

| Field | Env Var | Default | Tag / Validation |
| :--- | :--- | :--- | :--- |
| `BotToken` | `TELEGRAM_BOT_TOKEN` | required | `json:"-"`, non-empty |
| `ChatID` | `TELEGRAM_CHAT_ID` | required | Non-empty |
| `WebhookSecret` | `TELEGRAM_WEBHOOK_SECRET` | required | `json:"-"`, non-empty, `len >= 16` |

### 3.10 `YouTubeConfig`

| Field | Env Var | Default | Tag / Validation |
| :--- | :--- | :--- | :--- |
| `DailyQuotaLimit` | `YOUTUBE_DAILY_QUOTA_LIMIT` | `10000` | `> 0` and `>= UploadQuotaCost` |
| `UploadQuotaCost` | `YOUTUBE_UPLOAD_QUOTA_COST` | `1650` | `> 0` and `<= DailyQuotaLimit` |
| `QuotaTimezone` | `QUOTA_TIMEZONE` | `"America/Los_Angeles"` | Valid IANA timezone via `time.LoadLocation` |
| `OAuthClientJSON` | `YOUTUBE_OAUTH_CLIENT_JSON` | `""` (optional) | `json:"-"` |
| `OAuthTokensJSON` | `YOUTUBE_OAUTH_TOKENS_JSON` | `""` (optional) | `json:"-"` |

Methods on `YouTubeConfig`:
- `(y YouTubeConfig) Location() (*time.Location, error)`
- `(y YouTubeConfig) MaxDailyUploads() int`: returns `y.DailyQuotaLimit / y.UploadQuotaCost` (or `0` if `y.UploadQuotaCost <= 0`).

### 3.11 `SecurityConfig`

| Field | Env Var | Default | Tag / Validation |
| :--- | :--- | :--- | :--- |
| `OAuthTokenKey` | `OAUTH_TOKEN_ENCRYPTION_KEY` | required | `json:"-"`, standard base64-decoded via `base64.StdEncoding.DecodeString`, MUST decode to exactly `32` bytes for AES-256-GCM |

### 3.12 `DashboardConfig`

| Field | Env Var | Default | Validation |
| :--- | :--- | :--- | :--- |
| `BaseURL` | `DASHBOARD_BASE_URL` | `"https://shorts.paulojauregui.com"` | Valid `http` or `https` URL with non-empty host |
| `Port` | `DASHBOARD_PORT` | `8080` | Integer `1..65535` |
| `HealthPort` | `HEALTH_PORT` | `8081` | Integer `1..65535` |

### 3.13 `ChannelConfig` & `BrandTokens` (`config/channels.yaml`)

Must match `config/channels.yaml` 1:1 and decode strictly via `yaml.NewDecoder` with `dec.KnownFields(true)`:

```go
type channelsFile struct {
	Channels []ChannelConfig `yaml:"channels"`
}

type ChannelConfig struct {
	Slug                   string        `yaml:"slug" json:"slug"`
	Niche                  string        `yaml:"niche" json:"niche"`
	YTChannelID            string        `yaml:"yt_channel_id" json:"yt_channel_id"`
	VoicePreset            string        `yaml:"voice_preset" json:"voice_preset"`
	MusicGenre             string        `yaml:"music_genre" json:"music_genre"`
	GatePolicy             GatePolicy    `yaml:"gate_policy" json:"gate_policy"`
	ScriptGateTimeoutHours int           `yaml:"script_gate_timeout_hours" json:"script_gate_timeout_hours"`
	FinalGateTimeoutHours  int           `yaml:"final_gate_timeout_hours" json:"final_gate_timeout_hours"`
	TimeoutAction          TimeoutAction `yaml:"timeout_action" json:"timeout_action"`
	ReservedDailySlots     int           `yaml:"reserved_daily_slots" json:"reserved_daily_slots"`
	PriorityWeight         int           `yaml:"priority_weight" json:"priority_weight"`
	PublishCadenceHours    int           `yaml:"publish_cadence_hours" json:"publish_cadence_hours"`
	MaxDailyUploads        int           `yaml:"max_daily_uploads" json:"max_daily_uploads"`
	Enabled                bool          `yaml:"enabled" json:"enabled"`
	BrandTokens            BrandTokens   `yaml:"brand_tokens" json:"brand_tokens"`
}

type BrandTokens struct {
	FontFamily       string `yaml:"font_family" json:"font_family"`
	FontFile         string `yaml:"font_file" json:"font_file"`
	PrimaryColor     string `yaml:"primary_color" json:"primary_color"`
	ActiveWordColor  string `yaml:"active_word_color" json:"active_word_color"`
	LUTName          string `yaml:"lut_name" json:"lut_name"`
	FluxStyleAnchor  string `yaml:"flux_style_anchor" json:"flux_style_anchor"`
	WanMotionProfile string `yaml:"wan_motion_profile" json:"wan_motion_profile"`
	SeriesBadgeLabel string `yaml:"series_badge_label" json:"series_badge_label"`
	VoiceFallback    string `yaml:"voice_fallback" json:"voice_fallback"`
}
```

`YTChannelID` environment expansion:
- Expand `${VAR}` references using `lookup` (via `os.Expand` adapter returning `""` when `lookup` returns `false`). An empty `YTChannelID` after expansion is permitted for channels whose YouTube Brand Account ID is not yet populated.

Per-channel validation:
- `Slug`: non-empty, matches `^[a-z0-9]+(?:-[a-z0-9]+)*$`, unique across all entries.
- `Niche`: non-empty.
- `VoicePreset`: non-empty.
- `MusicGenre`: non-empty.
- `GatePolicy`: one of `auto_render`, `gate_script`, `gate_script_and_final`.
- `ScriptGateTimeoutHours`: `> 0`.
- `FinalGateTimeoutHours`: `> 0`.
- `TimeoutAction`: one of `expire_and_archive`, `auto_advance`.
- `ReservedDailySlots`: `>= 0` and `<= MaxDailyUploads`.
- `PriorityWeight`: `1..100`.
- `PublishCadenceHours`: `> 0`.
- `MaxDailyUploads`: `>= 1`.
- `BrandTokens`:
  - `FontFamily`: non-empty.
  - `FontFile`: non-empty, ends with `.ttf` or `.otf`.
  - `PrimaryColor`: valid `#RRGGBB` hex (`^#[0-9A-Fa-f]{6}$`).
  - `ActiveWordColor`: valid `#RRGGBB` hex (`^#[0-9A-Fa-f]{6}$`).
  - `LUTName`: non-empty, ends with `.cube`.
  - `FluxStyleAnchor`: non-empty.
  - `WanMotionProfile`: non-empty.
  - `SeriesBadgeLabel`: non-empty.
  - `VoiceFallback`: non-empty.

Cross-channel invariants in `Config.Validate()`:
- `len(c.Channels) > 0`.
- All `Slug` values unique.
- Sum of `ReservedDailySlots` across enabled (`Enabled == true`) channels must be `<= c.YouTube.MaxDailyUploads()` and `<= c.GPUWindow.MaxShortsPerNight`.

---

## 4. Exported Functions & Methods

1. `Load() (*Config, error)`
   - Delegates to `LoadFrom(os.LookupEnv)`.
2. `LoadFrom(lookup LookupFunc) (*Config, error)`
   - Rejects `lookup == nil`.
   - Parses all environment variables (applying defaults for optional fields and reporting parse errors for malformed integers/booleans/base64), loads `Channels` from `ChannelsConfigPath` via `LoadChannels(cfg.ChannelsConfigPath, lookup)`, and calls `cfg.Validate()`.
   - Returns `(*Config, nil)` only when parsing, channel loading, and full validation succeed.
3. `LoadChannels(path string, lookup LookupFunc) ([]ChannelConfig, error)`
   - Rejects empty `path` and `lookup == nil`.
   - Reads YAML file, decodes strictly with `yaml.NewDecoder` + `dec.KnownFields(true)`, rejects trailing YAML documents if any or empty file, expands `${VAR}` in `YTChannelID` via `lookup`, and validates the channel slice structure (non-empty, unique slugs, per-channel field contracts).
4. `(c *Config) Validate() error`
   - Rejects `c == nil`.
   - Validates every sub-config, every channel, and cross-channel invariants, aggregating all failures via `errors.Join`.
5. `(c *Config) ChannelBySlug(slug string) (ChannelConfig, bool)`
   - Looks up a channel by exact `slug` on receiver `c` (returns zero value and `false` if `c == nil` or not found).

---

## 5. Unit Test Contract (`internal/config/config_test.go`)

Required test coverage:
1. `TestLoadFromValidEnvAndRepoChannels`:
   - Loads real `../../config/channels.yaml` with valid required env vars and a valid 32-byte base64 key.
   - Verifies all 7 channels (`history`, `tech-news`, `stock-market`, `celebrity`, `politics-laws`, `science`, `true-crime`), defaults (`Temporal`, `S3`, `VLLM`, `GPUWindow`, `YouTube` quota 10000 / cost 1650 -> `MaxDailyUploads() == 6`, `Dashboard`), 32-byte decoded `OAuthTokenKey`, `${YT_CHANNEL_ID_HISTORY}` expansion when set vs `""` when unset, `ChannelBySlug` found & missing, and `json.Marshal` redacting secret fields (`json:"-"`).
2. `TestLoadFromValidationErrors`:
   - Table-driven tests covering: nil `lookup`, invalid `TEMPORAL_HOST` (missing port, port 0, port 70000), invalid `S3_ENDPOINT`, invalid `S3_BUCKET`, missing `S3_ACCESS_KEY`/`S3_SECRET_KEY`, invalid `DATABASE_URL` scheme/host, invalid `VLLM_URL`, invalid `QUOTA_TIMEZONE`, invalid `GPU_WINDOW_*` formats (`25:00`, `5:30`), inverted window (`StartPT >= CutoffPT`, `CutoffPT > HardEndPT`), invalid `GPU_WINDOW_MAX_SHORTS`, invalid `GPU_EXECUTOR`, relative `AI_MODELS_HOST_DIR`, `MAX_CONCURRENT_ACTIVITIES != 1`, missing `PEXELS_API_KEY`/`PIXABAY_API_KEY`, missing `TELEGRAM_*` or `< 16`-char `TELEGRAM_WEBHOOK_SECRET`, `YOUTUBE_DAILY_QUOTA_LIMIT < YOUTUBE_UPLOAD_QUOTA_COST`, invalid base64 `OAUTH_TOKEN_ENCRYPTION_KEY`, 16-byte or 33-byte decoded `OAUTH_TOKEN_ENCRYPTION_KEY`, invalid `DASHBOARD_BASE_URL`/`DASHBOARD_PORT`/`HEALTH_PORT`, and missing `CHANNELS_CONFIG_PATH` file.
3. `TestLoadChannelsValidationErrors`:
   - Table-driven tests using `t.TempDir()` covering: empty channels list, duplicate slugs, invalid slug format, invalid `gate_policy`, invalid `timeout_action`, non-positive timeouts/cadence/max_daily_uploads, out-of-range `priority_weight`, invalid `#RRGGBB` hex colors, invalid `font_file`/`lut_name` extensions, missing brand token fields, unknown YAML field rejected by `KnownFields(true)`, `reserved_daily_slots > max_daily_uploads`, and sum of enabled `reserved_daily_slots` exceeding `YouTube.MaxDailyUploads()` / `GPUWindow.MaxShortsPerNight`.
4. `TestGPUWindowTimeChecks`:
   - Verifies `IsWithinWindow` and `CanStartNewScene` across both PST (`UTC-8`) and PDT (`UTC-7`) around boundaries `00:29`, `00:30`, `05:29`, `05:30`, `05:44`, `05:45`.
