// Package config loads and validates the typed runtime configuration of the
// youtube-factory control plane (Temporal, SeaweedFS S3, CloudNativePG, vLLM,
// the nightly GPU window, B-Roll providers, Telegram, YouTube quota, dashboard
// and the declarative per-channel manifest).
//
// Every scalar value is sourced from the environment with a deterministic
// default, so a container can boot with a minimal environment. The per-channel
// manifest (config/channels.yaml) is decoded strictly (unknown fields are
// rejected) so a typo in a brand token fails fast at boot instead of producing
// silently mis-rendered shorts.
//
// Secret hygiene: every credential field carries a json:"-" struct tag and no
// validation error ever echoes a raw secret value, only the offending
// environment variable name.
package config

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	// Embed the IANA tzdata database so America/Los_Angeles (and every other
	// zone used for quota accounting) resolves deterministically inside
	// minimal or distroless images that ship without /usr/share/zoneinfo.
	_ "time/tzdata"

	"gopkg.in/yaml.v3"
)

// errPrefix prefixes every error emitted by this package so failures are
// attributable to the configuration layer in logs and CI output.
const errPrefix = "config"

// Environment variable names consumed by LoadFrom. Grouped here so the
// mapping documented in the package README and the 12-factor contract stay in
// one auditable place. These are pure string constants: they carry no
// pre-conditions and no post-conditions beyond their literal values.
const (
	envTemporalHost      = "TEMPORAL_HOST"
	envTemporalNamespace = "TEMPORAL_NAMESPACE"
	envTemporalCPUQueue  = "TEMPORAL_TASK_QUEUE_CPU"
	envTemporalGPUQueue  = "TEMPORAL_TASK_QUEUE_GPU"

	envS3Endpoint     = "S3_ENDPOINT"
	envS3Bucket       = "S3_BUCKET"
	envS3AccessKey    = "S3_ACCESS_KEY"
	envS3SecretKey    = "S3_SECRET_KEY"
	envS3Region       = "S3_REGION"
	envS3UsePathStyle = "S3_USE_PATH_STYLE"

	envDatabaseURL = "DATABASE_URL"

	envVLLMURL   = "VLLM_URL"
	envVLLMModel = "VLLM_MODEL"

	envGPUWindowTimezone     = "QUOTA_TIMEZONE"
	envGPUWindowStartPT      = "GPU_WINDOW_START_PT"
	envGPUWindowCutoffPT     = "GPU_WINDOW_CUTOFF_PT"
	envGPUWindowHardEndPT    = "GPU_WINDOW_HARD_END_PT"
	envGPUWindowMaxShorts    = "GPU_WINDOW_MAX_SHORTS"
	envGPUExecutor           = "GPU_EXECUTOR"
	envAIModelsHostDir       = "AI_MODELS_HOST_DIR"
	envVLLMBaseURL           = "VLLM_BASE_URL"
	envVLLMServiceName       = "VLLM_SERVICE_NAME"
	envLLMPauseMode          = "LLM_PAUSE_MODE"
	envVideoDefaultTier      = "VIDEO_DEFAULT_TIER"
	envMaxConcurrentActivits = "MAX_CONCURRENT_ACTIVITIES"

	envPexelsAPIKey  = "PEXELS_API_KEY"
	envPixabayAPIKey = "PIXABAY_API_KEY"

	envTelegramBotToken     = "TELEGRAM_BOT_TOKEN"
	envTelegramChatID       = "TELEGRAM_CHAT_ID"
	envTelegramWebhookScret = "TELEGRAM_WEBHOOK_SECRET"

	envYouTubeDailyQuotaLimit = "YOUTUBE_DAILY_QUOTA_LIMIT"
	envYouTubeUploadQuotaCost = "YOUTUBE_UPLOAD_QUOTA_COST"
	envYouTubeOAuthClientJSON = "YOUTUBE_OAUTH_CLIENT_JSON"
	envYouTubeOAuthTokensJSON = "YOUTUBE_OAUTH_TOKENS_JSON"

	envOAuthTokenKey = "OAUTH_TOKEN_ENCRYPTION_KEY"

	envDashboardBaseURL = "DASHBOARD_BASE_URL"
	envDashboardPort    = "DASHBOARD_PORT"
	envDashboardHealth  = "HEALTH_PORT"

	envChannelsConfigPath = "CHANNELS_CONFIG_PATH"
)

// Defaults applied when an optional environment variable is absent. Pure
// constants; they carry no pre-conditions or post-conditions.
const (
	defaultTemporalHost         = "temporal-frontend.temporal-system.svc.cluster.local:7233"
	defaultTemporalNamespace    = "default"
	defaultTemporalCPUQueue     = "yt-cpu-queue"
	defaultTemporalGPUQueue     = "yt-gpu-queue"
	defaultS3Endpoint           = "http://seaweedfs-s3.seaweedfs.svc.cluster.local:8333"
	defaultS3Bucket             = "youtube-factory"
	defaultS3Region             = "us-east-1"
	defaultVLLMURL              = "http://vllm-dgx.ai-infra.svc.cluster.local:8000"
	defaultVLLMModel            = "nvidia/Qwen3.8-Flash-Next-FP4-Local"
	defaultQuotaTimezone        = "America/Los_Angeles"
	defaultGPUWindowStartPT     = "00:30"
	defaultGPUWindowCutoffPT    = "05:30"
	defaultGPUWindowHardEndPT   = "05:45"
	defaultGPUWindowMaxShorts   = 6
	defaultAIModelsHostDir      = "/var/lib/ai-models"
	defaultVLLMBaseURL          = "http://127.0.0.1:8000"
	defaultVLLMServiceName      = "vllm-qwen38.service"
	defaultMaxConcurrentActivit = 1
	defaultYouTubeDailyQuota    = 10000
	defaultYouTubeUploadCost    = 1650
	defaultDashboardBaseURL     = "https://shorts.paulojauregui.com"
	defaultDashboardPort        = 8080
	defaultDashboardHealthPort  = 8081
	defaultChannelsConfigPath   = "config/channels.yaml"

	minWebhookSecretLen = 16
	oauthTokenKeyLen    = 32
	minS3BucketLen      = 3
	maxS3BucketLen      = 63
)

// Compiled shape contracts. Package-level values are read-only after init.
var (
	// s3BucketPattern enforces DNS-compliant bucket names (3..63 chars).
	s3BucketPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)
	// channelSlugPattern enforces lowercase kebab-case channel slugs.
	channelSlugPattern = regexp.MustCompile(`^[a-z0-9]+(?:-[a-z0-9]+)*$`)
	// hexColorPattern enforces the #RRGGBB brand-token colour format.
	hexColorPattern = regexp.MustCompile(`^#[0-9A-Fa-f]{6}$`)
)

// LookupFunc resolves a single environment variable, mirroring the signature
// of os.LookupEnv so tests can inject a deterministic environment without
// mutating process state.
//
// Pre-conditions:
//   - key is the exact environment variable name to resolve.
//
// Post-conditions:
//   - The second result reports whether the variable is present; the first
//     result is meaningful only when the second is true.
//   - Implementations must be safe for concurrent use and side-effect free.
type LookupFunc func(key string) (string, bool)

// GatePolicy selects the human-in-the-loop approval gates applied to a
// channel's production pipeline.
//
// Pre-conditions:
//   - A GatePolicy value must be one of the declared constants before it can
//     appear in a validated ChannelConfig.
//
// Post-conditions:
//   - Config.Validate rejects any value outside the declared set, so a
//     validated ChannelConfig always carries a policy the dashboard and
//     Temporal workflows know how to await.
type GatePolicy string

// GatePolicyAutoRender publishes without any human gate.
const GatePolicyAutoRender GatePolicy = "auto_render"

// GatePolicyGateScript awaits script approval only; the final cut auto-renders.
const GatePolicyGateScript GatePolicy = "gate_script"

// GatePolicyGateScriptAndFinal awaits both script and final-cut approval.
const GatePolicyGateScriptAndFinal GatePolicy = "gate_script_and_final"

// TimeoutAction selects the behaviour applied when a gate times out.
//
// Pre-conditions:
//   - A TimeoutAction value must be one of the declared constants before it
//     can appear in a validated ChannelConfig.
//
// Post-conditions:
//   - Config.Validate rejects any value outside the declared set, so gate
//     timers always resolve to a deterministic, auditable disposition.
type TimeoutAction string

// TimeoutActionExpireAndArchive drops the pending render and archives it.
const TimeoutActionExpireAndArchive TimeoutAction = "expire_and_archive"

// TimeoutActionAutoAdvance publishes the pending artifact when the gate expires.
const TimeoutActionAutoAdvance TimeoutAction = "auto_advance"

// GPUExecutorMode selects where ephemeral CUDA activities are scheduled.
//
// Pre-conditions:
//   - A GPUExecutorMode value must be one of the declared constants before it
//     can appear in a validated GPUWindowConfig.
//
// Post-conditions:
//   - "docker" targets the DGX Spark host daemon; "k8s" targets the k3s
//     gpu-pool namespace. No other mode survives Config.Validate.
type GPUExecutorMode string

// GPUExecutorDocker schedules CUDA activities through the host Docker daemon.
const GPUExecutorDocker GPUExecutorMode = "docker"

// GPUExecutorK8s schedules CUDA activities as k3s Jobs in the gpu-pool pool.
const GPUExecutorK8s GPUExecutorMode = "k8s"

// Config is the fully resolved, validated runtime configuration.
//
// Pre-conditions:
//   - Obtain it from Load or LoadFrom; those constructors populate every
//     field, including Channels.
//
// Post-conditions:
//   - A Config returned by Load or LoadFrom has passed Validate, so every
//     invariant documented on the sub-structs holds.
//   - Marshalling a Config with encoding/json never emits a secret value:
//     every credential field carries a json:"-" tag.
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

// TemporalConfig addresses the Temporal frontend and the task queues that
// separate CPU control-plane work from GPU media work.
//
// Pre-conditions:
//   - Populated from TEMPORAL_HOST, TEMPORAL_NAMESPACE,
//     TEMPORAL_TASK_QUEUE_CPU and TEMPORAL_TASK_QUEUE_GPU.
//
// Post-conditions:
//   - After Validate, Host is a reachable host:port pair, and Namespace,
//     CPUQueue and GPUQueue are all non-empty after trimming.
type TemporalConfig struct {
	Host      string `json:"host"`
	Namespace string `json:"namespace"`
	CPUQueue  string `json:"cpu_queue"`
	GPUQueue  string `json:"gpu_queue"`
}

// S3Config addresses the SeaweedFS S3 gateway that stores every render
// artifact.
//
// Pre-conditions:
//   - Populated from S3_ENDPOINT, S3_BUCKET, S3_ACCESS_KEY, S3_SECRET_KEY,
//     S3_REGION and S3_USE_PATH_STYLE.
//
// Post-conditions:
//   - After Validate, Endpoint is an http or https URL with a non-empty host,
//     Bucket is a DNS-compliant name, Region is non-empty and both credentials
//     are non-empty.
//   - AccessKey and SecretKey never appear in JSON output.
type S3Config struct {
	Endpoint     string `json:"endpoint"`
	Bucket       string `json:"bucket"`
	AccessKey    string `json:"-"`
	SecretKey    string `json:"-"`
	Region       string `json:"region"`
	UsePathStyle bool   `json:"use_path_style"`
}

// DatabaseConfig addresses the CloudNativePG primary used for workflow state.
//
// Pre-conditions:
//   - Populated from DATABASE_URL.
//
// Post-conditions:
//   - After Validate, DSN is a postgres or postgresql URL with a non-empty
//     host.
//   - DSN never appears in JSON output.
type DatabaseConfig struct {
	DSN string `json:"-"`
}

// VLLMConfig addresses the in-cluster vLLM inference endpoint used by the
// script and shotlist activities.
//
// Pre-conditions:
//   - Populated from VLLM_URL and VLLM_MODEL.
//
// Post-conditions:
//   - After Validate, URL is an http or https URL with a non-empty host and
//     Model is non-empty.
type VLLMConfig struct {
	URL   string `json:"url"`
	Model string `json:"model"`
}

// Supported LLM pause mode configuration values for GPUWindowConfig.LLMPauseMode.
//
// Pre-conditions: none (compile-time string constants).
// Post-conditions: LLMPauseModeAuto enables automatic pause/restore around GPU
// stages; LLMPauseModeNone disables pause/restore for co-resident vLLM hosts.
const (
	// LLMPauseModeAuto automatically pauses and restores vLLM around GPU work.
	LLMPauseModeAuto = "auto"
	// LLMPauseModeNone skips vLLM pause/restore for co-resident deployments.
	LLMPauseModeNone = "none"
)

// Supported default video model tier configuration values for
// GPUWindowConfig.DefaultVideoModelTier.
//
// Pre-conditions: none (compile-time string constants).
// Post-conditions: values match internal/workflows.VideoModelTier wire strings.
const (
	// VideoModelTierA14B selects the Wan 2.2 A14B tier.
	VideoModelTierA14B = "wan2.2-a14b"
	// VideoModelTier5B selects the Wan 2.2 TI2V 5B tier.
	VideoModelTier5B = "wan2.2-ti2v-5b"
	// VideoModelTierStock selects stock footage fallback without GPU video synthesis.
	VideoModelTierStock = "stock_fallback"
)

// GPUWindowConfig bounds the nightly DGX Spark render window in Pacific time
// and pins the single-concurrency GB10 invariant.
//
// Pre-conditions:
//   - Populated from QUOTA_TIMEZONE, GPU_WINDOW_START_PT,
//     GPU_WINDOW_CUTOFF_PT, GPU_WINDOW_HARD_END_PT, GPU_WINDOW_MAX_SHORTS,
//     GPU_EXECUTOR, AI_MODELS_HOST_DIR, VLLM_BASE_URL, VLLM_SERVICE_NAME,
//     LLM_PAUSE_MODE, VIDEO_DEFAULT_TIER and MAX_CONCURRENT_ACTIVITIES.
//
// Post-conditions:
//   - After Validate, Timezone is a loadable IANA zone, the three HH:MM marks
//     satisfy start < cutoff <= hardEnd, MaxShortsPerNight is in 1..24,
//     Executor is docker or k8s, AIModelsHostDir is an absolute path,
//     VLLMBaseURL is an http(s) URL, VLLMServiceName is non-empty,
//     LLMPauseMode is "", "auto" or "none", DefaultVideoModelTier is "" or a
//     declared VideoModelTier value, and MaxConcurrentActivities is exactly 1.
type GPUWindowConfig struct {
	Timezone                string          `json:"timezone"`
	StartPT                 string          `json:"start_pt"`
	CutoffPT                string          `json:"cutoff_pt"`
	HardEndPT               string          `json:"hard_end_pt"`
	MaxShortsPerNight       int             `json:"max_shorts_per_night"`
	Executor                GPUExecutorMode `json:"executor"`
	AIModelsHostDir         string          `json:"ai_models_host_dir"`
	VLLMBaseURL             string          `json:"vllm_base_url"`
	VLLMServiceName         string          `json:"vllm_service_name"`
	LLMPauseMode            string          `json:"llm_pause_mode,omitempty"`
	DefaultVideoModelTier   string          `json:"default_video_model_tier,omitempty"`
	MaxConcurrentActivities int             `json:"max_concurrent_activities"`
}

// BRollConfig holds the stock-footage provider credentials.
//
// Pre-conditions:
//   - Populated from PEXELS_API_KEY and PIXABAY_API_KEY.
//
// Post-conditions:
//   - After Validate both keys are non-empty and never appear in JSON output.
type BRollConfig struct {
	PexelsAPIKey  string `json:"-"`
	PixabayAPIKey string `json:"-"`
}

// TelegramConfig holds the approval-gate bot credentials.
//
// Pre-conditions:
//   - Populated from TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID and
//     TELEGRAM_WEBHOOK_SECRET.
//
// Post-conditions:
//   - After Validate BotToken, ChatID and WebhookSecret are non-empty,
//     WebhookSecret is at least 16 bytes long, and neither BotToken nor
//     WebhookSecret ever appears in JSON output.
type TelegramConfig struct {
	BotToken      string `json:"-"`
	ChatID        string `json:"chat_id"`
	WebhookSecret string `json:"-"`
}

// YouTubeConfig bounds daily upload quota using the channel's Pacific-day
// accounting zone.
//
// Pre-conditions:
//   - Populated from YOUTUBE_DAILY_QUOTA_LIMIT, YOUTUBE_UPLOAD_QUOTA_COST,
//     QUOTA_TIMEZONE and the optional OAuth JSON blobs.
//
// Post-conditions:
//   - After Validate DailyQuotaLimit and UploadQuotaCost are both positive
//     with UploadQuotaCost <= DailyQuotaLimit, and QuotaTimezone is a
//     loadable IANA zone.
//   - The OAuth blobs never appear in JSON output.
type YouTubeConfig struct {
	DailyQuotaLimit int    `json:"daily_quota_limit"`
	UploadQuotaCost int    `json:"upload_quota_cost"`
	QuotaTimezone   string `json:"quota_timezone"`
	OAuthClientJSON string `json:"-"`
	OAuthTokensJSON string `json:"-"`
}

// SecurityConfig holds server-side secrets used to encrypt stored OAuth
// tokens for AES-256-GCM.
//
// Pre-conditions:
//   - Populated from OAUTH_TOKEN_ENCRYPTION_KEY.
//
// Post-conditions:
//   - After Validate OAuthTokenKey is standard base64 decoding to exactly 32
//     bytes and never appears in JSON output.
type SecurityConfig struct {
	OAuthTokenKey string `json:"-"`
}

// DashboardConfig configures the approval dashboard listeners.
//
// Pre-conditions:
//   - Populated from DASHBOARD_BASE_URL, DASHBOARD_PORT and HEALTH_PORT.
//
// Post-conditions:
//   - After Validate BaseURL is an http or https URL with a non-empty host
//     and both ports are in 1..65535.
type DashboardConfig struct {
	BaseURL    string `json:"base_url"`
	Port       int    `json:"port"`
	HealthPort int    `json:"health_port"`
}

// channelsFile is the on-disk envelope of the declarative channel manifest.
// Unexported: it carries no public contract, and KnownFields(true) makes any
// stray key a decode-time failure.
type channelsFile struct {
	Channels []ChannelConfig `yaml:"channels"`
}

// ChannelConfig is one row of config/channels.yaml, mapping 1:1 onto the
// CNPG channels table plus the brand_tokens JSONB payload.
//
// Pre-conditions:
//   - Populated by LoadChannels from a strictly decoded YAML document;
//     YTChannelID has already been env-expanded with the caller LookupFunc.
//
// Post-conditions:
//   - After validation Slug is a unique kebab-case identifier, the gate and
//     timeout enums are members of their declared sets, every timeout,
//     cadence and upload bound is positive, ReservedDailySlots is in
//     0..MaxDailyUploads, PriorityWeight is in 1..100 and every brand token
//     is populated with the expected file extension or colour format.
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

// BrandTokens is the locked visual identity of a channel: typography, colour,
// LUT, generative anchors and the Kokoro-82M CPU voice fallback.
//
// Pre-conditions:
//   - Populated from the brand_tokens mapping of a channel entry.
//
// Post-conditions:
//   - After validation FontFamily, FluxStyleAnchor, WanMotionProfile,
//     SeriesBadgeLabel and VoiceFallback are non-empty; FontFile ends in .ttf
//     or .otf; LUTName ends in .cube; PrimaryColor and ActiveWordColor match
//     the #RRGGBB hex format.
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

// Load returns the process configuration sourced from the real environment.
//
// Pre-conditions:
//   - The process environment carries every required variable documented on
//     the Config sub-structs, and CHANNELS_CONFIG_PATH (default
//     "config/channels.yaml") resolves, relative to the process working
//     directory, to a readable channel manifest.
//
// Post-conditions:
//   - On success the returned Config is non-nil, fully defaulted and has
//     passed Config.Validate, and the error is nil.
//   - On failure the returned Config is nil and the error aggregates every
//     violated contract, naming offending environment variables but never
//     their secret values.
func Load() (*Config, error) {
	return LoadFrom(os.LookupEnv)
}

// LoadFrom builds a Config from an injected environment source. It is the
// single place where defaults are applied and where parse failures for
// integers, booleans and base64 payloads are turned into contract violations.
//
// Pre-conditions:
//   - lookup must not be nil.
//   - Every variable documented on the Config sub-structs may be present; an
//     absent optional variable receives its documented default, while a
//     present-but-blank string is honoured as an explicit (usually invalid)
//     value. Blank integers and booleans are treated as absent.
//
// Post-conditions:
//   - Returns a non-nil Config and nil error only when every value parsed, the
//     channel manifest at ChannelsConfigPath loaded via LoadChannels, and the
//     whole graph passed Config.Validate.
//   - Otherwise it returns a nil Config and a joined error listing each
//     violated contract; secret values are never echoed.
func LoadFrom(lookup LookupFunc) (*Config, error) {
	if lookup == nil {
		return nil, cfgErrf("LoadFrom requires a non-nil LookupFunc")
	}

	var parseErrs []error

	cfg := &Config{}

	cfg.Temporal = TemporalConfig{
		Host:      lookupString(lookup, envTemporalHost, defaultTemporalHost),
		Namespace: lookupString(lookup, envTemporalNamespace, defaultTemporalNamespace),
		CPUQueue:  lookupString(lookup, envTemporalCPUQueue, defaultTemporalCPUQueue),
		GPUQueue:  lookupString(lookup, envTemporalGPUQueue, defaultTemporalGPUQueue),
	}

	usePathStyle, err := lookupBool(lookup, envS3UsePathStyle, true)
	if err != nil {
		parseErrs = append(parseErrs, err)
	}
	cfg.S3 = S3Config{
		Endpoint:     lookupString(lookup, envS3Endpoint, defaultS3Endpoint),
		Bucket:       lookupString(lookup, envS3Bucket, defaultS3Bucket),
		AccessKey:    lookupString(lookup, envS3AccessKey, ""),
		SecretKey:    lookupString(lookup, envS3SecretKey, ""),
		Region:       lookupString(lookup, envS3Region, defaultS3Region),
		UsePathStyle: usePathStyle,
	}

	cfg.Database = DatabaseConfig{DSN: lookupString(lookup, envDatabaseURL, "")}

	cfg.VLLM = VLLMConfig{
		URL:   lookupString(lookup, envVLLMURL, defaultVLLMURL),
		Model: lookupString(lookup, envVLLMModel, defaultVLLMModel),
	}

	executor := GPUExecutorMode(lookupString(lookup, envGPUExecutor, string(GPUExecutorDocker)))
	maxShorts, err := lookupInt(lookup, envGPUWindowMaxShorts, defaultGPUWindowMaxShorts)
	if err != nil {
		parseErrs = append(parseErrs, err)
	}
	concurrent, err := lookupInt(lookup, envMaxConcurrentActivits, defaultMaxConcurrentActivit)
	if err != nil {
		parseErrs = append(parseErrs, err)
	}
	cfg.GPUWindow = GPUWindowConfig{
		Timezone:                lookupString(lookup, envGPUWindowTimezone, defaultQuotaTimezone),
		StartPT:                 lookupString(lookup, envGPUWindowStartPT, defaultGPUWindowStartPT),
		CutoffPT:                lookupString(lookup, envGPUWindowCutoffPT, defaultGPUWindowCutoffPT),
		HardEndPT:               lookupString(lookup, envGPUWindowHardEndPT, defaultGPUWindowHardEndPT),
		MaxShortsPerNight:       maxShorts,
		Executor:                executor,
		AIModelsHostDir:         lookupString(lookup, envAIModelsHostDir, defaultAIModelsHostDir),
		VLLMBaseURL:             lookupString(lookup, envVLLMBaseURL, defaultVLLMBaseURL),
		VLLMServiceName:         lookupString(lookup, envVLLMServiceName, defaultVLLMServiceName),
		LLMPauseMode:            lookupString(lookup, envLLMPauseMode, LLMPauseModeAuto),
		DefaultVideoModelTier:   lookupString(lookup, envVideoDefaultTier, ""),
		MaxConcurrentActivities: concurrent,
	}

	cfg.BRoll = BRollConfig{
		PexelsAPIKey:  lookupString(lookup, envPexelsAPIKey, ""),
		PixabayAPIKey: lookupString(lookup, envPixabayAPIKey, ""),
	}

	cfg.Telegram = TelegramConfig{
		BotToken:      lookupString(lookup, envTelegramBotToken, ""),
		ChatID:        lookupString(lookup, envTelegramChatID, ""),
		WebhookSecret: lookupString(lookup, envTelegramWebhookScret, ""),
	}

	quotaLimit, err := lookupInt(lookup, envYouTubeDailyQuotaLimit, defaultYouTubeDailyQuota)
	if err != nil {
		parseErrs = append(parseErrs, err)
	}
	uploadCost, err := lookupInt(lookup, envYouTubeUploadQuotaCost, defaultYouTubeUploadCost)
	if err != nil {
		parseErrs = append(parseErrs, err)
	}
	cfg.YouTube = YouTubeConfig{
		DailyQuotaLimit: quotaLimit,
		UploadQuotaCost: uploadCost,
		QuotaTimezone:   lookupString(lookup, envGPUWindowTimezone, defaultQuotaTimezone),
		OAuthClientJSON: lookupString(lookup, envYouTubeOAuthClientJSON, ""),
		OAuthTokensJSON: lookupString(lookup, envYouTubeOAuthTokensJSON, ""),
	}

	// Decoding here only reports malformed base64 as a parse failure; the
	// 32-byte AES-256-GCM length invariant is enforced by Validate so the
	// raw value is never echoed.
	tokenKey := lookupString(lookup, envOAuthTokenKey, "")
	if tokenKey != "" {
		if _, decErr := base64.StdEncoding.DecodeString(tokenKey); decErr != nil {
			parseErrs = append(parseErrs, cfgErrf("%s must be standard base64 (AES-256-GCM key)", envOAuthTokenKey))
		}
	}
	cfg.Security = SecurityConfig{OAuthTokenKey: tokenKey}

	port, err := lookupInt(lookup, envDashboardPort, defaultDashboardPort)
	if err != nil {
		parseErrs = append(parseErrs, err)
	}
	healthPort, err := lookupInt(lookup, envDashboardHealth, defaultDashboardHealthPort)
	if err != nil {
		parseErrs = append(parseErrs, err)
	}
	cfg.Dashboard = DashboardConfig{
		BaseURL:    lookupString(lookup, envDashboardBaseURL, defaultDashboardBaseURL),
		Port:       port,
		HealthPort: healthPort,
	}

	cfg.ChannelsConfigPath = lookupString(lookup, envChannelsConfigPath, defaultChannelsConfigPath)

	if len(parseErrs) > 0 {
		return nil, errors.Join(parseErrs...)
	}

	channels, loadErr := LoadChannels(cfg.ChannelsConfigPath, lookup)
	if loadErr != nil {
		return nil, loadErr
	}
	cfg.Channels = channels

	if valErr := cfg.Validate(); valErr != nil {
		return nil, valErr
	}
	return cfg, nil
}

// LoadChannels reads, strictly decodes and validates the declarative channel
// manifest at path.
//
// Pre-conditions:
//   - path must not be empty (nor blank after trimming) and must name a
//     readable file.
//   - lookup must not be nil; it resolves ${VAR} references inside
//     yt_channel_id.
//
// Post-conditions:
//   - The file is decoded with yaml.KnownFields(true): any unknown key, any
//     trailing YAML document and any empty file is rejected.
//   - On success the returned slice is non-empty, each YTChannelID has been
//     env-expanded (unresolved references collapse to the empty string), and
//     every per-channel contract holds; the error is nil.
//   - On success the returned slice is a copy that never aliases the decoder
//     buffer, and the caller LookupFunc is not retained.
func LoadChannels(path string, lookup LookupFunc) ([]ChannelConfig, error) {
	if strings.TrimSpace(path) == "" {
		return nil, cfgErrf("channels manifest path must not be empty")
	}
	if lookup == nil {
		return nil, cfgErrf("LoadChannels requires a non-nil LookupFunc")
	}

	raw, readErr := os.ReadFile(path)
	if readErr != nil {
		return nil, cfgErrf("read channels manifest %q: %v", path, readErr)
	}

	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)

	var file channelsFile
	if decErr := dec.Decode(&file); decErr != nil {
		if errors.Is(decErr, io.EOF) {
			return nil, cfgErrf("channels manifest %q is empty", path)
		}
		return nil, cfgErrf("decode channels manifest %q: %v", path, decErr)
	}

	var trailing channelsFile
	if decErr := dec.Decode(&trailing); !errors.Is(decErr, io.EOF) {
		if decErr == nil {
			return nil, cfgErrf("channels manifest %q contains more than one YAML document", path)
		}
		return nil, cfgErrf("decode channels manifest %q: %v", path, decErr)
	}

	channels := make([]ChannelConfig, len(file.Channels))
	copy(channels, file.Channels)
	for i := range channels {
		channels[i].YTChannelID = expandEnv(channels[i].YTChannelID, lookup)
	}

	if errs := validateChannels(channels, cfgErrf("channels manifest %q", path).Error()); len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return channels, nil
}

// Validate enforces every cross-field and cross-channel invariant of the
// configuration graph, aggregating all failures with errors.Join so one boot
// attempt reports the full remediation list.
//
// Pre-conditions:
//   - c must not be nil.
//   - c must be fully populated; a zero-valued Config legitimately fails.
//
// Post-conditions:
//   - Returns nil only when every sub-config, every channel and every
//     cross-channel invariant holds.
//   - Otherwise the returned error wraps each individual violation, and no
//     secret value is ever included.
func (c *Config) Validate() error {
	if c == nil {
		return cfgErrf("Validate requires a non-nil *Config")
	}

	errs := []error{
		c.Temporal.validate(),
		c.S3.validate(),
		c.Database.validate(),
		c.VLLM.validate(),
		c.GPUWindow.validate(),
		c.BRoll.validate(),
		c.Telegram.validate(),
		c.YouTube.validate(),
		c.Security.validate(),
		c.Dashboard.validate(),
	}

	if strings.TrimSpace(c.ChannelsConfigPath) == "" {
		errs = append(errs, cfgErrf("%s must not be empty", envChannelsConfigPath))
	}

	errs = append(errs, validateChannels(c.Channels, cfgErrf("channels").Error())...)
	errs = append(errs, c.validateCrossChannelInvariants()...)

	return errors.Join(errs...)
}

// ChannelBySlug returns the channel registered under the exact slug.
//
// Pre-conditions:
//   - slug is compared verbatim against ChannelConfig.Slug; callers pass the
//     slug as stored in the manifest.
//
// Post-conditions:
//   - Returns the matching channel and true when exactly one channel carries
//     that slug (validation guarantees at most one).
//   - Returns the zero ChannelConfig and false when the receiver is nil, the
//     slice is empty, or no channel matches. The receiver is never mutated.
func (c *Config) ChannelBySlug(slug string) (ChannelConfig, bool) {
	if c == nil {
		return ChannelConfig{}, false
	}
	for _, ch := range c.Channels {
		if ch.Slug == slug {
			return ch, true
		}
	}
	return ChannelConfig{}, false
}

// Location resolves the window's IANA location using the embedded tzdata
// database.
//
// Pre-conditions:
//   - w.Timezone is an IANA zone name ("" and "Local" are honoured by
//     time.LoadLocation semantics).
//
// Post-conditions:
//   - On success the returned location is non-nil and the error is nil.
//   - On failure the returned location is nil and the error names
//     GPU_WINDOW's timezone contract.
func (w GPUWindowConfig) Location() (*time.Location, error) {
	loc, err := loadLocation(w.Timezone, envGPUWindowTimezone)
	if err != nil {
		return nil, err
	}
	return loc, nil
}

// IsWithinWindow reports whether t falls inside the inclusive-start,
// exclusive-end nightly render window.
//
// Pre-conditions:
//   - t is a valid instant; wall-clock interpretation happens in w.Timezone,
//     so the absolute zone of t is irrelevant.
//
// Post-conditions:
//   - Returns true if and only if the minute of day in w.Timezone satisfies
//     start <= minute < hardEnd, using HH*60+MM minute arithmetic.
//   - A malformed Timezone or HH:MM marker yields false plus the describing
//     error; the receiver is never mutated.
func (w GPUWindowConfig) IsWithinWindow(t time.Time) (bool, error) {
	loc, startMin, hardEndMin, err := w.windowBounds()
	if err != nil {
		return false, err
	}
	m := minuteOfDay(t.In(loc))
	return m >= startMin && m < hardEndMin, nil
}

// CanStartNewScene reports whether a new scene may begin at t, i.e. whether t
// precedes the scene-start cutoff while remaining inside the window.
//
// Pre-conditions:
//   - t is a valid instant; wall-clock interpretation happens in w.Timezone.
//
// Post-conditions:
//   - Returns true if and only if the minute of day in w.Timezone satisfies
//     start <= minute < cutoff, so any scene started here can finish before
//     the hard end given the validated start < cutoff <= hardEnd ordering.
//   - A malformed Timezone or HH:MM marker yields false plus the describing
//     error; the receiver is never mutated.
func (w GPUWindowConfig) CanStartNewScene(t time.Time) (bool, error) {
	loc, startMin, cutoffMin, err := w.sceneBounds()
	if err != nil {
		return false, err
	}
	m := minuteOfDay(t.In(loc))
	return m >= startMin && m < cutoffMin, nil
}

// Location resolves the quota accounting zone for YouTube daily quota resets.
//
// Pre-conditions:
//   - y.QuotaTimezone is an IANA zone name.
//
// Post-conditions:
//   - On success the returned location is non-nil and the error is nil.
//   - On failure the returned location is nil and the error names
//     QUOTA_TIMEZONE.
func (y YouTubeConfig) Location() (*time.Location, error) {
	loc, err := loadLocation(y.QuotaTimezone, envGPUWindowTimezone)
	if err != nil {
		return nil, err
	}
	return loc, nil
}

// MaxDailyUploads returns the number of uploads the daily quota permits.
//
// Pre-conditions:
//   - Intended for a validated YouTubeConfig; the guard below makes any
//     receiver safe to call.
//
// Post-conditions:
//   - Returns y.DailyQuotaLimit / y.UploadQuotaCost truncated toward zero when
//     UploadQuotaCost > 0, and 0 otherwise, so the method never panics on a
//     zero-cost configuration.
//   - The receiver is never mutated.
func (y YouTubeConfig) MaxDailyUploads() int {
	if y.UploadQuotaCost <= 0 {
		return 0
	}
	return y.DailyQuotaLimit / y.UploadQuotaCost
}

// validate checks the Temporal contract. Unexported: no public contract;
// returns nil or a single describing error.
func (t TemporalConfig) validate() error {
	var errs []error
	errs = append(errs, validateHostPort(t.Host, envTemporalHost))
	errs = append(errs, requireTrimmed(t.Namespace, envTemporalNamespace))
	errs = append(errs, requireTrimmed(t.CPUQueue, envTemporalCPUQueue))
	errs = append(errs, requireTrimmed(t.GPUQueue, envTemporalGPUQueue))
	return errors.Join(errs...)
}

// validate checks the SeaweedFS S3 contract.
func (s S3Config) validate() error {
	var errs []error
	errs = append(errs, validateServiceURL(s.Endpoint, envS3Endpoint))
	if len(s.Bucket) < minS3BucketLen || len(s.Bucket) > maxS3BucketLen {
		errs = append(errs, cfgErrf("%s must be %d..%d characters long", envS3Bucket, minS3BucketLen, maxS3BucketLen))
	} else if !s3BucketPattern.MatchString(s.Bucket) {
		errs = append(errs, cfgErrf("%s must match %s (lowercase letters, digits, dots and hyphens, starting and ending alphanumeric)", envS3Bucket, s3BucketPattern.String()))
	}
	errs = append(errs, requireNonEmpty(s.AccessKey, envS3AccessKey))
	errs = append(errs, requireNonEmpty(s.SecretKey, envS3SecretKey))
	errs = append(errs, requireTrimmed(s.Region, envS3Region))
	return errors.Join(errs...)
}

// validate checks the CloudNativePG contract. The DSN is a secret, so only the
// variable name is reported.
func (d DatabaseConfig) validate() error {
	if strings.TrimSpace(d.DSN) == "" {
		return cfgErrf("%s is required", envDatabaseURL)
	}
	parsed, err := url.Parse(d.DSN)
	if err != nil {
		return cfgErrf("%s is not a valid URL", envDatabaseURL)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "postgres" && scheme != "postgresql" {
		return cfgErrf("%s must use the postgres or postgresql scheme", envDatabaseURL)
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return cfgErrf("%s must include a non-empty host", envDatabaseURL)
	}
	return nil
}

// validate checks the vLLM contract.
func (v VLLMConfig) validate() error {
	var errs []error
	errs = append(errs, validateServiceURL(v.URL, envVLLMURL))
	errs = append(errs, requireTrimmed(v.Model, envVLLMModel))
	return errors.Join(errs...)
}

// validate checks the nightly GPU window contract, including the ordering
// invariant start < cutoff <= hardEnd and the single-concurrency invariant.
func (w GPUWindowConfig) validate() error {
	var errs []error

	if _, err := loadLocation(w.Timezone, envGPUWindowTimezone); err != nil {
		errs = append(errs, err)
	}

	startMin, err := parseMinuteOfDay(w.StartPT, envGPUWindowStartPT)
	if err != nil {
		errs = append(errs, err)
	}
	cutoffMin, err := parseMinuteOfDay(w.CutoffPT, envGPUWindowCutoffPT)
	if err != nil {
		errs = append(errs, err)
	}
	hardEndMin, err := parseMinuteOfDay(w.HardEndPT, envGPUWindowHardEndPT)
	if err != nil {
		errs = append(errs, err)
	}
	if err == nil {
		if startMin >= cutoffMin {
			errs = append(errs, cfgErrf("%s must be strictly earlier than %s", envGPUWindowStartPT, envGPUWindowCutoffPT))
		}
		if cutoffMin > hardEndMin {
			errs = append(errs, cfgErrf("%s must not be later than %s", envGPUWindowCutoffPT, envGPUWindowHardEndPT))
		}
	}

	if w.MaxShortsPerNight < 1 || w.MaxShortsPerNight > 24 {
		errs = append(errs, cfgErrf("%s must be between 1 and 24, got %d", envGPUWindowMaxShorts, w.MaxShortsPerNight))
	}
	if w.Executor != GPUExecutorDocker && w.Executor != GPUExecutorK8s {
		errs = append(errs, cfgErrf("%s must be %q or %q, got %q", envGPUExecutor, GPUExecutorDocker, GPUExecutorK8s, string(w.Executor)))
	}
	if strings.TrimSpace(w.AIModelsHostDir) == "" || !filepath.IsAbs(w.AIModelsHostDir) {
		errs = append(errs, cfgErrf("%s must be a non-empty absolute path", envAIModelsHostDir))
	}
	errs = append(errs, validateServiceURL(w.VLLMBaseURL, envVLLMBaseURL))
	errs = append(errs, requireTrimmed(w.VLLMServiceName, envVLLMServiceName))
	switch w.LLMPauseMode {
	case "", LLMPauseModeAuto, LLMPauseModeNone:
	default:
		errs = append(errs, cfgErrf("%s must be %q or %q, got %q", envLLMPauseMode, LLMPauseModeAuto, LLMPauseModeNone, w.LLMPauseMode))
	}
	switch w.DefaultVideoModelTier {
	case "", VideoModelTierA14B, VideoModelTier5B, VideoModelTierStock:
	default:
		errs = append(errs, cfgErrf("%s must be one of %q, %q, %q, got %q",
			envVideoDefaultTier, VideoModelTierA14B, VideoModelTier5B, VideoModelTierStock, w.DefaultVideoModelTier))
	}
	if w.MaxConcurrentActivities != 1 {
		errs = append(errs, cfgErrf("%s must be exactly 1 (single-concurrency GB10 invariant), got %d", envMaxConcurrentActivits, w.MaxConcurrentActivities))
	}

	return errors.Join(errs...)
}

// Enabled reports whether at least one external stock B-roll provider key is configured.
//
// Pre-conditions: none.
// Post-conditions: returns true iff PexelsAPIKey or PixabayAPIKey is non-blank.
func (b BRollConfig) Enabled() bool {
	return strings.TrimSpace(b.PexelsAPIKey) != "" || strings.TrimSpace(b.PixabayAPIKey) != ""
}

// validate checks the optional B-Roll credential contract without echoing values.
// Zero, one, or both stock provider keys may be configured; whitespace-only values
// and control characters are rejected.
func (b BRollConfig) validate() error {
	var errs []error
	if b.PexelsAPIKey != "" && strings.TrimSpace(b.PexelsAPIKey) == "" {
		errs = append(errs, cfgErrf("%s must not be whitespace-only", envPexelsAPIKey))
	} else if strings.ContainsAny(b.PexelsAPIKey, "\r\n\x00") {
		errs = append(errs, cfgErrf("%s must not contain CR, LF or NUL", envPexelsAPIKey))
	}
	if b.PixabayAPIKey != "" && strings.TrimSpace(b.PixabayAPIKey) == "" {
		errs = append(errs, cfgErrf("%s must not be whitespace-only", envPixabayAPIKey))
	} else if strings.ContainsAny(b.PixabayAPIKey, "\r\n\x00") {
		errs = append(errs, cfgErrf("%s must not contain CR, LF or NUL", envPixabayAPIKey))
	}
	return errors.Join(errs...)
}

// Enabled reports whether Telegram review notifications and webhooks are configured.
//
// Pre-conditions: none.
// Post-conditions: returns true iff BotToken or ChatID is non-blank.
func (t TelegramConfig) Enabled() bool {
	return strings.TrimSpace(t.BotToken) != "" || strings.TrimSpace(t.ChatID) != ""
}

// validate checks the optional Telegram gate contract without echoing values.
// When BotToken and ChatID are both empty, Telegram integration is cleanly disabled
// (Dashboard-Only mode); if WebhookSecret is provided anyway, its minimum length
// is still enforced. When either BotToken or ChatID is set, all three Telegram
// fields are required so partial configurations fail fast.
func (t TelegramConfig) validate() error {
	var errs []error
	if t.BotToken != "" && strings.TrimSpace(t.BotToken) == "" {
		errs = append(errs, cfgErrf("%s must not be whitespace-only", envTelegramBotToken))
	}
	if t.ChatID != "" && strings.TrimSpace(t.ChatID) == "" {
		errs = append(errs, cfgErrf("%s must not be whitespace-only", envTelegramChatID))
	}
	if t.WebhookSecret != "" && strings.TrimSpace(t.WebhookSecret) == "" {
		errs = append(errs, cfgErrf("%s must not be whitespace-only", envTelegramWebhookScret))
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}

	if !t.Enabled() {
		if strings.TrimSpace(t.WebhookSecret) != "" && len(t.WebhookSecret) < minWebhookSecretLen {
			return cfgErrf("%s must be at least %d characters (got %d)", envTelegramWebhookScret, minWebhookSecretLen, len(t.WebhookSecret))
		}
		return nil
	}

	errs = append(errs, requireNonEmpty(t.BotToken, envTelegramBotToken))
	errs = append(errs, requireTrimmed(t.ChatID, envTelegramChatID))
	if strings.TrimSpace(t.WebhookSecret) == "" {
		errs = append(errs, cfgErrf("%s is required", envTelegramWebhookScret))
	} else if len(t.WebhookSecret) < minWebhookSecretLen {
		errs = append(errs, cfgErrf("%s must be at least %d characters (got %d)", envTelegramWebhookScret, minWebhookSecretLen, len(t.WebhookSecret)))
	}
	return errors.Join(errs...)
}

// validate checks the YouTube quota contract.
func (y YouTubeConfig) validate() error {
	var errs []error
	if y.DailyQuotaLimit <= 0 {
		errs = append(errs, cfgErrf("%s must be greater than 0, got %d", envYouTubeDailyQuotaLimit, y.DailyQuotaLimit))
	}
	if y.UploadQuotaCost <= 0 {
		errs = append(errs, cfgErrf("%s must be greater than 0, got %d", envYouTubeUploadQuotaCost, y.UploadQuotaCost))
	}
	if y.DailyQuotaLimit > 0 && y.UploadQuotaCost > 0 && y.DailyQuotaLimit < y.UploadQuotaCost {
		errs = append(errs, cfgErrf("%s (%d) must be greater than or equal to %s (%d)",
			envYouTubeDailyQuotaLimit, y.DailyQuotaLimit, envYouTubeUploadQuotaCost, y.UploadQuotaCost))
	}
	if _, err := loadLocation(y.QuotaTimezone, envGPUWindowTimezone); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// validate checks the AES-256-GCM key contract. The key material itself is a
// secret and is never echoed.
func (s SecurityConfig) validate() error {
	if strings.TrimSpace(s.OAuthTokenKey) == "" {
		return cfgErrf("%s is required", envOAuthTokenKey)
	}
	decoded, err := base64.StdEncoding.DecodeString(s.OAuthTokenKey)
	if err != nil {
		return cfgErrf("%s must be standard base64 (AES-256-GCM key)", envOAuthTokenKey)
	}
	if len(decoded) != oauthTokenKeyLen {
		return cfgErrf("%s must decode to exactly %d bytes for AES-256-GCM, got %d", envOAuthTokenKey, oauthTokenKeyLen, len(decoded))
	}
	return nil
}

// validate checks the dashboard listener contract.
func (d DashboardConfig) validate() error {
	var errs []error
	errs = append(errs, validateServiceURL(d.BaseURL, envDashboardBaseURL))
	errs = append(errs, validatePort(d.Port, envDashboardPort))
	errs = append(errs, validatePort(d.HealthPort, envDashboardHealth))
	return errors.Join(errs...)
}

// validateCrossChannelInvariants enforces the invariants that only make sense
// across the whole channel roster.
func (c *Config) validateCrossChannelInvariants() []error {
	var errs []error

	if len(c.Channels) == 0 {
		errs = append(errs, cfgErrf("channels: at least one channel must be configured"))
	}

	seen := make(map[string]int, len(c.Channels))
	reserved := 0
	for i, ch := range c.Channels {
		slug := strings.TrimSpace(ch.Slug)
		if slug == "" {
			continue
		}
		if first, dup := seen[slug]; dup {
			errs = append(errs, cfgErrf("channels[%d]: duplicate slug %q (first seen at channels[%d])", i, slug, first))
		} else {
			seen[slug] = i
		}
		if ch.Enabled {
			reserved += ch.ReservedDailySlots
		}
	}

	if maxUploads := c.YouTube.MaxDailyUploads(); reserved > maxUploads {
		errs = append(errs, cfgErrf("channels: sum of enabled reserved_daily_slots (%d) exceeds the daily upload allowance %d implied by %s/%s",
			reserved, maxUploads, envYouTubeDailyQuotaLimit, envYouTubeUploadQuotaCost))
	}
	if reserved > c.GPUWindow.MaxShortsPerNight {
		errs = append(errs, cfgErrf("channels: sum of enabled reserved_daily_slots (%d) exceeds %s (%d)",
			reserved, envGPUWindowMaxShorts, c.GPUWindow.MaxShortsPerNight))
	}

	return errs
}

// validateChannels enforces the roster and per-channel contracts, reporting
// every violation with the caller-supplied message prefix.
func validateChannels(channels []ChannelConfig, prefix string) []error {
	var errs []error
	if len(channels) == 0 {
		return []error{fmt.Errorf("%s: at least one channel must be configured", prefix)}
	}

	seen := make(map[string]int, len(channels))
	for i, ch := range channels {
		errs = append(errs, validateChannel(ch, i, prefix, seen)...)
	}
	return errs
}

// validateChannel enforces the contract of a single channel entry. seen is
// mutated to remember the first index of each slug so duplicates are reported
// against both occurrences.
func validateChannel(ch ChannelConfig, index int, prefix string, seen map[string]int) []error {
	label := fmt.Sprintf("%s: channels[%d]", prefix, index)
	var errs []error

	slug := strings.TrimSpace(ch.Slug)
	switch {
	case slug == "":
		errs = append(errs, fmt.Errorf("%s: slug is required", label))
	case !channelSlugPattern.MatchString(slug):
		errs = append(errs, fmt.Errorf("%s: slug %q must match %s", label, ch.Slug, channelSlugPattern.String()))
	default:
		if first, dup := seen[slug]; dup {
			errs = append(errs, fmt.Errorf("%s: duplicate slug %q (first seen at channels[%d])", label, slug, first))
		} else {
			seen[slug] = index
		}
	}

	for _, req := range []struct {
		value string
		name  string
	}{
		{ch.Niche, "niche"},
		{ch.VoicePreset, "voice_preset"},
		{ch.MusicGenre, "music_genre"},
	} {
		if strings.TrimSpace(req.value) == "" {
			errs = append(errs, fmt.Errorf("%s: %s is required", label, req.name))
		}
	}

	switch ch.GatePolicy {
	case GatePolicyAutoRender, GatePolicyGateScript, GatePolicyGateScriptAndFinal:
	default:
		errs = append(errs, fmt.Errorf("%s: gate_policy %q must be one of %q, %q, %q",
			label, string(ch.GatePolicy), GatePolicyAutoRender, GatePolicyGateScript, GatePolicyGateScriptAndFinal))
	}

	switch ch.TimeoutAction {
	case TimeoutActionExpireAndArchive, TimeoutActionAutoAdvance:
	default:
		errs = append(errs, fmt.Errorf("%s: timeout_action %q must be one of %q, %q",
			label, string(ch.TimeoutAction), TimeoutActionExpireAndArchive, TimeoutActionAutoAdvance))
	}

	if ch.ScriptGateTimeoutHours <= 0 {
		errs = append(errs, fmt.Errorf("%s: script_gate_timeout_hours must be greater than 0, got %d", label, ch.ScriptGateTimeoutHours))
	}
	if ch.FinalGateTimeoutHours <= 0 {
		errs = append(errs, fmt.Errorf("%s: final_gate_timeout_hours must be greater than 0, got %d", label, ch.FinalGateTimeoutHours))
	}
	if ch.PublishCadenceHours <= 0 {
		errs = append(errs, fmt.Errorf("%s: publish_cadence_hours must be greater than 0, got %d", label, ch.PublishCadenceHours))
	}
	if ch.MaxDailyUploads < 1 {
		errs = append(errs, fmt.Errorf("%s: max_daily_uploads must be at least 1, got %d", label, ch.MaxDailyUploads))
	}
	if ch.ReservedDailySlots < 0 {
		errs = append(errs, fmt.Errorf("%s: reserved_daily_slots must not be negative, got %d", label, ch.ReservedDailySlots))
	} else if ch.ReservedDailySlots > ch.MaxDailyUploads {
		errs = append(errs, fmt.Errorf("%s: reserved_daily_slots (%d) must not exceed max_daily_uploads (%d)",
			label, ch.ReservedDailySlots, ch.MaxDailyUploads))
	}
	if ch.PriorityWeight < 1 || ch.PriorityWeight > 100 {
		errs = append(errs, fmt.Errorf("%s: priority_weight must be between 1 and 100, got %d", label, ch.PriorityWeight))
	}

	errs = append(errs, validateBrandTokens(ch.BrandTokens, label)...)
	return errs
}

// validateBrandTokens enforces the locked visual identity contract of a
// channel.
func validateBrandTokens(b BrandTokens, label string) []error {
	var errs []error

	for _, req := range []struct {
		value string
		name  string
	}{
		{b.FontFamily, "brand_tokens.font_family"},
		{b.FontFile, "brand_tokens.font_file"},
		{b.PrimaryColor, "brand_tokens.primary_color"},
		{b.ActiveWordColor, "brand_tokens.active_word_color"},
		{b.LUTName, "brand_tokens.lut_name"},
		{b.FluxStyleAnchor, "brand_tokens.flux_style_anchor"},
		{b.WanMotionProfile, "brand_tokens.wan_motion_profile"},
		{b.SeriesBadgeLabel, "brand_tokens.series_badge_label"},
		{b.VoiceFallback, "brand_tokens.voice_fallback"},
	} {
		if strings.TrimSpace(req.value) == "" {
			errs = append(errs, fmt.Errorf("%s: %s is required", label, req.name))
		}
	}

	if font := strings.TrimSpace(b.FontFile); font != "" {
		ext := strings.ToLower(filepath.Ext(font))
		if ext != ".ttf" && ext != ".otf" {
			errs = append(errs, fmt.Errorf("%s: brand_tokens.font_file %q must end in .ttf or .otf", label, font))
		}
	}
	if lut := strings.TrimSpace(b.LUTName); lut != "" && !strings.EqualFold(filepath.Ext(lut), ".cube") {
		errs = append(errs, fmt.Errorf("%s: brand_tokens.lut_name %q must end in .cube", label, lut))
	}
	for _, colour := range []struct {
		value string
		name  string
	}{
		{b.PrimaryColor, "brand_tokens.primary_color"},
		{b.ActiveWordColor, "brand_tokens.active_word_color"},
	} {
		if v := strings.TrimSpace(colour.value); v != "" && !hexColorPattern.MatchString(v) {
			errs = append(errs, fmt.Errorf("%s: %s %q must match #RRGGBB", label, colour.name, v))
		}
	}

	return errs
}

// lookupString returns the environment value for key, or def when key is
// absent. A present-but-blank value is returned verbatim so required fields
// fail closed.
func lookupString(lookup LookupFunc, key, def string) string {
	if v, ok := lookup(key); ok {
		return v
	}
	return def
}

// lookupInt parses an integer environment value; absent or blank keys receive
// def, malformed values yield a parse error naming the variable only.
func lookupInt(lookup LookupFunc, key string, def int) (int, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def, nil
	}
	v, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return def, cfgErrf("%s must be an integer, got %q", key, strings.TrimSpace(raw))
	}
	return v, nil
}

// lookupBool parses a boolean environment value with strconv.ParseBool
// semantics; absent or blank keys receive def.
func lookupBool(lookup LookupFunc, key string, def bool) (bool, error) {
	raw, ok := lookup(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return def, nil
	}
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return def, cfgErrf("%s must be a boolean, got %q", key, strings.TrimSpace(raw))
	}
	return v, nil
}

// expandEnv expands $VAR and ${VAR} references using lookup, collapsing
// unresolved references to the empty string.
func expandEnv(value string, lookup LookupFunc) string {
	if value == "" || !strings.Contains(value, "$") {
		return value
	}
	return os.Expand(value, func(name string) string {
		if v, ok := lookup(name); ok {
			return v
		}
		return ""
	})
}

// loadLocation resolves an IANA zone name against the embedded tzdata.
func loadLocation(name, envName string) (*time.Location, error) {
	if strings.TrimSpace(name) == "" {
		return nil, cfgErrf("%s must be a non-empty IANA timezone name", envName)
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, cfgErrf("%s %q is not a valid IANA timezone", envName, name)
	}
	return loc, nil
}

// parseMinuteOfDay converts a strict HH:MM 24-hour marker into minutes since
// local midnight.
func parseMinuteOfDay(value, envName string) (int, error) {
	if len(value) != 5 || value[2] != ':' {
		return 0, cfgErrf("%s must be a strict HH:MM 24-hour marker, got %q", envName, value)
	}
	hour, errHour := strconv.Atoi(value[0:2])
	minute, errMinute := strconv.Atoi(value[3:5])
	if errHour != nil || errMinute != nil || hour < 0 || hour > 23 || minute < 0 || minute > 59 {
		return 0, cfgErrf("%s must be a strict HH:MM 24-hour marker between 00:00 and 23:59, got %q", envName, value)
	}
	return hour*60 + minute, nil
}

// minuteOfDay returns the minute index within the local day of t.
func minuteOfDay(t time.Time) int {
	return t.Hour()*60 + t.Minute()
}

// windowBounds resolves the location plus the start and hard-end minute marks.
func (w GPUWindowConfig) windowBounds() (*time.Location, int, int, error) {
	loc, err := w.Location()
	if err != nil {
		return nil, 0, 0, err
	}
	startMin, err := parseMinuteOfDay(w.StartPT, envGPUWindowStartPT)
	if err != nil {
		return nil, 0, 0, err
	}
	hardEndMin, err := parseMinuteOfDay(w.HardEndPT, envGPUWindowHardEndPT)
	if err != nil {
		return nil, 0, 0, err
	}
	return loc, startMin, hardEndMin, nil
}

// sceneBounds resolves the location plus the start and cutoff minute marks.
func (w GPUWindowConfig) sceneBounds() (*time.Location, int, int, error) {
	loc, err := w.Location()
	if err != nil {
		return nil, 0, 0, err
	}
	startMin, err := parseMinuteOfDay(w.StartPT, envGPUWindowStartPT)
	if err != nil {
		return nil, 0, 0, err
	}
	cutoffMin, err := parseMinuteOfDay(w.CutoffPT, envGPUWindowCutoffPT)
	if err != nil {
		return nil, 0, 0, err
	}
	return loc, startMin, cutoffMin, nil
}

// validateHostPort enforces the host:port shape of a gRPC endpoint.
func validateHostPort(value, envName string) error {
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		return cfgErrf("%s must be of the form host:port", envName)
	}
	if strings.TrimSpace(host) == "" {
		return cfgErrf("%s must include a non-empty host", envName)
	}
	parsed, convErr := strconv.Atoi(port)
	if convErr != nil || parsed < 1 || parsed > 65535 {
		return cfgErrf("%s port must be a number between 1 and 65535", envName)
	}
	return nil
}

// validateServiceURL enforces an http or https URL with a non-empty host.
func validateServiceURL(value, envName string) error {
	if strings.TrimSpace(value) == "" {
		return cfgErrf("%s is required", envName)
	}
	parsed, err := url.Parse(value)
	if err != nil {
		return cfgErrf("%s is not a valid URL", envName)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return cfgErrf("%s must use the http or https scheme", envName)
	}
	if strings.TrimSpace(parsed.Host) == "" {
		return cfgErrf("%s must include a non-empty host", envName)
	}
	return nil
}

// validatePort enforces the 1..65535 listener range.
func validatePort(port int, envName string) error {
	if port < 1 || port > 65535 {
		return cfgErrf("%s must be between 1 and 65535, got %d", envName, port)
	}
	return nil
}

// requireNonEmpty enforces presence of a required value, typically a secret,
// without ever echoing the value itself.
func requireNonEmpty(value, envName string) error {
	if value == "" {
		return cfgErrf("%s is required", envName)
	}
	return nil
}

// requireTrimmed enforces presence of a value that may not be blank.
func requireTrimmed(value, envName string) error {
	if strings.TrimSpace(value) == "" {
		return cfgErrf("%s is required", envName)
	}
	return nil
}

// cfgErrf builds a package-prefixed configuration error.
func cfgErrf(format string, args ...any) error {
	return fmt.Errorf(errPrefix+": "+format, args...)
}
