# 0001. Temporal Control-Plane & Overnight GPU Execution Separation

* **Status**: Accepted
* **Date**: 2026-12-05
* **Scope**: Orchestration (Temporal 1.32.1), Object Storage (SeaweedFS S3 4.22), Relational State (CloudNativePG 18), DGX Spark (GB10) GPU Execution Portability

---

## 1. Context & First-Principles Resource Contention

Autonomous multi-channel YouTube Shorts generation across 7 distinct niches (`history`, `tech-news`, `stock-market`, `celebrity`, `politics-laws`, `science`, `true-crime`) produces 14-21 candidate Shorts per day against a strict YouTube Data API daily quota of `6` uploads/day (`1,650` units/upload against `10,000` units/day anchored to `America/Los_Angeles` midnight PT). Naive single-node pipelines or scheduled cron jobs fail in homelab operations when three incompatible resource classes contend for the same hardware:

1. **24/7 Durable Control Plane & Human Triage (`mainframe`, K3s `v1.36.5+k3s1`, `amd64`):** Continuous RSS/REST topic discovery, structured LLM script generation, Pexels/Pixabay B-roll prefetching, deterministic FFmpeg 8.0.1 compositing (`~4.43s`/Short), authenticated HTTP `206 Partial Content` media streaming (`shorts.paulojauregui.com`), multi-day human approval gates, and PT-boundary quota dispatch.
2. **Interactive Daytime LLM Inference (`happy:8000`, DGX Spark GB10 `sm_121a`, `arm64`, 128 GiB UMA, `06:00-00:30 PT`):** `vllm-qwen38` serving `nvidia/Qwen3.8-Flash-Next-FP4-Local` (`~45.3 tok/s`, `~24 GiB` weights) shared concurrently by `@spark-coder`, `langfuse`, `mealie`, and daytime Shorts script synthesis. Heavy daytime video diffusion would evict KV caches, trigger OOMs, or starve interactive cloud-to-local coding sessions.
3. **Exclusive Overnight GPU Media Rendering (`happy`, `00:30-05:45 PT`):** Heavy generative media models (`Orpheus-3B`/`Qwen3-TTS-1.7B` at `4.6-6.8 GiB`, `FLUX.2 [klein] 4B` at `~13.0 GiB`, 2-pass `WhisperX` at `~3.8 GiB`, and `Wan2.2-A14B` per-scene I2V peaking at `48-65 GiB`) running in ephemeral single-concurrency (`MaxConcurrentActivityExecutionSize: 1`) CUDA 13.0 containers (`Ubuntu 24.04` + `Python 3.12`) to guarantee 100% GB10 unified memory reclamation on process exit without PyTorch allocator fragmentation.

---

## 2. Core Platform Architecture: Temporal 1.32.1 + SeaweedFS S3 4.22 + CloudNativePG 18

```mermaid
flowchart TB
    subgraph Mainframe["mainframe (192.168.13.100 - K3s Control & Compute, amd64)"]
        Temp["Temporal Server (1.32.1)<br/>Cluster: temporal-frontend:7233<br/>Internal LB: 192.168.13.161:7233"]
        CNPG["CloudNativePG 18 (youtube-factory-db)<br/>channels, channel_oauth_tokens, topics,<br/>runs, review_decisions, quota_ledger, video_metrics"]
        S3["SeaweedFS S3 (4.22)<br/>Cluster: seaweedfs-s3:8333<br/>Internal LB: 192.168.13.162:8333"]
        VLLMSvc["Service/vllm-dgx (ai-infra:8000)<br/>Opt 1: Tailscale ExternalName<br/>Opt 2: ClusterIP -> Deployment"]
        CPUW["Go CPU Worker (yt-cpu-queue)<br/>Discovery, Script, B-Roll, FFmpeg, YouTube"]
        Dash["Go Review Dashboard (:8080)<br/>shorts.paulojauregui.com<br/>HTTP 206 S3 Proxy + SSE + Signals"]
    end

    subgraph Happy["happy (DGX Spark GB10 - 128 GiB UMA, arm64)"]
        VLLM["vLLM (:8000)<br/>Qwen3.8-Flash-Next-FP4-Local<br/>Daytime SLA: 06:00-00:30 PT"]
        GPUW["Go GPU Worker (yt-gpu-queue)<br/>MaxConcurrent=1 | Window: 00:30-05:45 PT"]
        Models["NVMe Read-Only Cache: /var/lib/ai-models<br/>(UID 10001:10001, HF_HOME=/models, :ro)"]
        C1["ml/tts: Orpheus-3B / Qwen3-TTS-1.7B"]
        C2["ml/image: FLUX.2 [klein] 4B + Pillow Scrim"]
        C3["ml/video: Wan2.2-A14B (per-scene I2V)"]
        C4["ml/aligner: 2-Pass WhisperX (WER + wav2vec2)"]
    end

    CPUW <-->|"gRPC :7233"| Temp
    GPUW <-->|"gRPC :7233 over wg0 / LAN"| Temp
    CPUW <-->|"S3 API"| S3
    GPUW <-->|"S3 API over wg0 / LAN"| S3
    Dash <-->|"HTTP 206 Range Proxy"| S3
    CPUW <--> CNPG
    Dash <--> CNPG
    Dash -->|"Temporal Signals + Queries"| Temp
    CPUW -->|"OpenAI API"| VLLMSvc
    VLLMSvc -.->|"Tailscale / ClusterIP"| VLLM
    GPUW -->|"Opt 1: /sleep L2 -> systemctl stop<br/>Opt 2: Scale vllm-qwen38=0"| VLLM
    GPUW -->|"Opt 1: docker run (--shm-size=16g)<br/>Opt 2: K8s batch/v1 Job (backoffLimit=0)"| C1 & C2 & C3 & C4
    Models -.->|":ro"| C1 & C2 & C3 & C4
```

### 2.1 Temporal 1.32.1 (`temporal-system`)

* **Task-Queue Separation:** `yt-cpu-queue` runs on `mainframe` (`amd64` Deployment `cpu-worker`) for all network, LLM-client, FFmpeg, notification, and YouTube upload activities. `yt-gpu-queue` runs strictly with `MaxConcurrentActivityExecutionSize: 1` on `happy` (`arm64`) for exclusive GB10 CUDA workloads.
* **Three Cooperating Workflows:**
  1. `ProduceShortWorkflow` (idempotency ID `short-<channel_slug>-<YYYYMMDD>-<topic_hash[:12]>`): manages end-to-end Short lifecycle across discovery, scripting, B-roll prefetch, Stage 4A PreProd, optional script gate, Stage 4B overnight video rendering, FFmpeg compositing, optional final gate, and quota-aware upload dispatch.
  2. `GPUWindowBatchWorkflow` (scheduled daily `00:30 America/Los_Angeles`): coordinates batch-level `PauseLLM`, dispatches `ReadyForVideoWindowSignal` sequentially across queued Shorts and pending scene regenerations, enforces the `05:45 PT` cutoff, and guarantees `RestoreLLM` in `defer workflow.NewDisconnectedContext`.
  3. `UploadDispatcherWorkflow` (scheduled daily `00:05 America/Los_Angeles`): queries `QUOTA_DEFERRED` runs ordered by Deficit Round-Robin channel fairness (`reserved_daily_slots`, `priority_weight`) plus operator `priority_rank`, and emits `DispatchQuotaSlotSignal` spaced by `publish_cadence_hours`.
* **External Reachability (Option 1):** `temporal-frontend-lb` exposes `temporal-frontend:7233` on Cilium L2 VIP `192.168.13.161:7233` over `wg0`/LAN so the standalone GPU worker on `happy` polls `yt-gpu-queue` without joining K3s.

### 2.2 SeaweedFS S3 4.22 (`seaweedfs`)

* **Artifact Bus (`s3://youtube-factory`):** Stores all large binary and JSON payloads under `runs/<workflow_id>/` (`stages/<stage>_<attempt>_{spec,result}.json`, `script_v1.json`, `narration_v1.wav`, `word_timings.json`, `subtitles_v1.ass`, `stock_candidates/scene_XX_{1,2,3}.mp4`, `keyframes/scene_XX_vN.png`, `clips/scene_XX_vN.mp4`, `thumbnail_v1.png`, `contact_sheet_v1.png`, `audio_envelope.json`, `final_v1.mp4`). Temporal event payloads carry S3 keys and SHA-256 digests only.
* **Credential Scoping & Proxy:** Dedicated `youtube-factory` identity in `seaweedfs-s3-config` (`Read`/`Write`/`List`/`Tagging` scoped to `youtube-factory/*`) exposed internally at `192.168.13.162:8333` (`seaweedfs-s3-lb`). Browser previews never hit S3 directly; `cmd/dashboard` streams objects via an authenticated same-origin HTTP `206 Partial Content` proxy (`/api/runs/{wf_id}/media/{path...}`).

### 2.3 CloudNativePG 18 (`youtube-factory-db`)

* **Image & Bootstrap:** `ghcr.io/cloudnative-pg/postgresql:18-system-trixie` on `openebs-hostpath` NVMe storage (`10Gi`), bootstrapped as `youtube_factory` via `youtube-factory-db-credentials` (`cnpg.io/reload: "true"`), with `postInitApplicationSQL` issuing explicit `ALTER TABLE ... OWNER TO youtube_factory;` and automatic daily off-host GFS backup discovery via `CronJob/cnpg-cluster-backup`.
* **Schema & Security Guarantees:**
  * `channels` and `brand_tokens` (`JSONB`): declarative mirror of `config/channels.yaml` synced at PostSync by `cmd/schedule-sync`.
  * `channel_oauth_tokens`: stores per-channel Google OAuth2 credentials (`BYTEA` ciphertext + `nonce`) encrypted with AES-256-GCM (`OAUTH_TOKEN_ENCRYPTION_KEY`), eliminating read-only Kubernetes `Secret` `EROFS` token-refresh failures across 7 Brand Accounts.
  * `topics`, `runs` (including `gate_version`, `active_scene_versions`, `render_provenance`, `degraded_reason`, `priority_rank`, `quota_deferred_until`), `review_decisions` (structured `reason_code` taxonomy), `quota_ledger` (`usage_date_pt DATE PRIMARY KEY` anchored to `America/Los_Angeles`), and `video_metrics`.

---

## 3. Mental Model, Alternatives & Portability Seam (`internal/gpuexec.Runner`)

### 3.1 Considered Alternatives

| Alternative | Mechanism | Verdict |
| :--- | :--- | :--- |
| Ad-hoc SSH / Cron Scripts on `happy` | Stateless cron triggers invoking Python scripts directly | **Rejected:** No multi-day gate persistence, high risk of leaving `vllm-qwen38` dead after crash, no scene-level idempotency or heartbeat telemetry. |
| **Option 1: `DockerRunner` (`GPU_EXECUTOR=docker`)** | Existing `mainframe` Temporal + standalone Go `gpu-worker` systemd service on `happy` driving ephemeral `docker run --gpus all` containers | **Adopted (Primary):** Zero changes to `mainframe` K3s topology or Cilium/KubeVirt placement while proving the full pipeline immediately. |
| **Option 2: `K8sJobRunner` (`GPU_EXECUTOR=k8s`)** | Join `happy` as a tainted ARM64 K3s worker (`gpu=gb10:NoSchedule`) and execute `batch/v1` `Job` workloads via Kubernetes API | **Adopted (Migration Target):** Cleanly enabled behind the `internal/gpuexec.Runner` interface after Option 1 is proven and `k8s-gitops` node-pinning prerequisites are merged. |

### 3.2 `internal/gpuexec.Runner` Interface Contract

Every GPU stage (`StageTTS`, `StageImage`, `StageVideo`, `StageAligner`) executes behind a narrow Go interface so `workflows` and `cmd/gpu-worker` remain agnostic to whether `happy` runs standalone Docker or K3s Pods:

```go
type StageKind string // "tts" | "image" | "video" | "aligner"

type PauseMode string // "sleep_l2" | "systemd_stop" | "k8s_scale_zero" | "already_paused"

// Pre-conditions: SpecS3Key and ResultS3Key reside in S3Bucket with zero secrets;
// TimeoutSeconds > 0 and ShmSizeGiB >= 16 for PyTorch/diffusers stages.
type StageSpec struct {
    RunID          string
    Stage          StageKind
    SceneNumber    int
    Image          string
    SpecS3Key      string
    ResultS3Key    string
    ShmSizeGiB     int
    TimeoutSeconds int
}

// Post-conditions: ExitCode == 0 iff outputs and ResultS3Key are committed to S3;
// OOMKilled == true whenever ExitCode == 75 or runtime reported OOMKilled (137).
type StageResult struct {
    ExitCode        int
    OOMKilled       bool
    DurationSeconds float64
    PeakMemoryGiB   float64
    ModelUsed       string
    OutputKeys      map[string]string
}

type Runner interface {
    ReconcileOrphans(ctx context.Context) error
    PauseLLM(ctx context.Context) (PauseMode, error)
    RunStage(ctx context.Context, spec StageSpec, heartbeat func(detail string)) (StageResult, error)
    RestoreLLM(ctx context.Context, mode PauseMode) error
}
```

### 3.3 ML Container I/O, Heartbeat & Exit Code Contract

To prevent secret leakage in `docker inspect` / Pod manifests and avoid `ARG_MAX` limits, every Python container (`ml/{tts,image,video,aligner}`) implements one uniform contract:

1. **S3-Backed Spec & Credential Isolation:** Go writes `runs/<wf_id>/stages/<stage>_<attempt>_spec.json` to S3. The container receives only `STAGE_SPEC_S3_KEY`, `STAGE_RESULT_S3_KEY`, `S3_ENDPOINT`, `S3_BUCKET`, and `HF_HOME=/models` (`HF_HUB_OFFLINE=1`). `S3_ACCESS_KEY` and `S3_SECRET_KEY` are passed exclusively via a `0600` tmpfs `--env-file` (Option 1) or K8s `Secret` `envFrom` (Option 2).
2. **Structured Stdout Progress:** Containers flush single-line JSON progress records to stdout every `<= 15s` (`{"type":"progress","stage":"video","scene":3,"step":14,"total_steps":30,"mem_gib":54.8,"elapsed_sec":142.1}`); `Runner.RunStage` forwards Temporal heartbeats every `30s` inside `HeartbeatTimeout: 90s`.
3. **Atomic `stage_result.json` & Standardized Exit Codes:**

| Exit Code | Meaning | Workflow Handling |
| :--- | :--- | :--- |
| `0` | Success; all outputs + SHA-256 `stage_result.json` committed | Proceed to next activity / scene |
| `2` or `65` (`EX_DATAERR`) | Invalid `StageSpec`, corrupt input, or malformed prompt | `temporal.NewNonRetryableApplicationError` |
| `75` (`EX_TEMPFAIL`) or `137` (`OOMKilled`) | Caught `torch.cuda.OutOfMemoryError` or kernel OOM kill | Non-retryable on current tier; downgrade `Wan2.2-A14B` -> `Wan2.2-TI2V-5B` -> Pexels/Pixabay stock B-roll and set `degraded_reason` |
| `69` (`EX_UNAVAILABLE`) | Transient S3 / network / lock fault | Retryable with exponential backoff (`MaximumAttempts: 3`) |

### 3.4 Option 1 (`DockerRunner`) vs. Option 2 (`K8sJobRunner`)

| Capability | Option 1: `DockerRunner` (`GPU_EXECUTOR=docker`) | Option 2: `K8sJobRunner` (`GPU_EXECUTOR=k8s`) |
| :--- | :--- | :--- |
| **Worker Hosting** | `youtube-factory-gpu-worker.service` on `happy` (`ytgpu` user, `RuntimeDirectory=youtube-factory`, `MAX_CONCURRENT_ACTIVITIES=1`) | K8s Deployment `10-gpu-dispatcher` with least-privilege RBAC (`youtube-factory` Jobs/Pods + `ai-infra` `deployments/scale` on `vllm-qwen38`) |
| **`ReconcileOrphans`** | Sweeps `docker rm -f` on `label=app=youtube-factory-ml`; reads `/run/youtube-factory/gpu-lock.json` and restores `vllm-qwen38` after mid-batch crash | Lists/deletes stale `batch/v1` `Job` objects in `youtube-factory` matching `app=youtube-factory-ml` and reconciles `vllm-qwen38` replicas |
| **`PauseLLM`** | Probes `POST http://127.0.0.1:8000/sleep?level=2` (`< 2.0s`); if unsupported, executes `sudo -n /usr/bin/systemctl stop vllm-qwen38.service`, waits for `MemAvailable >= 80 GiB`, and writes `/run/youtube-factory/gpu-lock.json` | **Critical Scheduler Invariant:** K8s `nvidia.com/gpu: 1` never frees while a Pod is `Running`, so `/sleep?level=2` is prohibited. Scales `Deployment/vllm-qwen38` to `replicas: 0` and waits for `Running == 0 && Terminating == 0` (`<= 90s`; ArgoCD `ignoreDifferences` on `/spec/replicas`) |
| **`RunStage`** | `docker run --rm --gpus all --user 10001:10001 --shm-size=16g --ulimit memlock=-1 --ulimit stack=67108864 --env-file /run/youtube-factory/s3.env -v /var/lib/ai-models:/models:ro --tmpfs /tmp:rw,size=8g`; `docker rm -f` on `ctx.Done()` | Creates `batch/v1` `Job` (`backoffLimit: 0`, `ttlSecondsAfterFinished: 600`, `activeDeadlineSeconds`, `nodeSelector: {kubernetes.io/hostname: happy}`, toleration `gpu=gb10:NoSchedule`, `runAsUser: 10001`, `nvidia.com/gpu: 1`, `hostPath` `/var/lib/ai-models :ro`, `emptyDir Memory 16Gi` `/dev/shm`) |
| **`RestoreLLM`** | Calls `/wake_up` or `sudo -n /usr/bin/systemctl start vllm-qwen38.service`, polls `GET /v1/models` == HTTP 200 (`<= 120s`), deletes `gpu-lock.json` | Scales `Deployment/vllm-qwen38` to `replicas: 1` and polls `http://vllm-dgx.ai-infra.svc.cluster.local:8000/v1/models` == HTTP 200 (`<= 150s`) |
| **Cluster Prerequisites** | Internal LBs (`192.168.13.161:7233`, `192.168.13.162:8333`) + `wg0` firewall allowance | Pin Cilium L2 & KubeVirt `virt-handler` to `mainframe`, Cilium `MTU: 1370` over `wg0`, `nvidia-device-plugin-gb10`, `ExternalName -> ClusterIP` cutover for `Service/vllm-dgx` |

---

## 4. Stage 4A / Stage 4B Split & Quality-First Gate Economy

Splitting Stage 4 across a human-vetted boundary eliminates wasted overnight `Wan2.2-A14B` GPU compute (`35-48m`/Short) on weak hooks, mispronounced names, or off-brand keyframes:

### 4.1 Stage 4A: `PreProd` (`~70s` Total, Daytime-Safe)

1. `SynthesizeNarrationActivity` (`StartToClose: 180s`, `Heartbeat: 30s`): `Orpheus-3B` / `Qwen3-TTS-1.7B` (sentence-chunked `<= 250` chars, `24 kHz` mono PCM WAV) or `Kokoro-82M` INT8 ONNX CPU fallback (`7.58s` on `mainframe`).
2. `AlignSubtitlesActivity` (`StartToClose: 120s`): 2-pass `WhisperX` (Pass 1 `faster-whisper large-v3-turbo` WER QA + Pass 2 `whisperx.align` `WAV2VEC2_ASR_LARGE_LV60K_960H` forced alignment using `ffmpeg` + `soundfile` `16 kHz` mono `float32` numpy arrays with zero PyAV and zero `pyannote`), guaranteeing exact lexical accuracy on tickers/statutes/proper nouns (`+-10-15 ms` CTC boundaries). Emits `word_timings.json`, `wer_report.json`, and safe-zone `subtitles_v1.ass` (`PlayResX: 1080`, `PlayResY: 1920`, `Alignment=2`, `MarginL=180`, `MarginR=180`, `MarginV=480`, `<= 2` lines, `<= 16` chars/line).
3. `GenerateKeyframesActivity` (`StartToClose: 300s`, `Heartbeat: 30s`): `FLUX.2 [klein] 4B` generates `1080x1920` per-scene keyframes using `brand_tokens.flux_style_anchor`, plus `thumbnail_v1.png` composited via Pillow with a mandatory RGBA dark gradient scrim (`y: 860 -> 1560`, `alpha 0.0 -> 0.86`) and `<= 3`-line wrapped headline inside `x: [96, 984], y: [1060, 1380]`.

### 4.2 Conditional Pre-Video Gate (`AWAITING_SCRIPT_GATE`)

* Controlled per channel via `gate_policy` (`auto_render`, `gate_script`, `gate_script_and_final`), `script_gate_timeout_hours`, and `timeout_action` (`expire_and_archive` or `auto_advance`), with T-4h expiration warnings in both the Dashboard and HMAC-SHA256 signed Telegram `2x4` contact-sheet cards (`< 400 KB`).
* Supports `ApproveScriptSignal` (advance to Stage 4B), `RegenerateSceneSignal(scope="keyframe_only")` (re-run one keyframe in place), or `RejectShortSignal` (exit cleanly with `0m` `Wan2.2` GPU wasted).

### 4.3 Stage 4B: Per-Scene I2V, CPU Compositing, Final Gate & PT Quota Dispatch

1. **Idempotent Per-Scene Video (`RenderSceneVideoActivity`, `StartToClose: 15m`, `Heartbeat: 90s`, `MaxAttempts: 2`):** Runs `Wan2.2-A14B` (`720x1280`, no step-distillation LoRAs) scene-by-scene, skipping any `clips/scene_XX_vN.mp4` whose SHA-256 already exists in SeaweedFS S3. On exit `75`/`137`, downgrades automatically to `Wan2.2-TI2V-5B` or pre-fetched Pexels/Pixabay stock B-roll.
2. **CPU Compositing (`CompositeVideoActivity`, `mainframe`, `~4.43s`):** `FFmpeg 8.0.1` scales/crops clips to `1080x1920@30fps`, applies per-channel `.cube` `lut3d`, burns `subtitles_vN.ass` after automated pixel-bounds QA, mixes narration + BGM via `sidechaincompress` + `loudnorm=I=-14:TP=-1.5:LRA=11`, and generates the `2x4` contact sheet.
3. **Final Review Gate (`AWAITING_FINAL_REVIEW`, 7-day TTL) & Zero-GPU Iteration:** Supports `ApprovePublishSignal`, `RejectShortSignal`, `MarkManuallyUploadedSignal(videoID)` (`PUBLISHED_MANUAL` escape hatch), `RegenerateSceneSignal` (`swap_stock` in `~5s` CPU, `clip_only` `~5m` GPU, or `keyframe_and_clip`), and `ReburnSubtitlesSignal` (`~4.4s` CPU).
4. **PT Quota Guard (`QUOTA_DEFERRED`):** Entering `QUOTA_DEFERRED` stops and clears the approval expiry timer so completed GPU renders never expire while waiting for the `00:05 America/Los_Angeles` Deficit Round-Robin dispatch.

---

## 5. Overnight GPU Window (`00:30-05:45 PT`) & Batch Governance

`GPUWindowBatchWorkflow` enforces strict temporal isolation between interactive daytime vLLM inference and overnight video generation:

* **Window Bounds (`America/Los_Angeles`):** Scheduled daily at `00:30 PT`. Hard batch cap of `<= 6` Shorts per night. No new `RenderSceneVideoActivity` is dispatched after `05:30 PT`, and the hard window closes at `05:45 PT` so `vllm-qwen38` completes cold-load and passes `GET /v1/models` (`200 OK`) before the `06:00 PT` interactive SLA.
* **Single Batch Pause/Restore Bookend:** Acquires `PauseLLM` once at batch start, drains queued `READY_FOR_VIDEO_WINDOW` runs and pending GPU `RegenerateSceneSignal` items sequentially, and executes `RestoreLLM` inside `defer workflow.NewDisconnectedContext` (`ScheduleToClose: 10m`, `StartToClose: 3m`, `MaxAttempts: 10`). Disconnected cleanup guarantees `vllm-qwen38` is restored even if the batch workflow is canceled or times out.
* **Manual Override:** Operators can invoke an out-of-window `TriggerUrgentRender` via the `/health` console only after explicit `<dialog>` confirmation warning that daytime `@spark-coder` / `langfuse` inference will pause.

---

## 6. Consequences

* **Positive (Zero Daytime Starvation & Deterministic Memory):** Interactive `vllm-qwen38` capacity (`06:00-00:30 PT`) is protected from video diffusion contention, while ephemeral single-concurrency CUDA containers reclaim 100% of GB10 unified memory between stages.
* **Positive (Cost/Time Efficiency via Stage 4A/4B Split):** Flawed scripts or off-brand keyframes are caught in `~70s` at `AWAITING_SCRIPT_GATE`, avoiding `35-48m` of wasted `Wan2.2-A14B` compute, while per-scene S3 caching and `swap_stock` / `ReburnSubtitlesSignal` eliminate full re-renders during final review.
* **Positive (Seamless Option 1 -> Option 2 Portability):** Moving `happy` from standalone systemd/Docker to a tainted ARM64 K3s worker requires zero changes to Temporal workflows, S3 keys, CNPG tables, or Python ML containers -- only switching `GPU_EXECUTOR=docker` to `GPU_EXECUTOR=k8s`.
* **Operational Tradeoff:** Approved scripts wait for the `00:30-05:45 PT` window (up to `~19h` latency) unless `TriggerUrgentRender` is explicitly confirmed, and overnight throughput is capped at `<= 6` Shorts/night, intentionally matching the `6` uploads/day YouTube Data API ceiling.
