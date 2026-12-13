# youtube-factory

Autonomous multi-channel YouTube Shorts production pipeline orchestrated by Temporal (`temporal-system` on `mainframe`), backed by CloudNativePG 18 and SeaweedFS S3, with GPU-accelerated media generation (`Orpheus-3B` / `Qwen3-TTS-1.7B`, `FLUX.2 [klein] 4B`, `Wan2.2-A14B`, and 2-pass `WhisperX`) executed in ephemeral CUDA 13.0 containers on DGX Spark (`happy`).

---

## Architecture Overview

```mermaid
flowchart TD
    subgraph Mainframe["mainframe (K3s amd64 Control Plane & CPU Tier)"]
        Temp["Temporal 1.32.1 (temporal-frontend:7233)<br/>Internal LB: 192.168.13.161:7233"]
        CNPG["CloudNativePG 18 (youtube-factory-db)<br/>channels, channel_oauth_tokens (AES-256-GCM),<br/>topics, runs, review_decisions, quota_ledger, video_metrics"]
        S3["SeaweedFS S3 4.22 (seaweedfs-s3:8333)<br/>Internal LB: 192.168.13.162:8333"]
        CPUW["cmd/cpu-worker (yt-cpu-queue)<br/>Discovery, Script, B-Roll, FFmpeg, YouTube"]
        Dash["cmd/dashboard (:8080)<br/>shorts.paulojauregui.com (HTTP 206 Proxy + SSE + Signals)"]
        Sched["cmd/schedule-sync (PostSync Job)"]
    end

    subgraph Happy["happy (DGX Spark GB10 arm64, 128 GiB UMA)"]
        VLLM["vllm-qwen38 (:8000)<br/>nvidia/Qwen3.8-Flash-Next-FP4-Local<br/>Daytime SLA: 06:00-00:30 PT"]
        GPUW["cmd/gpu-worker (yt-gpu-queue)<br/>MaxConcurrent=1 | Window: 00:30-05:45 PT"]
        Models["/var/lib/ai-models (:ro, HF_HOME=/models)"]
        ML["ml/tts | ml/aligner | ml/image | ml/video<br/>CUDA 13.0 Ephemeral Containers"]
    end

    CPUW <-->|"gRPC :7233"| Temp
    GPUW <-->|"gRPC :7233 (LAN / wg0)"| Temp
    CPUW <--> CNPG
    Dash <--> CNPG
    CPUW <--> S3
    Dash <-->|"HTTP 206 Proxy"| S3
    GPUW <--> S3
    GPUW -->|"Option 1: docker run (--shm-size=16g)<br/>Option 2: batch/v1 Job"| ML
    GPUW -->|"PauseLLM / RestoreLLM"| VLLM
    Models -.->|":ro"| ML
```

### Core Design Decisions
* **Control-Plane / GPU Separation:** Daytime CPU tasks (`yt-cpu-queue`) run 24/7 on `mainframe` (`amd64`). Overnight GPU media rendering (`yt-gpu-queue`) runs strictly single-concurrency (`MAX_CONCURRENT_ACTIVITIES=1`) on `happy` (`arm64`) inside the `00:30-05:45 America/Los_Angeles` window (`<= 6` Shorts/night), guaranteeing `vllm-qwen38` availability during the `06:00-00:30 PT` interactive SLA. See [docs/adr/0001-temporal-gpu-separation.md](docs/adr/0001-temporal-gpu-separation.md).
* **Stage 4A / Stage 4B Quality Gate Split:** Stage 4A generates narration, 2-pass `WhisperX` word timings (`subtitles_v1.ass`), `1080x1920` `FLUX.2 [klein] 4B` keyframes, and a `2x4` contact sheet (`~70s`). Human review at `AWAITING_SCRIPT_GATE` catches weak hooks before `Wan2.2-A14B` overnight rendering (Stage 4B).
* **Zero-GPU Final Iteration & PT Quota Guard:** Final review (`AWAITING_FINAL_REVIEW`) supports `swap_stock` B-roll replacement (`~5s` CPU) and `ReburnSubtitlesSignal` (`~4.4s` FFmpeg CPU) without touching the GPU, plus `QUOTA_DEFERRED` Deficit Round-Robin dispatch anchored to `America/Los_Angeles` midnight (`6` uploads/day at `1,650` units/upload).

---

## Repository Layout

* `cmd/cpu-worker`: Temporal `yt-cpu-queue` worker binary (`Dockerfile.cpu-worker`).
* `cmd/gpu-worker`: Single-concurrency Temporal `yt-gpu-queue` worker binary (`Dockerfile.gpu-worker`).
* `cmd/dashboard`: Human-in-the-loop review web UI, HTTP `206` S3 media proxy, SSE telemetry stream, and Telegram webhook receiver (`Dockerfile.dashboard`).
* `cmd/schedule-sync`: PostSync binary syncing `config/channels.yaml` into CloudNativePG and registering Temporal Schedules.
* `internal/config`: Typed 12-factor environment configuration and strict `config/channels.yaml` parser.
* `internal/db`: CloudNativePG `pgx/v5` repository, `0001_init.sql` schema, and AES-256-GCM OAuth token encryption.
* `internal/discovery`: RSS/REST topic discovery and semantic deduplication.
* `internal/script`: Structured vLLM script generation and schema validation.
* `internal/broll`: Pexels/Pixabay stock B-roll and CC0 music pool selection.
* `internal/s3store`: SeaweedFS S3 artifact bus client (`runs/<wf_id>/...`).
* `internal/composite`: FFmpeg `1080x1920@30fps` compositor, 3D `.cube` LUT grading, ASS safe-zone QA, and loudness/ducking envelope extraction.
* `internal/gpuexec`: `Runner` portability interface with `DockerRunner` (`GPU_EXECUTOR=docker`) and `K8sJobRunner` (`GPU_EXECUTOR=k8s`).
* `internal/workflows`: `ProduceShortWorkflow`, `GPUWindowBatchWorkflow`, `UploadDispatcherWorkflow`, and CPU/GPU Temporal activities.
* `internal/youtube`: YouTube Data API v3 resumable uploader, multi-channel OAuth2 token store, and PT calendar quota guard.
* `internal/notify`: Telegram Bot API contact-sheet cards and HMAC-SHA256 webhook verification.
* `internal/web`: Go `html/template` + HTMX 2.0.4 + strict CSP dashboard, design tokens (`tokens.css`, `components.css`), and `triage-keys.js`.
* `ml/base`: Shared `linux/arm64` CUDA 13.0 + Python 3.12 + PyTorch `cu130` base image (`Dockerfile.arm64`).
* `ml/{tts,aligner,image,video}`: Isolated Python 3.12 ML stage packages managed via Poetry.
* `config/channels.yaml`: Declarative 7-channel roster (`history`, `tech-news`, `stock-market`, `celebrity`, `politics-laws`, `science`, `true-crime`).
* `deploy/base/`: Kustomize manifests for `youtube-factory` namespace, `ExternalSecret` resources, CloudNativePG cluster, S3 init job, CPU worker, dashboard, `schedule-sync`, and `HTTPRoute`.
* `docs/`: [UX_SPEC.md](docs/UX_SPEC.md), [DESIGN_SYSTEM.md](docs/DESIGN_SYSTEM.md), [GATE3_AUDIT.md](docs/GATE3_AUDIT.md), and [adr/0001-temporal-gpu-separation.md](docs/adr/0001-temporal-gpu-separation.md).

---

## Local Verification & Testing

### Prerequisites
* Go `1.27`
* Python `3.12` and Poetry (`2.x`)
* `ffmpeg` (used by `internal/composite` tests)

### Go Verification Suite
```bash
test -z "$(gofmt -l .)"
go vet ./...
go test -v -race -cover ./...
```

### Python ML Verification Suites
All four ML packages validate lockfile integrity, linting, strict `mypy` typing, and unit tests without GPU hardware (`--without gpu`):
```bash
for d in ml/tts ml/aligner ml/image ml/video; do
  (
    cd "$d"
    poetry check --lock
    poetry install --with dev --without gpu
    poetry run ruff check .
    poetry run mypy src tests
    poetry run pytest
  )
done
```

---

## Deployment & GPU Execution Options

GPU execution is abstracted behind `internal/gpuexec.Runner`, allowing `cmd/gpu-worker` to switch between standalone Docker on `happy` (Option 1) and in-cluster Kubernetes Jobs (Option 2) via `GPU_EXECUTOR` with zero workflow or ML container changes.

### Option 1: Standalone `DockerRunner` on DGX Spark (`GPU_EXECUTOR=docker`, Primary)

In Option 1, `mainframe` runs the K3s control plane (`cpu-worker`, `dashboard`, Temporal, CloudNativePG, SeaweedFS), while `happy` runs `cmd/gpu-worker` as a `systemd` service (`youtube-factory-gpu-worker.service`) under an unprivileged `ytgpu` user with `docker` access.

1. **Cluster Exposure Prerequisites (`mainframe`):**
   * Internal Cilium L2 LoadBalancer VIPs reachable over LAN/`wg0`:
     * Temporal gRPC: `192.168.13.161:7233` (`temporal-frontend-lb`)
     * SeaweedFS S3: `192.168.13.162:8333` (`seaweedfs-s3-lb`)
2. **Host Preparation on `happy` (`arm64`):**
   * Pre-populate Hugging Face weights read-only under `/var/lib/ai-models` (owned `10001:10001`, mounted `:ro` into containers as `HF_HOME=/models`).
   * Ensure `vllm-qwen38.service` is controllable via passwordless `sudo -n /usr/bin/systemctl {start,stop} vllm-qwen38.service` if `/sleep?level=2` is not enabled on vLLM.
3. **Runtime Configuration (`GPU_EXECUTOR=docker`):**
   ```env
   GPU_EXECUTOR=docker
   TEMPORAL_HOST=192.168.13.161:7233
   TEMPORAL_NAMESPACE=default
   TEMPORAL_TASK_QUEUE_GPU=yt-gpu-queue
   S3_ENDPOINT=http://192.168.13.162:8333
   S3_BUCKET=youtube-factory
   S3_ACCESS_KEY=<from-doppler>
   S3_SECRET_KEY=<from-doppler>
   AI_MODELS_HOST_DIR=/var/lib/ai-models
   GPU_RUNTIME_DIR=/run/youtube-factory
   VLLM_BASE_URL=http://127.0.0.1:8000
   VLLM_SERVICE_NAME=vllm-qwen38.service
   MAX_CONCURRENT_ACTIVITIES=1
   HEALTH_PORT=8081
   ```
4. **Execution Lifecycle:**
   * On startup, `ReconcileOrphans` sweeps stale `label=app=youtube-factory-ml` containers and recovers `vllm-qwen38` if `/run/youtube-factory/gpu-lock.json` remains from a crash.
   * `PauseLLM` probes `POST http://127.0.0.1:8000/sleep?level=2`; if unavailable, stops `vllm-qwen38.service` and waits for `MemAvailable >= 80 GiB`.
   * `RunStage` executes ephemeral containers (`--rm --gpus all --user 10001:10001 --shm-size=16g --env-file /run/youtube-factory/s3.env -v /var/lib/ai-models:/models:ro`).
   * `RestoreLLM` runs inside `defer workflow.NewDisconnectedContext` and verifies `GET /v1/models` returns HTTP `200` before releasing the batch.

### Option 2: Kubernetes `K8sJobRunner` (`GPU_EXECUTOR=k8s`, Target Cluster Mode)

In Option 2, `happy` joins the K3s cluster as a tainted `arm64` node (`gpu=gb10:NoSchedule`), and `cmd/gpu-worker` dispatches `batch/v1` `Job` workloads directly through the Kubernetes API.

1. **Cluster Prerequisites (`paulojauregui/k8s-gitops`):**
   * Pin Cilium L2 announcement and KubeVirt `virt-handler` workloads to `mainframe` (`kubernetes.io/hostname: mainframe`).
   * Configure Cilium `MTU: 1370` for WireGuard `wg0` overlay framing if `happy` connects over tunnel.
   * Deploy `nvidia-device-plugin` for GB10 (`nvidia.com/gpu: 1`) on `happy` (`kubernetes.io/hostname: happy`, taint `gpu=gb10:NoSchedule`).
   * Cut over `Service/vllm-dgx` (`ai-infra:8000`) from `ExternalName` to `ClusterIP` backing `Deployment/vllm-qwen38`.
   * Configure ArgoCD `ignoreDifferences` on `/spec/replicas` for `Deployment/vllm-qwen38` in `ai-infra`.
2. **Runtime Configuration (`GPU_EXECUTOR=k8s`):**
   ```env
   GPU_EXECUTOR=k8s
   K8S_JOB_NAMESPACE=youtube-factory
   K8S_VLLM_NAMESPACE=ai-infra
   K8S_VLLM_DEPLOYMENT=vllm-qwen38
   K8S_NODE_HOSTNAME=happy
   K8S_S3_SECRET_NAME=youtube-factory-secrets
   VLLM_BASE_URL=http://vllm-dgx.ai-infra.svc.cluster.local:8000
   AI_MODELS_HOST_DIR=/var/lib/ai-models
   MAX_CONCURRENT_ACTIVITIES=1
   ```
3. **Critical Scheduler Invariant:**
   * K8s `nvidia.com/gpu: 1` remains allocated while a Pod is `Running`, so `/sleep?level=2` is prohibited in Option 2. `PauseLLM` scales `Deployment/vllm-qwen38` to `replicas: 0` and waits for zero `Running`/`Terminating` Pods (`<= 90s`) before scheduling GPU stage `batch/v1` `Job` pods (`backoffLimit: 0`, `ttlSecondsAfterFinished: 600`).

---

## GitOps Deployment & Doppler Secrets (`deploy/base/`)

The `deploy/base/` Kustomize base is intended for reconciliation via `paulojauregui/k8s-gitops` (`apps/overlays/home/youtube-factory`):

1. **PostgreSQL & Storage:**
   * `02-postgres-cluster.yaml`: CloudNativePG 18 (`ghcr.io/cloudnative-pg/postgresql:18-system-trixie`, `10Gi` on `openebs-hostpath`) with `postInitApplicationSQL` ownership for `youtube_factory` and automatic GFS backup discovery.
   * `04-s3-bucket-init-job.yaml`: PostSync `Job` ensuring `s3://youtube-factory` exists on SeaweedFS.
2. **Required Doppler Secret Keys (`00-namespace.yaml` & `01-external-secret.yaml`):**
   * `GITHUB_PR_TOKEN` (GHCR image pull secret)
   * `YOUTUBE_FACTORY_DB_PASSWORD`
   * `YOUTUBE_FACTORY_S3_ACCESS_KEY`, `YOUTUBE_FACTORY_S3_SECRET_KEY`
   * `SEAWEEDFS_S3_ACCESS_KEY`, `SEAWEEDFS_S3_SECRET_KEY` (bucket initialization)
   * `OAUTH_TOKEN_ENCRYPTION_KEY` (32-byte key for AES-256-GCM encrypted `channel_oauth_tokens`)
   * `YOUTUBE_OAUTH_CLIENT_JSON`, `YOUTUBE_OAUTH_TOKENS_JSON`
   * `PEXELS_API_KEY`, `PIXABAY_API_KEY`
   * `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `TELEGRAM_WEBHOOK_SECRET`
3. **Workloads & Ingress:**
   * `05-cpu-worker.yaml`: Non-root (`10001:10001`), read-only root filesystem, `/healthz` and `/ready` probes on `:8081`.
   * `06-dashboard.yaml`: Non-root (`10001:10001`), read-only root filesystem, `/healthz` and `/ready` probes on `:8080`.
   * `08-schedule-sync-job.yaml`: ArgoCD `PostSync` hook syncing `config/channels.yaml` and Temporal Schedules.
   * `09-httproute.yaml`: Gateway API HTTPS route for `shorts.paulojauregui.com`.

---

## Operator Dashboard & Keyboard Triage

Served by `cmd/dashboard` at `https://shorts.paulojauregui.com` under strict CSP (`script-src 'self'`, zero external CDNs):

* `/review`: 3-tier Review Queue (`Triage`, `Slots`, `Deferred`), PT quota strip (`6` daily slots, `10,000` units/day), and `15s` HTMX live polling.
* `/review/{wf_id}`: Short Inspector with `9:16` HTTP `206` range-proxy media player, toggleable `1080x1920` safe-zone SVG mask, word-sync ASS tape, scene regeneration drawer (`swap_stock`, `keyframe_only`, `clip_only`, `keyframe_and_clip`), and `5s` undoable approval dispatch.
* `/channels`: 7-channel OAuth2 Brand Account manager, schedule pause/resume, token re-authorization, and 1-unit YouTube channel probes.
* `/health`: Real-time `/api/health/stream` SSE monitor for `vllm-qwen38`, Temporal worker queues, overnight batch history, and `<dialog>`-gated `Trigger Urgent Render`.
* `/analytics`: Channel and per-video KPI rollups (`Views`, `Engaged Views`, `AVD`, `VVSA %`, `Estimated RPM`) and rejection taxonomy.

### Primary Keyboard Shortcuts (`triage-keys.js`)

| Key | Scope | Action |
| :--- | :--- | :--- |
| `j` / `k` / `Enter` | `/review` | Move focus down/up queue cards; open Short Inspector |
| `Shift+J` / `Shift+K` | `/review` | Adjust `QUOTA_DEFERRED` priority rank (`+10` / `-10`) |
| `Space` / `,` / `.` | `/review/{wf_id}` | Play/pause; step `-1` / `+1` frame (`1/30s`) |
| `<` / `>` | `/review/{wf_id}` | Decrease/increase playback rate (`0.5x`, `1.0x`, `1.5x`, `2.0x`) |
| `[` / `]` / `1`-`9` | `/review/{wf_id}` | Jump to previous/next scene or word stop; jump to stop `1..9` |
| `s` / `m` | `/review/{wf_id}` | Cycle `1080x1920` safe-zone SVG mask; cycle audio mode (`Final Mix` / `Solo Narration` / `Muted`) |
| `a` / `x` / `r` | `/review/{wf_id}` | Queue `5s` undoable approval; focus rejection reason; open Scene Regeneration drawer |
| `/` or `Cmd+K` / `?` / `Esc` | Global | Open Command Palette; open Shortcut Cheat Sheet; dismiss dialog/drawer or cancel pending approval |
