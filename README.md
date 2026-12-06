# youtube-factory

Autonomous multi-channel YouTube Shorts production pipeline orchestrated by Temporal (`temporal-system` on `mainframe`), backed by CloudNativePG 18 and SeaweedFS S3, with GPU-accelerated media generation (`Orpheus-3B` / `Qwen3-TTS`, `FLUX.2 [klein] 4B`, `Wan2.2-A14B`, and 2-pass `WhisperX`) executed in ephemeral CUDA 13.0 containers on DGX Spark (`happy`).

## Architecture Overview

* **Control Plane & Workers (Go 1.27):** `cmd/cpu-worker`, `cmd/gpu-worker`, `cmd/dashboard`, `cmd/schedule-sync`.
* **ML GPU Stages (Python 3.12, Ubuntu 24.04 CUDA 13.0 ARM64):** `ml/tts`, `ml/image`, `ml/video`, `ml/aligner`.
* **GitOps Deployment:** Base Kustomize manifests under `deploy/base/`, reconciled into `paulojauregui/k8s-gitops` (`apps/overlays/home/youtube-factory`).
