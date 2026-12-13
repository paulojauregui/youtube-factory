// Package composite provides audio envelope generation for ducking-aware mixes.
package composite

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
)

// Pre-conditions: constants are fixed tuning knobs shared by every envelope producer and consumer.
// Post-conditions: bucket counts, byte ceilings, decode rate, sidechain defaults and loudness targets are single-sourced here.
const (
	DefaultEnvelopeBuckets    = 120
	MaxEnvelopeBuckets        = 240
	MaxEnvelopeBytes          = 16384
	EnvelopeDecodeSampleRate  = 8000
	DefaultSidechainThreshold = 0.03
	DefaultSidechainRatio     = 6.0
	TargetLoudnormI           = -14.0
	TargetLoudnormTP          = -1.5
	TargetLoudnormLRA         = 11.0
)

// AudioEnvelope is the compact JSON contract describing narration peaks, mix peaks and ducking gain.
// Pre-conditions: slices are bucket-aligned and normalized to [0,1]; loudness fields mirror loudnorm measurements.
// Post-conditions: marshalling yields stable, omitempty-trimmed JSON suitable for embedding in composite manifests.
type AudioEnvelope struct {
	SampleRateHz   int       `json:"sample_rate_hz"`
	DurationSec    float64   `json:"duration_sec"`
	BucketCount    int       `json:"bucket_count"`
	BucketSec      float64   `json:"bucket_sec"`
	TargetLUFS     float64   `json:"target_lufs"`
	TruePeakDBTP   float64   `json:"true_peak_dbtp"`
	LRA            float64   `json:"lra"`
	NarrationPeaks []float64 `json:"narration_peaks"`
	MixPeaks       []float64 `json:"mix_peaks,omitempty"`
	DuckingGain    []float64 `json:"ducking_gain,omitempty"`
}

// ComputeEnvelopeFromPCM buckets samples into per-bucket absolute peak magnitudes.
// Pre-conditions: samples is a mono float64 signal normalized near [-1,1]; buckets <= 0 yields an empty result.
// Post-conditions: returns exactly buckets values, each the rounded max |sample| of its slice clamped to [0,1].
func ComputeEnvelopeFromPCM(samples []float64, buckets int) []float64 {
	if buckets <= 0 {
		return []float64{}
	}
	if len(samples) == 0 {
		return make([]float64, buckets)
	}
	out := make([]float64, buckets)
	for i := 0; i < buckets; i++ {
		start := i * len(samples) / buckets
		end := (i + 1) * len(samples) / buckets
		if end <= start && i < len(samples) {
			end = start + 1
		}
		var peak float64
		for _, s := range samples[start:end] {
			v := math.Abs(s)
			if v > 1.0 {
				v = 1.0
			}
			if v > peak {
				peak = v
			}
		}
		out[i] = round3(peak)
	}
	return out
}

// ComputeDuckingGain derives per-bucket gain reduction from narration peaks via a soft-knee compressor curve.
// Pre-conditions: threshold and ratio are the sidechain knee and slope; peaks are expected in [0,1].
// Post-conditions: returns gains of len(narrationPeaks); quiet buckets are 1.0, loud buckets attenuated to [0,1] and rounded.
func ComputeDuckingGain(narrationPeaks []float64, threshold, ratio float64) []float64 {
	out := make([]float64, len(narrationPeaks))
	for i, p := range narrationPeaks {
		gain := 1.0
		if threshold > 0 && ratio > 1 && p > threshold {
			gain = math.Pow(p/threshold, (1.0/ratio)-1.0)
			if gain > 1.0 {
				gain = 1.0
			}
			if gain < 0.0 {
				gain = 0.0
			}
		}
		out[i] = round3(gain)
	}
	return out
}

// generateAudioEnvelope decodes narration (and optional mix) audio and writes the envelope JSON to outputPath.
// Pre-conditions: run executes ffmpegBin with the given args returning stdout/stderr; narrationPath and outputPath are non-empty; buckets <= MaxEnvelopeBuckets after defaulting.
// Post-conditions: outputPath holds valid AudioEnvelope JSON of at most MaxEnvelopeBytes and the returned envelope matches that file.
func generateAudioEnvelope(ctx context.Context, run func(context.Context, string, ...string) ([]byte, []byte, error), ffmpegBin, narrationPath, mixPath, outputPath string, buckets int) (*AudioEnvelope, error) {
	if buckets <= 0 {
		buckets = DefaultEnvelopeBuckets
	}
	if buckets > MaxEnvelopeBuckets {
		return nil, fmt.Errorf("composite: buckets %d exceeds maximum %d", buckets, MaxEnvelopeBuckets)
	}
	if strings.TrimSpace(narrationPath) == "" {
		return nil, errors.New("composite: narration path is required")
	}
	if strings.TrimSpace(outputPath) == "" {
		return nil, errors.New("composite: output path is required")
	}

	narrSamples, err := decodePCM(ctx, run, ffmpegBin, narrationPath)
	if err != nil {
		return nil, fmt.Errorf("composite: decode narration: %w", err)
	}

	narrPeaks := ComputeEnvelopeFromPCM(narrSamples, buckets)
	duck := ComputeDuckingGain(narrPeaks, DefaultSidechainThreshold, DefaultSidechainRatio)

	var mixPeaks []float64
	if strings.TrimSpace(mixPath) != "" {
		mixSamples, err := decodePCM(ctx, run, ffmpegBin, mixPath)
		if err != nil {
			return nil, fmt.Errorf("composite: decode mix: %w", err)
		}
		mixPeaks = ComputeEnvelopeFromPCM(mixSamples, buckets)
	}

	dur := round3(float64(len(narrSamples)) / float64(EnvelopeDecodeSampleRate))
	bucketSec := round3(dur / float64(buckets))

	env := &AudioEnvelope{
		SampleRateHz:   EnvelopeDecodeSampleRate,
		DurationSec:    dur,
		BucketCount:    buckets,
		BucketSec:      bucketSec,
		TargetLUFS:     TargetLoudnormI,
		TruePeakDBTP:   TargetLoudnormTP,
		LRA:            TargetLoudnormLRA,
		NarrationPeaks: narrPeaks,
		MixPeaks:       mixPeaks,
		DuckingGain:    duck,
	}

	data, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("composite: marshal envelope: %w", err)
	}
	if len(data) > MaxEnvelopeBytes {
		return nil, fmt.Errorf("composite: envelope JSON is %d bytes, exceeds maximum %d", len(data), MaxEnvelopeBytes)
	}
	if err := os.WriteFile(outputPath, data, 0o644); err != nil {
		return nil, fmt.Errorf("composite: write envelope: %w", err)
	}
	return env, nil
}

// decodePCM renders path to mono 8kHz s16le and converts it to normalized float64 samples.
// Pre-conditions: run must return ffmpeg stdout containing an even number of little-endian int16 bytes.
// Post-conditions: returns len(stdout)/2 samples in [-1,1), or an error when ffmpeg fails or emits partial frames.
func decodePCM(ctx context.Context, run func(context.Context, string, ...string) ([]byte, []byte, error), ffmpegBin, path string) ([]float64, error) {
	stdout, stderr, err := run(ctx, ffmpegBin, "-v", "error", "-i", path, "-ac", "1", "-ar", "8000", "-f", "s16le", "-")
	if err != nil {
		return nil, fmt.Errorf("ffmpeg decode %s: %w", path, err)
	}
	if len(stdout)%2 != 0 {
		return nil, fmt.Errorf("ffmpeg decode %s: odd sample byte count %d: %s", path, len(stdout), strings.TrimSpace(string(stderr)))
	}
	samples := make([]float64, 0, len(stdout)/2)
	for i := 0; i+1 < len(stdout); i += 2 {
		v := int16(binary.LittleEndian.Uint16(stdout[i : i+2]))
		samples = append(samples, float64(v)/32768.0)
	}
	return samples, nil
}

// round3 rounds v to three decimal places.
// Pre-conditions: v is finite.
// Post-conditions: returns math.Round(v*1000)/1000.
func round3(v float64) float64 {
	return math.Round(v*1000) / 1000
}
