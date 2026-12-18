# Testing and CI

## Unit tests

Run the library tests for a given feature set:

```powershell
cargo test --lib
cargo test --lib --features audio
cargo test --lib --features vulkan
cargo test --lib --features "ffmpeg audio"
cargo test --lib --features full-stack
```

Coverage includes:

- State machine transitions (`src/engine/state.rs`)
- Pipeline routing and stats (`src/engine/runtime.rs`)
- Clock behavior and frame classification (`src/clock/mod.rs`)
- Audio clock bridge and sink loop (`src/clock/audio.rs`, `src/audio/mod.rs`)
- Gain/mute (`src/audio/cpal_output.rs`)
- Codec parameter slot (`src/codec_parameters.rs`)
- Color/pixel mapping (`src/decoder/ffmpeg_backend.rs`)
- Renderer proxy and RGBA conversion (`src/renderer/`)
- GPU present pipeline (`src/renderer/vulkan_present.rs`): the `gpu_yuv_sampling_renders_upright`
  test creates a real Vulkan device, uploads a synthetic YUV420p frame, renders
  it offscreen through the same WGSL/SPIR-V pipeline, reads it back, and checks
  orientation and color. It prints a skip notice and passes when no Vulkan
  device is available (e.g. CI/headless), so it never blocks the suite.

## Integration tests

`tests/playback_integration.rs` is gated on `feature = "ffmpeg"` and needs a real
media file via `MEDIA_PLAYBACK_TEST_MEDIA`:

```powershell
. .\scripts\dev-env.ps1
$env:MEDIA_PLAYBACK_TEST_MEDIA = "C:\media\sample.mp4"
cargo test --features ffmpeg --test playback_integration
```

Tests skip themselves (with a printed notice) when the variable is unset.

What they cover:

| Test | Verifies |
| --- | --- |
| `ffmpeg_playback_delivers_decoded_frames` | Decoded frames reach the renderer with valid planes |
| `ffmpeg_reports_source_stream_rates` | Diagnostic: prints duration and per-stream rates |
| `ffmpeg_playback_emits_lifecycle_events` | `SourceInfo`, `StateChanged`, `Ended`, metadata getter |
| `ffmpeg_load_failure_emits_load_failed_event` | Bad sources emit `LoadFailed` and the runtime survives |
| `subtitle_cues_decode_from_srt` | SRT cues with exact microsecond windows |
| `audio_only_playback_reaches_end` | Synthesized WAV: no video, audio metadata, EOF, advancing position |

The SRT and WAV tests synthesize fixtures in the temp directory, so only the
media-file tests need the env var.

`tests/adaptive_streaming.rs` (feature `ffmpeg`) fully synthesizes its own
two-variant HLS tree (MPEG-2/MPEG-TS segments encoded with the linked FFmpeg
build, master playlist with `BANDWIDTH`/`RESOLUTION`) and needs no network and
no external media:

| Test | Verifies |
| --- | --- |
| `hls_master_exposes_variants_and_switches_quality` | Master opens with `variants` + `active_variant`; no-op switch; out-of-range rejection; `VariantSwitched`; decode switches resolution; position survives the switch |
| `switch_variant_requires_a_loaded_adaptive_source` | Switching without a loaded source fails cleanly |
| `adaptive_bitrate_supervisor_climbs_to_the_top_variant` | With `RuntimeConfig::adaptive_bitrate` enabled, measured throughput drives a `VariantSwitched` to the top variant (skips when the FFmpeg build exposes no variant bandwidth) |

The runtime unit tests (`src/engine/runtime.rs`) add headless coverage for the
same controls with probe backends: `switch_streams_applies_selection_mid_playback`
(merged selection, `TracksSwitched`, selection getter),
`switch_streams_noop_and_validation` (no-op, unknown index, kind/index
mismatch, no-source rejection) and the pure ABR policy tests
(`abr_decision_*`).

`tests/network_sources.rs` (features `ffmpeg`, `http-cache`) spins up its own
std-only HTTP server on a loopback port (HEAD/GET with `Range`, `ETag`,
`Accept-Ranges`, optional required auth header, per-request stats) and
self-generates MPEG-TS fixtures, so it needs no network beyond the loopback
and no external media. Tests skip with a clear message when the linked FFmpeg
build has no network:

| Test | Verifies |
| --- | --- |
| `remote_http_source_plays_with_auth_header` | Progressive source over HTTP: open, `SourceInfo`, auth header observed |
| `remote_http_source_without_auth_fails_to_load` | HTTP 401 without the header emits `LoadFailed` |
| `remote_http_source_seek_issues_range_requests` | Seek over HTTP produces byte-range requests |
| `stalled_remote_open_is_canceled_by_shutdown` | The shared cancel token aborts a stalled open so shutdown is prompt |
| `hls_over_http_requires_auth_for_playlists_and_segments` | `hls.c` propagates URL options to master/variant/segment requests |
| `cached_remote_source_reuses_blocks_on_second_load` (`http-cache`) | Disk block cache serves the second load with zero range requests |
| `cached_source_bypasses_cache_without_range_support` (`http-cache`) | No-range servers fall back to FFmpeg's native protocol path |

## CI

`.github/workflows/ci.yml` has three jobs:

1. **ffmpeg-cache** (Windows) — builds `ffmpeg[network]:x64-windows` once via
   vcpkg (the `network` feature enables HTTP(S); the cache key is bumped to
   force a rebuild when it changes) and caches the tree.
2. **windows** — installs LLVM + pkg-config, then runs
   `scripts/ci-windows.sh`.
3. **linux** — clippy/check/test with default features to guard the
   feature-independent core.

### `scripts/ci-windows.sh`

Single source of truth for Windows CI, also runnable locally:

```powershell
& 'C:\Program Files\Git\bin\bash.exe' -lc "VCPKG_ROOT='C:\Users\Alpha\vcpkg' ./scripts/ci-windows.sh"
```

It derives `PATH`/`PKG_CONFIG_PATH`/`LIBCLANG_PATH` from `VCPKG_ROOT` and runs:

```text
cargo clippy --features full-stack --all-targets -- -D warnings
cargo check
cargo test --lib
cargo test --lib --features audio
cargo test --lib --features vulkan
cargo check --features ffmpeg
cargo test --lib --features "ffmpeg audio"
cargo test --lib --features full-stack
cargo check --features full-stack --examples
cargo test --features full-stack --test playback_integration
cargo run --features full-stack -- --doctor
```

## Quick verification checklist

```powershell
cargo check
cargo test --lib
cargo test --lib --features full-stack
cargo check --features full-stack --examples
cargo run --features full-stack -- --doctor
```

## Notes

- Integration tests that decode real media are skipped without the env var, so a
  green run does not guarantee decode works on your machine. Set
  `MEDIA_PLAYBACK_TEST_MEDIA` to exercise the real FFmpeg path.
- The Linux job intentionally does not enable `ffmpeg`/`vulkan`; the windowed
  path is Windows-specific.
