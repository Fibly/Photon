# Media Playback Engine (Rust + Vulkan)

[![CI](https://github.com/moonshift-studio/Photon/actions/workflows/ci.yml/badge.svg)](https://github.com/moonshift-studio/Photon/actions/workflows/ci.yml)

Modular playback engine scaffold focused on explicit ownership, bounded channels, and feature-gated backends.

## Using as a dependency

The crate is a library first: the windowed player, terminal CLI, and `--doctor` binary are conveniences on top.

```toml
[dependencies]
media_playback_engine = { version = "0.1", features = ["ffmpeg", "audio", "vulkan"] }
```

Minimal headless playback with events, position, and volume:

```rust
use media_playback_engine::prelude::*;

let mut runtime = EngineBuilder::new()
    .with_ffmpeg_cpal_audio_output(CpalAudioOutputConfig::default())
    .build()?;

let events = runtime.subscribe();
runtime.load(MediaSource::new("video.mp4"))?;
println!("{:?} {}ms", runtime.playback_state(), runtime.position().as_micros() / 1000);
runtime.set_volume(0.8)?;
runtime.play()?;

// React to lifecycle events from any thread.
while let Ok(event) = events.recv() {
    match event {
        PlaybackEvent::SourceInfo(info) => println!("{info:?}"),
        PlaybackEvent::Ended => break,
        PlaybackEvent::LoadFailed { source, message } => eprintln!("load failed: {source}: {message}"),
        PlaybackEvent::WorkerError { worker, message } => eprintln!("worker '{worker}': {message}"),
        _ => {}
    }
}

runtime.shutdown()?;
```

Building a custom player window:

- Implement `VideoRenderer` (or use `LatestFrameRenderer` + `LatestFrameSlot`) to receive frames.
- Present them with `VulkanPresentRenderer` against your own winit/Win32 window; pick `ScalingMode::Bilinear` (default) or `Nearest` via `VulkanPresentConfig`.
- Or go offscreen: `RgbaConverter::new(RgbaConfig { width, height, .. })` + `converter.convert(&frame)` returns an RGBA slice ready for any texture uploader. HDR10/HLG frames are tone-mapped to SDR automatically (opt out with `ToneMappingMode::Clip`).
- Choose an audio output device: `media_playback_engine::audio::list_output_devices()` + `EngineBuilder::with_ffmpeg_cpal_audio_output_on_device(name, config)`.
- Consume subtitles: `PlaybackEvent::SubtitleCue` fires when a cue becomes displayable (scheduled against the playback clock, seek-aware), `PlaybackEvent::SubtitleCleared` when the active cue ends, and `runtime.active_subtitle()` mirrors the latest displayable cue. Text cues are plain (ASS tags stripped); bitmap cues (PGS/DVB/DVD) carry an RGBA `SubtitleBitmap` to composite over the frame.
- Pick tracks at load: `MediaSource::new(uri).with_stream_selection(StreamSelection { audio: Some(2), .. })`; `MediaInfo::streams` lists every selectable stream (language/title included).
- React to slow/network sources: `PlaybackEvent::Buffering { buffering }` fires on frame-production stalls (`RuntimeConfig::buffering_stall_threshold`, default 300 ms) and recovers when frames flow again; `runtime.source_throughput_bytes_per_sec()` + `pipeline_stats().source_bytes_read` estimate prebuffer progress.
- See `examples/minimal_player.rs` and the `player` module for the reference wiring, and `examples/events_cli.rs` for the event/metadata surface.

Native requirements: FFmpeg libraries (headers/libs + `.pc` files) and `libclang.dll` — see the setup sections below. The runtime is thread-safe; `EngineRuntime` methods may be called from any thread.

## Roadmap

Remaining planned work, in rough priority order:

- **Hardware-accelerated decode** (NVDEC/D3D11VA): currently blocked — `ffmpeg-next` 9.x does not expose hwaccel contexts (`hw_device_ctx`, `get_format`); implementing it requires raw FFI against `AVCodecContext`.

## Docs note

docs.rs builds this crate with default features (no FFmpeg), so the FFmpeg-gated API (decoders, demuxer, `codec_parameters`) does not appear there. Generate full docs locally:

```powershell
. .\scripts\dev-env.ps1
cargo doc --features full-stack --open
```

## Current capabilities

- Engine runtime with explicit state transitions (`Idle`, `Loading`, `Playing`, `Paused`, `Seeking`) and an event channel (`StateChanged`, `Ended`, `Seeked`, `SourceInfo`, `LoadFailed`, `WorkerError`, `SubtitleCue`, `SubtitleCleared`, `Buffering`, `VariantSwitched`, `TracksSwitched`)
- FFmpeg demux/decode with probed media metadata (duration, resolution, fps, codec, streams) and fast backward keyframe seeking
- **Single-open architecture**: the demuxer publishes per-stream codec parameters + time bases to a shared slot; decoders build contexts from it instead of reopening the source — one open per load, network-friendly
- Worker panic isolation: panicking workers surface as live `WorkerError` events and are recorded at shutdown
- 10-bit sources (yuv420p10le, P010) decode via automatic 8-bit YUV420P down-conversion; HDR10/HLG frames are tone-mapped to SDR in the GPU shader (windowed) or CPU converter (offscreen) with the BT.2390 EETF, BT.2020→BT.709 and sRGB, using the source peak from MaxCLL/mastering-metadata side data (1000 cd/m² fallback)
- **Track selection**: one stream per kind, chosen per load via `StreamSelection` (container index, with first-of-kind fallback) or switched mid-playback with `EngineRuntime::switch_streams` (position-preserving reload, merged selection, `TracksSwitched` event); `MediaInfo::streams` lists every selectable stream with language/title tags
- **Adaptive streaming**: HLS master playlists expose every quality variant (`MediaInfo::variants`) and switch at runtime with `EngineRuntime::switch_variant` (position-preserving, `VariantSwitched` event); an opt-in automatic bitrate supervisor (`RuntimeConfig::adaptive_bitrate`) moves between variants from measured source throughput; local/file playlists work out of the box — HTTP(S) needs an FFmpeg build with network enabled
- **Source progress**: demuxed byte counter and rolling bytes/second estimate exposed through `source_bytes_read()` / `pipeline_stats()` for buffering UIs
- Audio: CPAL output resampled to the device rate/channels, device enumeration + selection by name, volume/mute control, pause/seek flushing
- **Subtitle scheduling**: text/ASS/bitmap cues are decoded and displayed at their cue window (`SubtitleCue` on entry, `SubtitleCleared` on exit, `EngineRuntime::active_subtitle()` for polling); ASS formatting tags are stripped, bitmap cues decode to RGBA with frame placement, and the windowed player surfaces the active cue in the title bar. The engine does not composite cues into video frames (consumer overlay is planned)
- Video colors: BT.601/BT.709/BT.2020 matrices with limited/full luma range, pixel-aspect-ratio-aware letterboxing
- **Offscreen output**: feature-independent `RgbaConverter` renders frames into RGBA buffers (bilinear/nearest, letterboxed) for embedding into wgpu/egui/SDL — no Vulkan required
- Windowed winit playback loop with a GPU Vulkan present path: a WGSL shader samples YUV420p/NV12 planes and does the color matrix, scaling/letterbox, HDR tone mapping and sRGB encode on the GPU (no CPU RGBA conversion); works with split graphics/present queue families and falls back to offscreen render + copy when swapchain images lack `COLOR_ATTACHMENT` usage
- `VulkanRenderer` upload-planning scaffold retained for consumers building their own GPU YUV pipeline (the presenter does not use it)

## Feature flags

- `ffmpeg`: FFmpeg demux/decode backends
- `shared-frames`: Enable FFmpeg and retain decoded frame storage through
  rendering. Each immutable plane keeps the underlying AVFrame alive, so
  release unused frames promptly. `VideoPlane::bytes` and the Vulkan upload
  record use `bytes::Bytes` with this feature and `Arc<[u8]>` otherwise.
  Use `&plane.bytes[..]` for code that works with both representations.
  Run `cargo test --release --lib --features shared-frames benchmark_plane_handoff -- --ignored --nocapture`
  to time the handoff of completed frames separately from decoding.
- `audio`: CPAL + ringbuf audio output path
- `vulkan`: Vulkan windowed GPU present path (WGSL shader) + renderer scaffolding
- `full-stack`: `ffmpeg + audio + vulkan`

## Quick checks

```powershell
cargo check
cargo test --lib
cargo test --lib --features audio
cargo test --lib --features vulkan
cargo test --lib --features "audio vulkan"
```

The CI windows job runs `scripts/ci-windows.sh` — the same steps can be run locally (requires `VCPKG_ROOT`):

```powershell
& 'C:\Program Files\Git\bin\bash.exe' -lc "VCPKG_ROOT='C:\Users\Alpha\vcpkg' ./scripts/ci-windows.sh"
```

## Environment setup script

For a new PowerShell session, dot-source the helper script to detect vcpkg/LLVM and set the required variables for that shell only:

```powershell
. .\scripts\dev-env.ps1
cargo run --release --features "ffmpeg audio vulkan" -- "C:\media\sample.mp4"
```

## FFmpeg environment doctor

Run the binary doctor mode to inspect FFmpeg prerequisites:

```powershell
cargo run -- --doctor
```

It checks:
- `VCPKG_ROOT`
- `pkg-config` availability
- `libavutil.pc` discoverability from `PKG_CONFIG_PATH` or common vcpkg install paths
- `libclang.dll` availability (required by `ffmpeg-sys-next` bindgen)

## Windowed playback

With the `vulkan` feature the binary opens a window and presents decoded frames through a Vulkan swapchain:

```powershell
cargo run --release --features "ffmpeg audio vulkan" -- <media-path-or-uri>
```

Controls:
- `Space`: play/pause
- `Left` / `Right`: seek -/+ 5 seconds
- `Q` or `Esc`: quit

Performance notes:
- The present path is GPU-side: decoded Y/U/V (or Y/UV for NV12) planes are uploaded and a WGSL fragment shader does YUV→RGB, scaling, letterboxing, HDR tone mapping and sRGB encode. There is no CPU RGBA conversion or full-frame readback in the windowed path.
- The shader is compiled from `src/renderer/shaders/present.wgsl` to SPIR-V at build time (`build.rs` + `naga`), so no runtime shader compiler is needed.
- Decode remains software-side (FFmpeg), so playback cost can still be decode-bound, especially at 4K.
- Audio clock pacing uses the CPAL sink; set `MEDIA_PLAYBACK_NULL_AUDIO=1` to force silent playback on the wall clock (useful for diagnosing audio device issues).
- Device setup queries the output format first. The stream opens when the first audio arrives. A stalled format query fails after two seconds. If the stream fails to open or times out after two seconds, the engine continues silently on the wall clock. The output monitor reports a sample rate of zero. Recreate the engine to retry after restoring the audio device.

## Terminal CLI

Force the terminal-only command loop with `--cli`:

```powershell
cargo run --release --features "ffmpeg audio vulkan" -- --cli <media-path-or-uri>
```

Or build without the `vulkan` feature:

```powershell
cargo run --features "ffmpeg audio" -- <media-path-or-uri>
```

Interactive commands:
- `play`
- `pause`
- `seek <millis>`
- `stop`
- `load <path-or-uri>`
- `quit`

## End-to-end FFmpeg test

The integration test uses a real media file supplied through an environment variable:

```powershell
$env:MEDIA_PLAYBACK_TEST_MEDIA="C:\media\sample.mp4"
cargo test --features ffmpeg --test playback_integration
```

The test is skipped when `MEDIA_PLAYBACK_TEST_MEDIA` is not set. A second diagnostic test in the same file prints the source duration and per-stream frame rates, which is handy when validating playback pacing against a known-good file.

## Windows FFmpeg setup (recommended)

1. Install vcpkg
2. `vcpkg install ffmpeg[network]:x64-windows` (the `network` feature enables HTTP(S) playback with schannel TLS; note `ffmpeg[core,network]` would *drop* the default feature set)
3. Set `VCPKG_ROOT` to the vcpkg folder
4. `vcpkg integrate install`
5. Install LLVM (prebuilt):

```powershell
winget install -e --id LLVM.LLVM
```

6. Set `LIBCLANG_PATH` to your LLVM bin folder (for example `C:\Program Files\LLVM\bin`)
7. Reopen terminal and run:

```powershell
$env:VCPKG_ROOT="C:\Users\Alpha\vcpkg"
$env:PKG_CONFIG_PATH="C:\Users\Alpha\vcpkg\installed\x64-windows\lib\pkgconfig;C:\Users\Alpha\vcpkg\installed\x64-windows\debug\lib\pkgconfig"
$env:LIBCLANG_PATH="C:\Program Files\LLVM\bin"
cargo check --features "ffmpeg audio"
```

Manual FFmpeg installation is also valid as long as headers/libs are installed, `libavutil.pc` is discoverable via `PKG_CONFIG_PATH`, and `libclang.dll` is available through `LIBCLANG_PATH`/`PATH`.
