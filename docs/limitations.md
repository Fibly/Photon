# Limitations and Roadmap

This page collects current gaps and production-readiness notes.

## Production readiness

**Usable now** as a library/foundation, for internal tools, or for prototyping.

**Not yet production-ready** for a distributed consumer video player without
additional work.

### Strengths

- Clean event-driven control surface (`EngineRuntime`).
- Worker-per-stage threads with bounded channels and panic isolation.
- FFmpeg demux/decode, CPAL audio, Vulkan present.
- Feature-independent offscreen RGBA path with HDR (HDR10/HLG) tone mapping.
- HDR tone mapping keyed off per-frame mastering metadata (MaxCLL/MaxFALL,
  ST 2086 mastering peak) instead of a fixed source assumption.
- Per-kind track selection and a full stream listing per source.
- Demuxed-bytes counter and rolling throughput estimate for buffering UIs.
- Single-open architecture for sources.
- Unit + integration tests, CI, environment doctor.

### Gaps to address before shipping

| Area | Current state |
| --- | --- |
| HDR | Tone-mapped (BT.2390) to SDR in the GPU shader (windowed) or CPU converter (offscreen); source peak parsed from MaxCLL/mastering-display side data, with a 1000 cd/m² fallback for untagged sources. MaxFALL is surfaced but not used for tone mapping |
| Hardware decode | None (software only); `ffmpeg-next` 9.x lacks hwaccel context access |
| Network | HTTP(S) sources work with the `network` FFmpeg feature (schannel TLS on Windows); HLS segment responses are not disk-cached |
| 10-bit | Downconverted to 8-bit YUV420P before conversion |
| Subtitles | Text/ASS/bitmap cues decode and are scheduled to display time (`SubtitleCue`/`SubtitleCleared`, `active_subtitle()`); bitmap cues carry RGBA payloads the consumer composites — the engine does not render cues into video frames, and ASS styling is not applied (tags are stripped) |
| Audio | F32 devices only; runtime track switching applies a full per-kind selection reload (`switch_streams`), not a gapless swap |
| Platform | Windowed/Vulkan path is Win32-only |
| Packaging | Manual FFmpeg DLL deployment; no installer |
| API stability | v0.1, pre-1.0, edition 2024 |
| Licensing | LGPL build (no GPL/nonfree), dynamic DLLs — comply with LGPL notices/relinking |
| Performance | Windowed present does GPU YUV→RGB/scaling/HDR; offscreen `RgbaConverter` remains CPU-side. Decode is software, so the pipeline can still be decode-bound |
| Adaptive streaming | HLS variants with manual switching and an opt-in automatic bitrate supervisor; network sources and DASH are blocked by the FFmpeg build, audio renditions (`EXT-X-MEDIA`) are not modeled |

## Detailed limitations

### Video

- Native output pixel formats: YUV420P and NV12 only. Everything else is
  converted to 8-bit YUV420P.
- HDR10/HLG are tone-mapped to SDR with the BT.2390 EETF (BT.2020 → BT.709
  gamut, sRGB encode) in the GPU shader (windowed) or the CPU converter
  (offscreen). The tone-mapping source peak comes from the frame's mastering
  metadata (MaxCLL preferred, else the ST 2086 mastering display peak); sources
  without side data assume a 1000 cd/m² peak, and tone mapping happens in 8-bit
  YUV after decode.
- No rotation metadata handling is surfaced (SAR is handled for letterboxing).
- Seek is keyframe-based and backward; frame-accurate seeks decode forward.

### Audio

- Output device must expose F32.
- Audio track selection happens at load (`StreamSelection`); there is no
  mid-playback switch.
- Playback rate mainly affects silent playback when audio drives the clock.

### Subtitles

- ASS/SSA cues yield dialogue text with inline formatting stripped:
  `{\...}` override blocks, the leading ASS fields, and escapes are removed
  (`\N`/`\n` become line breaks, `\h` a space). Styles are not applied and
  no text shaping/rasterization happens — consumers render the plain text
  with their own fonts.
- Bitmap subtitles (PGS, DVB, DVD) decode into `SubtitleCue::bitmap`:
  tightly packed RGBA8 plus frame placement (`x`/`y`). Multiple rects of one
  cue are composited into a single image. The engine does not composite the
  image into video frames (the windowed presenter has no overlay path yet);
  consumers blend `rgba` over the frame themselves.
- Cues are scheduled against the playback clock by a dedicated
  subtitle-scheduler worker: `SubtitleCue` fires when a cue becomes
  displayable (not when it decodes), `SubtitleCleared` when the displayable
  set empties, and `EngineRuntime::active_subtitle()` mirrors the active cue.
  Seeks re-derive the display state; decoded cues are retained for backward
  seeks up to `RuntimeConfig::subtitle_retention_bytes` (8 MiB, oldest
  expired cues evicted first), so a cue can be missed after a long backward
  seek whose history was evicted.
- One subtitle stream is selected at a time; cues from overlapping windows
  are each delivered, but the active-cue mirror exposes only the
  latest-starting one (no stacking).

### Rendering

- Windowed presenter is Win32 + Vulkan only.
- The windowed presenter uploads Y/U/V (YUV420p) or Y/UV (NV12) planes and does
  YUV→RGB, scaling, letterboxing, HDR tone mapping, and sRGB encode in
  `present.wgsl` on the GPU. There is no CPU RGBA conversion or full-frame
  readback in that path.
- The offscreen `RgbaConverter` remains CPU-side by design for embedding into
  wgpu/egui/SDL, BMP dumps, and tests; `present_bench` measures that path.
- The presenter prefers `*_SRGB` swapchain formats so the hardware performs the
  sRGB encode once (the shader outputs linear values); UNORM targets are still
  supported and get the encode from the shader.
- HDR tone mapping uses the source peak declared by the frame's mastering
  metadata (MaxCLL, else the ST 2086 mastering display peak; MaxFALL is exposed
  but not used for tone mapping). Sources without side data fall back to a
  1000 cd/m² peak (see [Video](#video)).
- Video decode is software-only, so moving conversion to the GPU removes the
  per-pixel CPU cost but not the decode cost; playback can still be decode-bound.
- The presenter works on devices whose graphics and present queues live in
  different families (the swapchain is created in concurrent sharing mode), and
  falls back to rendering offscreen + copying into the swapchain when its
  images do not support `COLOR_ATTACHMENT` usage. It still needs a Vulkan
  device with present support for the window surface; the offscreen GPU test
  skips itself when no Vulkan device is available (e.g. headless CI).

### Demuxer

- One stream per kind (video/audio/subtitle) is active at a time; the selection
  applies at load (`MediaSource::with_stream_selection`) and can be switched
  mid-playback with `EngineRuntime::switch_streams` (position-preserving
  reload, merged per-kind selection).
- Adaptive streaming: HLS master playlists are supported with quality-variant
  discovery, manual `switch_variant` switching, and an opt-in automatic
  bitrate supervisor (`RuntimeConfig::adaptive_bitrate`) that moves between
  variants from measured source throughput. Adaptive sources work over
  local/file **and** HTTP(S) playlists when the FFmpeg build has the
  `network` feature; DASH is unsupported (`libxml2` is disabled); audio
  renditions (`EXT-X-MEDIA`) are not modeled.
- Remote sources: auth headers/timeouts/reconnect travel with the source
  (`SourceOptions`); a shared cancel token aborts stalled network opens on
  load/stop/shutdown (seeking during a stalled read is bounded by
  `rw_timeout`); the opt-in disk cache covers progressive `Range`-capable
  HTTP(S) sources — HLS segments are not cached, and no-range servers fall
  back to FFmpeg's native protocol path.

### API/operations

- Events are single-consumer per event (shared receiver); fan-out is your
  responsibility.
- Integration tests requiring real media are skipped without
  `MEDIA_PLAYBACK_TEST_MEDIA`.
- No installers or portable single-exe (FFmpeg is dynamically linked).

## Roadmap

1. **Hardware-accelerated decode** (NVDEC/D3D11VA) — currently blocked by
   `ffmpeg-next`; would require raw FFI to `AVCodecContext`.
2. **Subtitle rendering** — an overlay path in the presenters that composites
   `SubtitleCue::bitmap` and rasterizes text cues (including ASS styling);
   the scheduling half already lives in the runtime.
3. **Adaptive streaming extras** — audio renditions (`EXT-X-MEDIA`) on top of
   the existing manual/ABR variant switching, and DASH sources (blocked by the
   `libxml2`-less FFmpeg build).

## Suggested additions for a production player

- Packaging: bundle FFmpeg DLLs, add an installer, verify LGPL compliance.
- Add hardware decode (the windowed GPU YUV sampling path already exists).
- Add a subtitle overlay to the windowed/Vulkan presenter (bitmap compositing
  plus text rasterization, ideally ASS styling) or integrate a renderer.
- Broaden platform support (D3D11/Metal/wgpu presenter).
- Expand integration tests (codecs, containers, seek accuracy, long-running,
  HDR sources, multi-track selection).
- Define an API stability/compatibility plan (semver post-1.0).
