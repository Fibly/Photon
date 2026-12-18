# Troubleshooting

## Build errors

### `libclang.dll` not found / bindgen error

`ffmpeg-sys-next` uses bindgen, which needs libclang.

- Install LLVM: `winget install -e --id LLVM.LLVM`
- Set `LIBCLANG_PATH` to its `bin` folder (for example
  `C:\Program Files\LLVM\bin`).
- Or dot-source `scripts/dev-env.ps1`.

Verify with `cargo run -- --doctor`.

### `libavutil.pc` not found

- Ensure FFmpeg is installed with `.pc` files.
- Set `PKG_CONFIG_PATH` to the folder(s) containing `libavutil.pc`, usually:
  - `<vcpkg>\installed\x64-windows\lib\pkgconfig`
  - `<vcpkg>\installed\x64-windows\debug\lib\pkgconfig`
- Ensure `pkg-config` is on `PATH` (choco: `pkgconfiglite`, or MSYS2).
- Run `--doctor` to see which path it checks.

### Feature not compiled in

Building without `ffmpeg audio` prints a hint and does nothing. Build with:

```powershell
cargo run --features "ffmpeg audio" -- "video.mp4"
```

### Edition 2024 / Rust version

The crate requires Rust 1.85+ (`rust-version = "1.85"`). Update the toolchain.

## Runtime errors

### `Failed to load DLL` / `avcodec-63.dll not found` / `0xc0000135`

The executable cannot find the FFmpeg DLLs on `PATH`.

```powershell
. .\scripts\dev-env.ps1
# or per-process:
$env:PATH = "C:\Users\Alpha\vcpkg\installed\x64-windows\bin;$env:PATH"
```

If you installed the binary elsewhere, either add the DLL directory to `PATH`
for the process or use a shim that sets `PATH` before launching (see
[getting-started.md](getting-started.md#installing-as-a-shell-command)).

### Window opens but stays black

- Check stderr for Vulkan/present errors.
- Ensure the driver's `vulkan-1.dll` loads: `cargo run -- --doctor`.
- The presenter requires a Win32 window handle; other platforms error.
- Try silent audio (`MEDIA_PLAYBACK_NULL_AUDIO=1`) to rule out audio init.

### `windowed Vulkan output currently requires a Win32 window handle`

The Vulkan presenter is Win32-only. Use `LatestFrameRenderer` + your own
presenter, or the offscreen `RgbaConverter`, on other platforms.

### Audio device errors / no sound

- `list_output_devices()` to confirm the device name.
- Some devices do not expose F32 output; the sink rejects them. Select another
  device or use silent playback.
- `EngineRuntime::set_volume`/`set_muted` may be at zero/muted.
- With `MEDIA_PLAYBACK_NULL_AUDIO` set, playback is intentionally silent.
- The windowed player falls back to silent playback if audio init fails and
  prints the reason to stderr.

### Audio out of sync / video stutter

- The audio clock drives pacing when CPAL is active. If decode is too slow, the
  engine drops late frames.
- Check `pipeline_stats()`: full decoder queues mean decode-bound; empty demux
  queue while playing means source-bound.
- Debug builds are still real-time at 1080p60 per the README, but release is
  recommended.

### `play()` fails with `InvalidStateTransition`

From `Idle`, only `load`, `stop`, and `shutdown` are valid. Call `load()` first
(which transitions to `Loading`), then `play()`. After `stop()` you must
`load()` again.

### Load appears to succeed but nothing plays

`load()` only enqueues. Watch for `PlaybackEvent::SourceInfo` (success) or
`LoadFailed` (failure), or poll `media_info()`.

### Network URL does not work

Remote playback needs an FFmpeg build with the `network` feature (vcpkg:
`vcpkg install ffmpeg[network]:x64-windows`). Run `--doctor` — it enumerates
the compiled protocol handlers (`http`, `https`, `tcp`, `tls`, ...) and is the
authoritative check. If protocols are present but the source still fails:

- Auth: pass headers via `--header "Name: Value"` or `MediaSource::with_options`
  (see [demuxer.md](demuxer.md#remote-source-options)); a 401 surfaces as
  `LoadFailed`.
- Timeouts: `--timeout <millis>` bounds stalled connections; superseded loads
  are canceled via the interrupt token and emit no `LoadFailed`.

See [formats.md](formats.md#network-and-protocols).

### Subtitles missing

- Cues are scheduled against the playback clock: `SubtitleCue` fires only
  while the cue window covers the current position. If your demo exits on
  `Ended`, note the demuxer reaches EOF before the last cue on text-only
  sources — keep observing briefly afterwards (see
  [events.md](events.md#draining-after-ended)).
- Bitmap subtitles (PGS/DVD/DVB) decode into `SubtitleCue::bitmap` (RGBA);
  the engine does not composite them into video frames — blend them yourself.
- Verify cues arrive via `PlaybackEvent::SubtitleCue`, or poll
  `EngineRuntime::active_subtitle()`.
- Check the stream is selected (`StreamSelection.subtitle`, first subtitle
  stream by default).

### HDR looks washed out

The built-in converter tone-maps HDR10/HLG to SDR by default. If output still
looks wrong:

- Confirm the frame reports `color_transfer: Hdr10`/`Hlg` (the demuxer's
  side data must carry the transfer characteristic; some files are untagged
  and decode as `Sdr`).
- Check that `ToneMappingMode::Clip` is **not** set in `RgbaConfig` /
  `VulkanPresentConfig` — it bypasses tone mapping.
- Tone mapping uses the source peak from MaxCLL/mastering-display side data
  when present; files without it assume a 1000 cd/m² peak. Sources mastered
  brighter than 1000 cd/m² without side data clip slightly.

### 10-bit content looks banded

10-bit pixel formats are downconverted to 8-bit YUV420P. This is expected with
the current software path.

## Tests

### Integration tests are skipped

Set `MEDIA_PLAYBACK_TEST_MEDIA` to a real media file:

```powershell
$env:MEDIA_PLAYBACK_TEST_MEDIA = "C:\media\sample.mp4"
cargo test --features ffmpeg --test playback_integration
```

### CI script fails locally

It needs Git Bash, `VCPKG_ROOT`, LLVM at `C:\Program Files\LLVM\bin`, and an
installed `ffmpeg:x64-windows` triplet. See
[getting-started.md](getting-started.md).

## Performance

### High CPU usage

- The windowed presenter converts on the GPU, but decode is still software-side;
  high CPU often means decode/demux is the bottleneck.
- The offscreen `RgbaConverter` path is CPU-side; use `ScalingMode::Nearest`
  there for the cheapest conversion.
- Use `--release`.
- Avoid a slow presenter; with `LatestFrameRenderer` only the newest frame is
  kept, so a slow UI does not accumulate frames.

### Seeking is slow

Seeks are backward keyframe seeks; reaching an exact frame decodes forward from
the preceding keyframe. Long GOPs make this slower.
