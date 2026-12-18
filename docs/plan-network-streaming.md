# Plan: Network Streaming + Generic Pipeline Cache

This plan enables reliable remote playback (`http://`/`https://`) in the media playback
engine: FFmpeg with network/TLS, authenticated source options, responsive
cancellation/timeouts, a generic opt-in disk cache for progressive sources, and
authenticated HLS. It is scoped **engine-first**; the Jellyfin client/UI layer is a
follow-up plan. Playback strategy remains **DirectPlay first, HLS fallback**.

---

## 1. Background findings

These facts were verified against the local vcpkg tree, `ffmpeg-next` 9.1 sources,
this repo's engine code, CI workflows, and libavformat's `hls.c`.

### 1.1 FFmpeg build (vcpkg)

- Local vcpkg FFmpeg 9.1 (port-version 2) currently reports
  `CONFIG_NETWORK 0`, `CONFIG_HTTP_PROTOCOL 0`, `CONFIG_HTTPS_PROTOCOL 0`,
  `CONFIG_TCP_PROTOCOL 0`, `CONFIG_TLS_PROTOCOL 0`.
  `CONFIG_HLS_DEMUXER 1`, `CONFIG_DASH_DEMUXER 0` (needs libxml2),
  `CONFIG_CACHE_PROTOCOL 1`, `CONFIG_CRYPTO_PROTOCOL 1`.
- The `network` feature exists on the port; on Windows it links TLS via **schannel**
  (no OpenSSL dependency, no extra runtime DLLs). macOS uses SecureTransport the
  same way unless the `openssl` feature is chosen.
- **Doc bug to correct:** docs/doctor currently recommend
  `vcpkg install ffmpeg[core,network]:x64-windows`. `core` *disables* the default
  feature set, which would drop `avcodec`/`avformat`/etc. The correct invocation is
  `vcpkg install ffmpeg[network]:x64-windows` (defaults retained + network), or an
  explicit list (`avcodec,avdevice,avfilter,avformat,swresample,swscale,network`).
- CI/release both build FFmpeg from vcpkg revision
  `ba33ef1a2fb3c6519e819cd767bb8fd1677f1323` with cache key
  `vcpkg-ffmpeg-x64-windows-v4-ba33ef1` and plain `ffmpeg:x64-windows`:
  - `Video Rendering Pipeline/.github/workflows/ci.yml`
  - `Era/.github/workflows/release.yml`
  Both must bump the cache key (e.g. `v5-network`) and install
  `ffmpeg[network]:x64-windows`.
- Era's installer bundles all DLLs from the vcpkg `bin` dir
  (`Era/packaging/build-installer.ps1`), so schannel-based TLS needs no packaging
  change; verify after the rebuild.

### 1.2 Engine architecture (current state)

- `MediaSource` (`src/demuxer/mod.rs:17`) carries `base`, `uri`,
  `stream_selection`. All call sites use `MediaSource::new(uri)`; there are no
  external struct literals, so adding fields is safe at v0.1.
- `FfmpegDemuxerConfig` (`src/demuxer/ffmpeg_backend.rs:16`) has `idle_wait`,
  `max_packet_size_bytes`, `parameters_slot`.
- `ActiveInput::open` (`ffmpeg_backend.rs:412`) calls
  `ffmpeg::format::input(&*source_uri)` with no options, no interrupt, no custom
  I/O. It reopens at `:445` (failed video-start rewind) and `:477`
  (`reopen()` after failed seek). Every reopen needs the same options.
- `scan_video_start` reads at most `VIDEO_START_MAX_PACKETS = 512` packets /
  `VIDEO_START_MAX_LEAD_MICROS = 5_000_000`; `SEEK_PRIME_LEAD_MICROS = 1_000_000`.
  Bounds already exist, so remote probing is bounded.
- The demuxer runs a single loop; `apply_control` is only reached between reads.
  **While an open or read is blocked, `Stop`/`Shutdown` cannot be processed** —
  cancellation must therefore be delivered via FFmpeg's interrupt callback.
- `EngineControl::load` (`src/engine/runtime.rs:1206`) order:
  `EngineCommand::Load` → `DemuxControl::Stop` → seek-epoch bump → decoder/audio
  flushes → `drain_decoded_video()` → `DemuxControl::Load { source }`.
- `DecoderControl::SetSource` (`src/decoder/mod.rs:236`) only carries
  `source_uri`. Decoders **reopen the source themselves** when
  `parameters_slot` is absent — video `ffmpeg_backend.rs:756`, audio `:1146`,
  subtitle `:1934`. Era/full-stack uses the parameters slot, but custom wiring
  without a slot would silently bypass new source options unless propagated.
- `RuntimeConfig` (`src/engine/runtime.rs:100`) has no cache-related fields.
  The subtitle scheduler keeps an 8 MiB cue-retention budget; the Era thumbnailer
  (`Era/src/thumbnail.rs:47`) opens its own `format::input(source)`.
- Docs currently state network is disabled: `docs/formats.md:89`
  (`CONFIG_NETWORK 0`, protocol list), `docs/limitations.md:31` and `:40`,
  `:119-126`, and `:150`. `src/main.rs` `ffmpeg_capability_check`
  (`src/main.rs:306`) checks `--enable-network` in `avformat_configuration()` plus
  the `hls` demuxer and prints the incorrect `[core,network]` install command.

### 1.3 `ffmpeg-next` 9.1 APIs available

- `format::input_with_dictionary` (`format/mod.rs:176`),
  `input_with_interrupt` (`:202`),
  `input_with_interrupt_and_dictionary` (`:232`): pass URL options
  (`headers`, `user_agent`, `timeout`, `rw_timeout`, `reconnect*`, …) and install
  the `AVIOInterruptCB` used by avformat's protocol layer.
- `format::input_from_stream_with_interrupt` (`:288`): custom `AVIOContext` I/O.
- `StreamIo` (`format/context/stream_io.rs`):
  - `from_read_seek<T: Read + Seek + Send + 'static>` (`:98`),
    `from_read_seek_with_capacity` (`:118`), default buffer 32 KiB.
  - **Blocking requirement:** the wrapped stream must block; the first
    `WouldBlock`/`TimedOut` error poisons the context. `Interrupted` is retried.
  - The interrupt callback is polled at the top of every read/seek attempt and
    aborts with `AVERROR_EXIT`; a canceled blocking read surfaces as
    `Error::Exit`. To resume the same context, re-arm the token and seek
    (seekable streams) or call `context::Input::clear_interrupt`.

### 1.4 HLS option propagation (libavformat `hls.c`)

- `open_url` copies the parent's URL options
  (`av_dict_copy(&tmp, *opts, 0)` / `opts2`, lines ~873-874), and
  `ffio_copy_url_options` propagates `headers`/`user_agent`-style options from the
  master-playlist open to every child playlist/segment request.
- Nested opens go through `s->io_open` (lines ~888/892/1008); a custom `io_open`
  disables HLS persistent connections (`http_persistent`, ~2494-2501).
- Consequence: authenticated HLS works with native FFmpeg URL opens. A **custom
  AVIO cache at the top level would NOT propagate URL options to HLS child
  requests** — HLS must stay on the native path (or be excluded from the cache).

---

## 2. Implementation plan

### Phase 0 — Rebuild FFmpeg with network/TLS

Goal: a network-enabled FFmpeg build locally and in CI, with verification.

1. Rebuild locally, retaining defaults:
   ```powershell
   vcpkg install "ffmpeg[network]:x64-windows" --recurse
   ```
   Do **not** use `ffmpeg[core,network]`. If the port still drops defaults,
   list them explicitly:
   `vcpkg install "ffmpeg[avcodec,avdevice,avfilter,avformat,swresample,swscale,network]:x64-windows"`.
2. Verify the resulting config: `CONFIG_NETWORK`, `CONFIG_HTTP_PROTOCOL`,
   `CONFIG_HTTPS_PROTOCOL`, `CONFIG_TCP_PROTOCOL`, `CONFIG_TLS_PROTOCOL` all `1`;
   `CONFIG_HLS_DEMUXER 1`; `CONFIG_CACHE_PROTOCOL 1`. Record the new protocol list
   for `docs/formats.md`.
3. Confirm schannel TLS links no extra DLLs; confirm the Era installer payload
   (`Era/packaging/build-installer.ps1`, `Era/packaging/app-pack.json`) still
   covers all av*.dll.
4. Update `src/main.rs` doctor (`ffmpeg_capability_check`, `:306`):
   - Split into two checks: adaptive demuxer (HLS) and network transport.
   - Enumerate enabled protocols with `avio_enum_protocols` (or a configuration
     string fallback) instead of only checking the `--enable-network` substring.
   - Fix the failure text to `vcpkg install ffmpeg[network]:x64-windows`.
   - Doctor should not fail solely because network is off — local playback is
     still fully functional; network absence is informational.
5. CI/release:
   - `Video Rendering Pipeline/.github/workflows/ci.yml`: install
     `ffmpeg[network]:x64-windows`; bump `VCPKG_CACHE_KEY` to `v5-network` (keep
     the revision suffix).
   - `Era/.github/workflows/release.yml`: same cache-key bump and install spec so
     shipped builds include network.
   - `scripts/ci-windows.sh` / README setup text: correct the install command.

Acceptance:
- `cargo run --features "ffmpeg audio" -- --doctor` reports network transport OK
  (or clearly informational when off).
- Local and CI builds cache correctly with the new key.
- Era installer launches and plays a local file after the rebuild.

### Phase 1 — Source options, auth, cancellation, timeouts

Goal: authenticated, interruptible, timeout-bounded remote opens through one
shared helper.

**Files:** `src/demuxer/mod.rs`, `src/demuxer/ffmpeg_backend.rs`,
`src/engine/runtime.rs`, `src/decoder/mod.rs` + `src/decoder/ffmpeg_backend.rs`,
`src/main.rs`, docs.

1. Add `SourceOptions` next to `MediaSource`:
   - `headers: Vec<(String, String)>` (e.g. `Authorization`,
     `X-Emby-Token`), `user_agent`, connect/read timeout, reconnect policy,
     `extra_options: Vec<(String, String)>` for raw AVOptions
     (`probesize`, `analyzeduration`, `http_persistent`, …),
     `cache_key: Option<String>` (Phase 2), `cache: Option<Arc<SourceCache>>`
     (Phase 2).
   - Builders: `with_header`, `with_user_agent`, `with_timeout`,
     `with_option`, `with_cache`; `Default` keeps pure-local behavior.
   - **Custom `Debug` that redacts header values** and sanitizes the source URI
     (strip query strings) in error/log messages for remote sources.
   - `MediaSource::with_options(...)`, keeping `MediaSource::new` semantics
     unchanged. `SourceOptions` compiles in all feature sets; only the HTTP
     reader/cache internals are feature-gated (see Phase 2).
2. Single open helper in the demuxer:
   - Build one `AVDictionary` per source: CRLF-joined `headers`,
     `user_agent`, `timeout`/`rw_timeout`, `reconnect`,
     `reconnect_streamed`, `reconnect_delay_max`, plus `extra_options`.
   - Use `format::input_with_interrupt_and_dictionary` for URL opens in
     `ActiveInput::open` (`:412`), the video-start-scan reopen (`:445`), and
     `reopen()` (`:477`). Store the options on `ActiveInput`.
   - For HLS masters, this path alone propagates the auth headers to child
     playlist/segment requests (`hls.c` `open_url` + `ffio_copy_url_options`) —
     add an explicit test for that (see Phase 4 tests).
3. Shared open-cancel token:
   - `EngineControl` (`src/engine/runtime.rs:413`) gains
     `open_cancel: Mutex<Arc<AtomicBool>>`.
   - `load` swaps in a fresh token and sets the previous one to `true` **before**
     sending `Stop`; `stop` and `shutdown` set the current token before queueing.
   - `DemuxControl::Load` carries the token
     (`Load { source, cancel: Arc<AtomicBool> }`; `Debug`/`Clone` derive fine).
     `apply_control`'s interrupt closure polls it, so a stalled open/read aborts
     with `Error::Exit`.
   - Suppress `LoadFailed` when the token was already set (the open was
     superseded), so rapid load/stop bursts don't emit spurious failures.
   - `ActiveInput` stores its token so `Stop`/`Shutdown` handling can flip it
     before dropping the input.
   - Scope: token covers **load/stop/shutdown**. Seeking during a stalled read is
     bounded by `rw_timeout` in v1 (see Risks); a generation-token refinement can
     make seek abort reads later.
4. Decoder fallback hardening:
   - Extend `DecoderControl::SetSource` to carry `Arc<SourceOptions>` and store
     it per source in the decoders, so the fallback reopen paths
     (`src/decoder/ffmpeg_backend.rs:756`, `:1146`, `:1934`) honor headers/
     timeouts when no `parameters_slot` is published.
   - Era uses slot-based backends, so this is compatibility hardening, not a
     blocking dependency.
5. CLI flags for manual testing (`src/main.rs`): `--header "Name: Value"`,
   `--user-agent`, `--timeout <ms>`, `--cache-dir <path>`; plumb into
   `MediaSource::with_options` for `run_cli` and `run_windowed`.
6. Security:
   - Never log header values; redacted `Debug` for `SourceOptions`.
   - Sanitize/strip query strings from remote source URIs in errors, event
     payloads, and cache metadata (Jellyfin auth via headers keeps tokens out of
     URLs anyway, but defense in depth).
   - Cache metadata never stores headers/tokens.

Acceptance:
- Local MP4/HLS trees still play (regression).
- Local HTTP test server: 401 without header, `SourceInfo` with header.
- `load` while a stalled open is in flight returns promptly (token aborts);
  no spurious `LoadFailed`.
- Reopen after failed seek still honors options (unit-observable via helper).

### Phase 2 — Generic disk cache for progressive sources

Goal: a source-agnostic, opt-in, disk-backed block cache behind a
`Read + Seek` reader, shared by playback and previews.

**New module:** `src/cache/mod.rs` (handle, always compiled) and
`src/cache/http.rs` (HTTP reader, feature-gated). Feature in `Cargo.toml`:

```toml
http-cache = ["ffmpeg", "dep:ureq", "dep:sha2"]
full-stack = ["ffmpeg", "vulkan", "audio", "http-cache"]
```

- `ureq = { version = "2", default-features = false, features = ["tls"] }`
  (same major as Era), `sha2 = "0.10"` for key hashing.
  Metadata is a small line-based text file — no serde dependency.
  Keeping this a dedicated feature avoids forcing `ureq` onto every `ffmpeg` build.

1. API:
   ```rust
   pub struct SourceCacheConfig {
       pub directory: PathBuf,
       pub max_bytes: u64,        // budget, e.g. 4 GiB
       pub block_size: usize,     // e.g. 4 MiB
       pub read_ahead_blocks: usize,
   }
   pub struct SourceCache { /* Arc handle */ }
   impl SourceCache {
       pub fn new(config: SourceCacheConfig) -> Result<Arc<Self>>;
       pub fn key_for(uri: &str) -> String;             // sha2 of sanitized URI
       pub fn reader(&self, uri: &str, options: &SourceOptions) -> Result<HttpRangeReader>;
   }
   ```
   - `MediaSource::with_cache(cache, Option<String> stable_key)`.
     Default key = `SourceCache::key_for(uri)`; apps pass a stable item/source ID
     (Jellyfin) so rotating query tokens don't duplicate entries.
   - **Cache is opt-in in the engine**; Era enables it when Jellyfin support lands.
2. `HttpRangeReader: Read + Seek`:
   - Probe with `HEAD`; if unsupported, `GET Range: bytes=0-0` to learn
     `Content-Length`/`Content-Range`.
   - Require `Accept-Ranges: bytes`; otherwise return an error so the demuxer
     falls back to the native FFmpeg path (no cache).
   - Fetch blocks with `Range: bytes=start-end`, `Accept-Encoding: identity`,
     auth headers, user agent, timeouts, redirects.
   - Handle 206 vs 200, `Content-Range`, `ETag`/`Last-Modified`; invalidate on
     validator mismatch and refetch.
   - Blocks live at `<cache>/<key>/blocks/<n>.bin`; metadata
     (`meta.txt`: version, length, block size, validators, last access).
   - Atomic writes (temp + rename); never persist headers/tokens; the stored URI
     is sanitized (no query).
   - LRU eviction on cache open/new source; never evict the active entry.
   - v1 read-ahead is a synchronous next-block prefetch; a background prefetch
     worker is a follow-up.
   - **Blocking semantics:** map HTTP timeouts to a bounded retry
     (`Interrupted`) and then a fatal error — never return `WouldBlock`/`TimedOut`
     repeatedly, which would poison the `StreamIo` context.
3. Demuxer integration:
   - For `http(s)` sources that are **not** HLS (`.m3u8`) and have a cache
     attached: `StreamIo::from_read_seek_with_capacity(reader, 256 * 1024)` +
     `input_from_stream_with_interrupt` (interrupt polls the same cancel token).
   - For `.m3u8` and range-unsupported servers: native
     `input_with_interrupt_and_dictionary` (headers propagate to HLS children).
   - Reopen/seek constructs a fresh reader over the same on-disk cache.
   - Document: HLS segments bypass the cache. A later option is intercepting
     `AVFormatContext.io_open` via raw FFI (knowing it disables HLS persistent
     connections) or a local caching proxy.
4. Optional diagnostics: cache hit/miss/bytes-served counters on
   `PipelineStats`.

Acceptance:
- Remote progressive source plays and seeks; second open re-serves from disk
  (server range-request count drops).
- ETag change invalidates; LRU respects the budget.
- No-range server falls back to native path cleanly.

### Phase 3 — Docs, doctor, CI polish

- `docs/formats.md`: protocol list per the new build; remove the
  `CONFIG_NETWORK 0` block; keep a "verifying support" section.
- `docs/limitations.md`: network row, adaptive-streaming rows (`:119-126`),
  suggested additions (`:150`).
- `docs/demuxer.md`: `SourceOptions`, auth headers, interruption, cache opt-in,
  HLS cache exclusion.
- `docs/architecture.md` / `docs/engine.md`: source/cache layer description.
- `docs/cli.md` / `README.md`: new CLI flags and `ffmpeg[network]` install text.
- `docs/testing.md`: local HTTP server test harness description.
- `Era` packaging note: schannel means no new DLLs; verify the installer after
  the rebuild.

### Phase 4 — Tests

All network tests use a **std-only local HTTP server helper** (a `TcpListener`
implementing HEAD/GET/Range/ETag/auth/stall) — no new dev-dependency, consistent
with the existing fixture style in `tests/adaptive_streaming.rs`. Reuse the
existing MPEG-2/MPEG-TS segment encoder for media payloads.

| Test | Asserts |
| --- | --- |
| local MP4/T regression | Local playback unchanged (regression guard). |
| remote progressive, range | Open/play/seek over HTTP with ranges; correct `Range` requests. |
| cache reuse | Second open of the same source serves from disk (fewer server range hits). |
| auth header | 401 without header → `LoadFailed`; with header → `SourceInfo`. |
| stalled open cancel | `load` against a silent server, then `stop`/`shutdown` completes promptly (token abort). |
| timeout | Read timeout surfaces as a recoverable read error, not a hang. |
| no-range fallback | Server without `Accept-Ranges` → native path, no cache. |
| ETag invalidation | Validator mismatch triggers refetch. |
| LRU eviction | Budget respected; active entry never evicted. |
| HLS over HTTP + auth | Master **and** segments both require the header; variant switch works (proves `hls.c` propagation). |
| decoder fallback options | Without `parameters_slot`, fallback reopen honors headers (unit-observable). |

Gate network-dependent tests on the doctor-style capability probe and skip with a
clear message if the FFmpeg build lacks network (keeps CI green for
network-less local builds during the transition).

---

## 3. Out of scope (later plan)

- Jellyfin API client, auth storage/refresh, library browsing, queue/playlist
  model, progress reporting, server image thumbnails, external subtitle
  downloads.
- HLS segment disk caching (via `io_open` FFI interception or a caching proxy),
  `EXT-X-MEDIA` audio renditions, DASH.
- Era UI changes beyond keeping compilation intact.
- Seek-time read aborts (generation token) — v1 bounds these with `rw_timeout`.

## 4. Risks / decisions

- **`ffmpeg[core,network]` doc bug** — corrected to `ffmpeg[network]`; CI cache
  key must be bumped in both repos or CI silently rebuilds network-less FFmpeg.
- **HLS + custom AVIO do not mix** (no header propagation to children,
  `http_persistent` disabled) — HLS is excluded from the cache path; only
  authenticated native HLS is guaranteed.
- **Custom `StreamIo` requires blocking streams**; `WouldBlock`/`TimedOut`
  poison the context — the reader must translate HTTP timeouts into bounded
  retries then fatal errors.
- **`DecoderControl::SetSource` churn** — extended to carry options so
  slot-less backends keep working with remote sources.
- **Cache is opt-in** with a dedicated `http-cache` feature so plain `ffmpeg`
  builds don't gain an HTTP-client dependency silently.
- **Seek responsiveness on stalled reads** is bounded by `rw_timeout` in v1;
  a follow-up can abort reads on seek with a generation token.
- **Security**: redacted `Debug`, sanitized URIs, no persisted tokens, stable
  app-provided cache keys to avoid tokenized-URL duplication.

## 5. Verification checklist

1. `vcpkg install "ffmpeg[network]:x64-windows"`; `--doctor` shows network +
   HLS; config flags verified.
2. `cargo clippy --features full-stack` / `cargo test --features "ffmpeg audio"`.
3. Local HTTP integration suite (Phase 4) green.
4. `scripts/ci-windows.sh` green with the new cache key.
5. Manual Jellyfin smoke test (engine CLI only):
   - DirectPlay: `/Videos/{id}/stream?static=true&mediaSourceId=...` with
     `--header "Authorization: MediaBrowser Token=..."`.
   - HLS fallback: Jellyfin `TranscodingUrl` (`.m3u8`) with the same headers;
     verify play/seek/variant switch.
   - Record which gaps remain (external subtitles, audio renditions) for the
     Jellyfin client/UI plan.