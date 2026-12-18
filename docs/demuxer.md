# Demuxer

The demuxer opens a source, probes metadata, and emits `DemuxedPacket`s. The
FFmpeg implementation lives in `src/demuxer/ffmpeg_backend.rs` and is gated by
the `ffmpeg` feature.

## Types

### `MediaSource`

```rust
pub struct MediaSource {
    pub base: Base,
    pub uri: String,
    pub stream_selection: StreamSelection,
    pub options: Box<SourceOptions>,
}

impl MediaSource {
    pub fn new(uri: impl Into<String>) -> Self;
    pub fn with_stream_selection(self, selection: StreamSelection) -> Self;
    pub fn with_options(self, options: SourceOptions) -> Self;
    pub fn stream_selection(&self) -> StreamSelection;
    pub fn options(&self) -> &SourceOptions;
}
```

`uri` is whatever FFmpeg's `avformat_open_input` accepts: a local path (quoted
paths with spaces are fine) or a protocol URI supported by the linked FFmpeg
build. See [formats.md](formats.md) for the network protocol list.

## Remote source options

`SourceOptions` (attach via `MediaSource::with_options`) carries everything a
remote source needs at open time:

```rust
SourceOptions::default()
    .with_header("Authorization", "MediaBrowser Token=\"...\"")   // HTTP headers
    .with_user_agent("my-player/1.0")
    .with_timeout(Duration::from_secs(10))                        // rw_timeout
    .with_reconnect(true)                                         // reconnect on network EOF
    .with_option("probesize", "1M")                               // raw AVOptions
    .with_cache(cache, Some("stable-item-id"))                    // opt-in disk cache
```

Behavior details:

- **Headers are never logged.** `SourceOptions`' `Debug` redacts header values,
  and remote URIs are sanitized (query strings stripped) in every event payload
  and error message, so tokens never reach logs or `LoadFailed` events.
- **Cancellation**: every load carries a cancel token shared with the runtime;
  a superseded load, `stop`, or `shutdown` flips it, and the demuxer's FFmpeg
  interrupt callback aborts a stalled network open/read promptly instead of
  wedging until the timeout fires. Superseded loads emit no `LoadFailed`.
- **Decoders**: when codec parameters are not published (no `parameters_slot`),
  the decoders' fallback opens reuse the same options, so remote sources keep
  their auth headers and timeouts.
- **Cache** (`http-cache` feature, opt-in): progressive (`Range`-capable)
  HTTP(S) sources are read through a disk block cache — 4 MiB blocks, LRU
  eviction, `ETag`/`Last-Modified` invalidation, and no credentials on disk.
  Cache keys default to a hash of the sanitized URI; pass a stable app-side id
  (e.g. a Jellyfin item/source id) to avoid duplicates when query tokens
  rotate. HLS sources bypass the cache by design (playlist-level URL options
  must propagate to child requests, which requires FFmpeg's native protocol
  layer).

## Adaptive sources (HLS)

Opening an HLS **master** playlist exposes every quality variant as its own
video stream. The demuxer surfaces them in `MediaInfo`:

- `MediaInfo::variants` — `Vec<VariantInfo>` (stream index, `BANDWIDTH` when
  FFmpeg surfaces it as the stream bit rate, resolution), one per video
  stream.
- `MediaInfo::active_variant` — index into `variants` of the currently
  selected quality.

The startup variant is the demuxer default (first video stream). Apps can
offer a quality menu and switch at any time:

```rust
runtime.switch_variant(1)?; // index into MediaInfo::variants
```

`EngineRuntime::switch_variant` reloads the same master with the variant's
video stream selected and seeks back to the current position, reusing the
standard load/seek flush chain. It emits `PlaybackEvent::VariantSwitched {
from, to }`; the follow-up `SourceInfo` carries the refreshed
`active_variant`. Switching to the active variant is a no-op; an
out-of-range index fails without touching the pipeline.

The same machinery runs automatically when the adaptive-bitrate supervisor is
enabled via `RuntimeConfig::adaptive_bitrate` (off by default):

```rust
RuntimeConfig {
    adaptive_bitrate: AdaptiveBitrateConfig::default(), // set `enabled: true`
    ..RuntimeConfig::default()
}
```

A supervisor thread samples `source_throughput_bytes_per_sec()` once per
`sample_interval` and, while playing:

- **Down**: throughput below `down_threshold` (0.8) of the active variant's
  advertised `bandwidth_bps` switches to the highest variant that fits within
  `down_headroom` (0.8) of the measured throughput. Fires immediately,
  subject to the `switch_cooldown` (10s minimum between switches).
- **Up**: throughput covering `up_threshold` (1.3) of a higher variant's
  bandwidth, sustained for `upscale_hold` (10s), switches to the highest such
  variant.

Switches are position-preserving and emit the same `VariantSwitched` event.
Variants without an advertised bandwidth are never chosen; local/file sources
usually saturate the ladder and pin the top variant.

How it works underneath:

- Demuxer seeks use `AVSEEK_FLAG_BACKWARD` and hold video packets until the
  first keyframe after a seek, so decoders always resume on a decodable
  reference frame (HLS masters can land sibling variants mid-GOP).
- The engine's seek-settle window ends on the first frame at or after
  `target - 500ms`, so playback resumes immediately even when the first
  decodable frame sits a whole GOP past the requested position (the standard
  cost of segment-aligned seeks).

Caveats:

- Network sources need an FFmpeg build with the `network` feature
  (`vcpkg install ffmpeg[network]:x64-windows`). The
  `--doctor` probe reports what the linked build supports.
- VOD playlists only; live (sliding-window) playlists have no stable
  timeline to switch within.
- Audio renditions (`EXT-X-MEDIA` groups) are not modeled: each variant's
  muxed audio is used as-is, and video-only variants yield video-only
  playback.
- Switching snaps to keyframes, so the effective resume position can differ
  from the requested one by up to one GOP.

### `StreamSelection`

```rust
pub struct StreamSelection {
    pub video: Option<usize>,
    pub audio: Option<usize>,
    pub subtitle: Option<usize>,
}
```

`None` (the default) picks the first stream of that kind. `Some(index)` names
a container stream index and is honored when a stream of the matching kind
carries that index; otherwise the demuxer falls back to the first stream of
that kind. The selection travels with the `MediaSource`, so it also survives
the reopen that seeks perform.

At load time the selection is set through
`MediaSource::with_stream_selection`; after loading it can be changed with
`EngineRuntime::switch_streams(selection)` (runtime track switching). Merge
semantics apply there: kinds left at `None` keep their current selection, and
to reset a kind to the demuxer default you pass its first container index
from `MediaInfo::streams` explicitly. Requested indices are validated against
the probed stream list (an unknown index or a kind/index mismatch fails
without touching the pipeline). A no-op request does nothing; a real switch
reloads the source with the merged selection, seeks back to the current
position, and emits `PlaybackEvent::TracksSwitched { from, to }` with the
full selections before and after.

### `DemuxedPacket`

```rust
pub struct DemuxedPacket {
    pub base: Base,
    pub source_uri: Arc<str>,
    pub stream_kind: StreamKind,
    pub stream_index: usize,
    pub pts: Option<MediaTime>,
    pub dts: Option<MediaTime>,
    pub duration: Option<Duration>,
    pub payload: Vec<u8>,
}
```

Payloads are copied out of FFmpeg and truncated to
`FfmpegDemuxerConfig::max_packet_size_bytes` if larger.

### Control

```rust
pub enum DemuxControl {
    Load { source: MediaSource },
    Play,
    Pause,
    Seek { target: MediaTime, epoch: u64 },
    ResumeAfterSeek,
    Stop,
    Shutdown,
}
```

`Seek` also puts the demuxer into a packet hold: nothing is emitted until
`ResumeAfterSeek` arrives. The runtime flushes the downstream pipeline between
the two controls, so post-seek packets can never race the flushes and lose the
keyframe the decoders need. While paused, releasing the hold lets the demuxer
emit just enough packets to satisfy the pending seek target (paused
scrubbing), then it parks again.

### Worker trait

```rust
pub trait DemuxerWorker: Send + 'static {
    fn run(
        self: Box<Self>,
        control_rx: Receiver<DemuxControl>,
        packet_tx: Sender<DemuxedPacket>,
        event_sink: EventSink,
    ) -> Result<()>;
}
```

`NoopDemuxer` consumes controls and emits nothing.

## `FfmpegDemuxer`

```rust
pub struct FfmpegDemuxerConfig {
    pub idle_wait: Duration,              // 3 ms
    pub max_packet_size_bytes: usize,     // 8 MiB
    pub parameters_slot: Option<ParametersSlot>,
}
```

Construct with `FfmpegDemuxer::new(config)` or `FfmpegDemuxer::default()`.

### Behavior

- **Load**: opens the source with `ffmpeg::format::input`, probes metadata,
  publishes stream parameters (if a slot is wired), and emits
  `PlaybackEvent::SourceInfo`. Failures emit `LoadFailed` and clear the input.
- **Play**: reads packets in a loop. Only the selected video, audio, and
  subtitle streams are forwarded (one per kind; see `StreamSelection`);
  other streams and extra tracks are skipped. A second audio track would
  otherwise be mixed into the single audio sink and halve the playback clock.
- **EOF**: emits `PlaybackEvent::Ended` and stops reading.
- **Pause**: stops reading until `Play` again.
- **Seek**: reopens the source and seeks to the keyframe at or before the
  target (`input.seek(target, i64::MIN..target)`). Packets with PTS before the
  target are dropped until the target is reached. Seek failures emit
  `LoadFailed`.
- **Stop**: drops the open input and clears seek state.
- **Shutdown**: exits the worker.

Seeking is keyframe-based and backward-oriented: reaching an exact frame
requires decoding forward from the preceding keyframe.

### Metadata probing

`probe_media_info` reads directly from the open input:

- Duration in microseconds when the container reports a positive duration.
- Selected video stream: `width`, `height`, codec name, frame rate
  (`avg_frame_rate`, falling back to `rate`).
- Selected audio stream: `sample_rate`, channel count
  (`ch_layout.nb_channels`), codec name.
- `streams`: every video/audio/subtitle stream with codec name and container
  `language`/`title` metadata tags (when present).

Access to width/height/sample rate goes through the raw
`AVCodecParameters` because `ffmpeg-next` does not expose them on `Parameters`.

### Time bases

Packet PTS/DTS are converted to `MediaTime` (microseconds) using the stream time
base. Invalid/non-finite conversions become `None`. The time base is also
published to the `ParametersSlot` so decoders can construct contexts without
reopening.

## Writing a custom demuxer

Implement `DemuxerWorker` and pass it via
`EngineBuilder::with_backends(...)`. Contract:

1. Respond to `Load` by opening the source and emitting `SourceInfo` or
   `LoadFailed` through the `EventSink`.
2. Forward packets split by `StreamKind`, with `source_uri` set to the current
   source (the dispatcher drops packets whose `source_uri` is stale).
3. Emit `Ended` at EOF.
4. Honor `Pause`, `Seek`, `Stop`, and `Shutdown`.

See the `ProbeDemuxer` test in `src/engine/runtime.rs` for a minimal example.
