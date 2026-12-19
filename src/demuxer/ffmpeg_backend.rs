use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use ffmpeg_next as ffmpeg;

use crate::{
    codec_parameters::{ParametersSlot, StreamKey, StreamParameters},
    core::{Base, MediaTime, StreamKind},
    error::{EngineError, Result},
    events::{AudioStreamInfo, EventSink, MediaInfo, PlaybackEvent, StreamInfo, VariantInfo, VideoStreamInfo},
};

use super::{
    DemuxControl, DemuxedPacket, DemuxerWorker, MediaSource, SourceOptions, StreamSelection,
    is_remote_uri, sanitize_source_uri,
};

#[derive(Debug, Clone)]
pub struct FfmpegDemuxerConfig {
    pub idle_wait: Duration,
    pub max_packet_size_bytes: usize,
    /// When set, each successful load publishes per-stream codec parameters
    /// (and time bases) so decoders can build contexts without reopening the
    /// source.
    pub parameters_slot: Option<ParametersSlot>,
}

impl Default for FfmpegDemuxerConfig {
    fn default() -> Self {
        Self {
            idle_wait: Duration::from_millis(3),
            max_packet_size_bytes: 8 * 1024 * 1024,
            parameters_slot: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct FfmpegDemuxer {
    config: FfmpegDemuxerConfig,
}

impl FfmpegDemuxer {
    pub fn new(config: FfmpegDemuxerConfig) -> Self {
        Self { config }
    }
}

impl Default for FfmpegDemuxer {
    fn default() -> Self {
        Self::new(FfmpegDemuxerConfig::default())
    }
}

impl DemuxerWorker for FfmpegDemuxer {
    fn run(
        self: Box<Self>,
        control_rx: Receiver<DemuxControl>,
        packet_tx: Sender<DemuxedPacket>,
        event_sink: EventSink,
    ) -> Result<()> {
        ffmpeg::init()
            .map_err(|err| backend_error(format!("failed to initialize ffmpeg: {err}")))?;

        let mut active_input: Option<ActiveInput> = None;
        let mut playing = false;
        let mut seek_target: Option<MediaTime> = None;
        let mut seek_epoch: u64 = 0;
        // Set by `Seek`, cleared by `ResumeAfterSeek` (and Stop/Load): the
        // demuxer emits nothing while held, so the runtime's synchronous
        // flush chain always operates on a quiet pipeline. Without this,
        // post-seek packets could race the flushes and lose the keyframe
        // the decoders need, freezing the picture until the next one.
        let mut hold_packets = false;
        let read_errors = crate::error::ErrorLogger::default();

        loop {
            match control_rx.try_recv() {
                Ok(control) => {
                    if apply_control(
                        control,
                        &mut active_input,
                        &mut playing,
                        &mut seek_target,
                        &mut seek_epoch,
                        &mut hold_packets,
                        &event_sink,
                        &self.config.parameters_slot,
                    )? {
                        return Ok(());
                    }
                    continue;
                }
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => {
                    return Err(EngineError::ChannelDisconnected {
                        channel: "demux control channel",
                    });
                }
            }

            // Park while no packets should be emitted: held (mid-seek flush),
            // paused without a pending seek, or with no source at all. A
            // pending seek target while paused means paused scrubbing: the
            // demuxer emits exactly the packets needed to satisfy the seek
            // so the target frame gets decoded and rendered, then parks.
            if hold_packets || (!playing && seek_target.is_none()) {
                match control_rx.recv_timeout(self.config.idle_wait) {
                    Ok(control) => {
                        if apply_control(
                            control,
                            &mut active_input,
                            &mut playing,
                            &mut seek_target,
                            &mut seek_epoch,
                            &mut hold_packets,
                            &event_sink,
                            &self.config.parameters_slot,
                        )? {
                            return Ok(());
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => {
                        return Err(EngineError::ChannelDisconnected {
                            channel: "demux control channel",
                        });
                    }
                }
                continue;
            }

            let Some(active) = active_input.as_mut() else {
                playing = false;
                seek_target = None;
                continue;
            };

            let packet = match active.next_packet(self.config.max_packet_size_bytes, seek_epoch) {
                Ok(Some(packet)) => packet,
                Ok(None) => {
                    // A pending seek target can never be satisfied at EOF;
                    // leaving it armed would defeat the park below (the
                    // demuxer would spin None -> Ended forever).
                    seek_target = None;
                    playing = false;

                    // Tell the decoders to flush their buffered tail in
                    // stream order. FFmpeg's frame-threaded decoders hold the
                    // last frames (often ~0.5s) internally until they see
                    // AVERROR_EOF; dropping straight to `Ended` leaves the
                    // final frame stuck behind the decoder.
                    let mut pending = Some(DemuxedPacket {
                        base: Base::new(),
                        source_uri: active.source_uri.clone(),
                        stream_kind: StreamKind::Video,
                        stream_index: 0,
                        pts: None,
                        dts: None,
                        duration: None,
                        payload: Vec::new(),
                        end_of_stream: true,
                        seek_epoch,
                    });
                    let mut send_ended = true;
                    while let Some(packet) = pending.take() {
                        match packet_tx.send_timeout(packet, Duration::from_millis(10)) {
                            Ok(()) => break,
                            Err(crossbeam_channel::SendTimeoutError::Timeout(returned)) => {
                                pending = Some(returned);
                                match control_rx.try_recv() {
                                    Ok(control) => {
                                        let abort_marker = matches!(
                                            &control,
                                            DemuxControl::Load { .. }
                                                | DemuxControl::Seek { .. }
                                                | DemuxControl::Stop
                                        );
                                        if apply_control(
                                            control,
                                            &mut active_input,
                                            &mut playing,
                                            &mut seek_target,
                                            &mut seek_epoch,
                                            &mut hold_packets,
                                            &event_sink,
                                            &self.config.parameters_slot,
                                        )? {
                                            return Ok(());
                                        }
                                        if abort_marker {
                                            send_ended = false;
                                            pending = None;
                                        }
                                    }
                                    Err(TryRecvError::Empty) => {}
                                    Err(TryRecvError::Disconnected) => {
                                        return Err(EngineError::ChannelDisconnected {
                                            channel: "demux control channel",
                                        });
                                    }
                                }
                            }
                            Err(crossbeam_channel::SendTimeoutError::Disconnected(_)) => {
                                return Err(EngineError::ChannelDisconnected {
                                    channel: "demux -> dispatch packet channel",
                                });
                            }
                        }
                    }
                    if send_ended {
                        event_sink.send(PlaybackEvent::Ended);
                    }
                    continue;
                }
                Err(read_err) => {
                    // A read error (corrupt packet, IO hiccup) must not kill
                    // the demuxer thread and with it the whole pipeline: log
                    // it, yield briefly so a persistent failure cannot
                    // hot-spin, and keep the session alive.
                    read_errors.report(&format!(
                        "demux read from '{}' failed (continuing): {read_err}",
                        sanitize_source_uri(&active.source_uri)
                    ));
                    thread::sleep(Duration::from_millis(2));
                    continue;
                }
            };

            if let Some(target) = seek_target {
                let packet_pts = packet.pts.unwrap_or(MediaTime::ZERO);
                // Video packets before the target are still sent: the
                // decoder needs the keyframe and its reference chain to
                // decode anything after the seek (dropping them makes HEVC
                // fail with "Could not find ref with POC" and grind through
                // undecodable frames). The engine hides pre-target video
                // frames instead. Audio/subtitle frames are independent, so
                // they are skipped up to the target.
                if packet.stream_kind != StreamKind::Video
                    && packet_pts.as_micros() < target.as_micros()
                {
                    continue;
                }
                // The seek is satisfied only once the read has led the
                // target by [`SEEK_PRIME_LEAD_MICROS`]: codecs reorder
                // output through a multi-frame buffer, so the frame at the
                // target is emitted only after later packets are decoded
                // too. Only a video packet clears the pending seek (audio
                // interleaving must not end the read burst before the video
                // reference chain made it out); sources without a selected
                // video stream satisfy the seek on their first at/after
                // packet.
                let satisfies = packet_pts.as_micros()
                    >= target.as_micros() + SEEK_PRIME_LEAD_MICROS;
                let clears_seek =
                    satisfies && (packet.stream_kind == StreamKind::Video
                        || active.selected.video.is_none());
                if clears_seek {
                    seek_target = None;
                }
            }

            // Supervised send: never park on a full packet channel without
            // watching the control channel, or a burst of post-seek packets
            // could keep a queued Seek/Pause/Stop waiting for seconds.
            let mut packet = packet;
            loop {
                match packet_tx.send_timeout(packet, Duration::from_millis(10)) {
                    Ok(()) => break,
                    Err(crossbeam_channel::SendTimeoutError::Timeout(returned)) => {
                        packet = returned;
                        match control_rx.try_recv() {
                            Ok(control) => {
                                let stop = apply_control(
                                    control,
                                    &mut active_input,
                                    &mut playing,
                                    &mut seek_target,
                                    &mut seek_epoch,
                                    &mut hold_packets,
                                    &event_sink,
                                    &self.config.parameters_slot,
                                )?;
                                // Seek/Pause take effect immediately: drop
                                // the in-flight packet (it is stale from the
                                // pre-control position) and re-evaluate the
                                // loop gates.
                                if stop {
                                    return Ok(());
                                }
                                break;
                            }
                            Err(TryRecvError::Empty) => {}
                            Err(TryRecvError::Disconnected) => {
                                return Err(EngineError::ChannelDisconnected {
                                    channel: "demux control channel",
                                });
                            }
                        }
                    }
                    Err(crossbeam_channel::SendTimeoutError::Disconnected(_)) => {
                        return Err(EngineError::ChannelDisconnected {
                            channel: "demux -> dispatch packet channel",
                        });
                    }
                }
            }
        }
    }
}

/// Active stream selection, mirroring [`probe_media_info`]. Demuxing every
/// audio stream would feed multiple overlapping timelines into the single
/// audio sink, which drains the ring at twice the intended rate.
#[derive(Debug, Clone, Copy, Default)]
struct SelectedStreams {
    video: Option<usize>,
    audio: Option<usize>,
    subtitle: Option<usize>,
}

impl SelectedStreams {
    fn from_input(input: &ffmpeg::format::context::Input, selection: &StreamSelection) -> Self {
        let available: Vec<(usize, ffmpeg::media::Type)> = input
            .streams()
            .filter(|stream| !stream.disposition().contains(ffmpeg::format::stream::Disposition::ATTACHED_PIC))
            .map(|stream| (stream.index(), stream.parameters().medium()))
            .filter(|(_, medium)| map_stream_kind(*medium).is_some())
            .collect();

        Self::resolve(selection, &available)
    }

    /// Applies an explicit selection over the available streams. A requested
    /// index that does not name a stream of the matching kind falls back to
    /// the first stream of that kind; kinds with no stream stay `None`.
    fn resolve(requested: &StreamSelection, available: &[(usize, ffmpeg::media::Type)]) -> Self {
        let pick = |want: Option<usize>, medium: ffmpeg::media::Type| -> Option<usize> {
            if let Some(index) = want {
                if available
                    .iter()
                    .any(|(index_available, kind)| *index_available == index && *kind == medium)
                {
                    return Some(index);
                }
            }

            available
                .iter()
                .find(|(_, kind)| *kind == medium)
                .map(|(index, _)| *index)
        };

        Self {
            video: pick(requested.video, ffmpeg::media::Type::Video),
            audio: pick(requested.audio, ffmpeg::media::Type::Audio),
            subtitle: pick(requested.subtitle, ffmpeg::media::Type::Subtitle),
        }
    }

    fn includes(&self, kind: StreamKind, index: usize) -> bool {
        let selected = match kind {
            StreamKind::Video => self.video,
            StreamKind::Audio => self.audio,
            StreamKind::Subtitle => self.subtitle,
        };
        selected == Some(index)
    }
}

struct ActiveInput {
    source_uri: Arc<str>,
    input: ffmpeg::format::context::Input,
    selected: SelectedStreams,
    selection: StreamSelection,
    /// Transport options (auth headers, timeouts, reconnect, cache) the
    /// source was opened with. Every reopen must reuse them.
    options: Arc<SourceOptions>,
    /// Shared cancel token; polled by the FFmpeg interrupt callback so a
    /// superseded load/stop/shutdown aborts a stalled open or read.
    cancel: Arc<AtomicBool>,
    /// PTS of the selected video stream's first packet, when it is later
    /// than the container start. Recordings commonly begin with
    /// audio-only lead-in (or a late first keyframe): the earliest decodable
    /// video frame sits seconds past timestamp 0, and a seek clamped only to
    /// the container start would target a position no video frame ever
    /// reaches — freezing the settle filter and paused scrubbing.
    video_start: Option<MediaTime>,
    /// Video streams still waiting for their first keyframe after a seek.
    /// Adaptive sources (HLS masters) may land some variants mid-GOP, and
    /// feeding those P-frames to a decoder without their reference chain
    /// wastes decode work and delays output until the next keyframe anyway.
    awaiting_keyframe: Vec<usize>,
    /// Raw file bytes for a single-frame still image, emitted as one synthetic
    /// packet. `image2` (chosen for e.g. `.jpg`) hands out no packet after the
    /// probe consumed the image, and `*_pipe` demuxers expose it only once, so
    /// the demuxer feeds the decoders the original bytes directly instead.
    still_image_bytes: Option<Vec<u8>>,
    /// This source is a single-frame still image. Its one packet is the whole
    /// file, so the normal packet-size cap must not split it.
    still_image: bool,
}

/// Upper bounds for the video-start scan so a pathological source (audio
/// hours long before the first video packet) cannot stall `open`.
const VIDEO_START_MAX_PACKETS: usize = 512;
const VIDEO_START_MAX_LEAD_MICROS: i64 = 5_000_000;

/// How far past a seek target the pending-seek read burst must reach before
/// the seek counts as satisfied.
///
/// H.264/HEVC decoders buffer decoded frames for B-frame reordering
/// (`has_b_frames`, commonly 8-32 frames), so the frame AT the target only
/// emerges after several *following* packets are decoded. A burst that stops
/// at the first packet at/after the target feeds the decoder the keyframe
/// and nothing else — the target frame stays trapped in the reorder buffer
/// and paused scrubbing renders nothing. Reading ~1s of lead guarantees the
/// reorder buffer flushes past the target.
const SEEK_PRIME_LEAD_MICROS: i64 = 1_000_000;

/// Buffer size for the cached-source custom AVIO context. Larger than the
/// 32 KiB default so FFmpeg's probe bursts copy fewer disk round-trips.
#[cfg(feature = "http-cache")]
const STREAM_IO_BUFFER_SIZE: usize = 256 * 1024;

/// Open failure carrying a ready-to-display message.
struct OpenError(String);

impl OpenError {
    fn message(&self) -> &str {
        &self.0
    }
}

/// Interrupt callback polling the shared cancel token: `true` aborts the
/// in-flight FFmpeg protocol open/read with `AVERROR_EXIT`.
fn make_interrupt(cancel: Arc<AtomicBool>) -> impl FnMut() -> bool + Send + 'static {
    move || cancel.load(Ordering::Relaxed)
}

/// True when a URI points at an HLS master/variant playlist. Playlists and
/// their segments must use FFmpeg's native URL protocol so playlist-level
/// URL options (auth headers, user agent) propagate to every child request;
/// a custom AVIO context at the top level does not propagate them.
#[cfg(feature = "http-cache")]
fn is_hls_uri(source_uri: &str) -> bool {
    let path = source_uri.split(['?', '#']).next().unwrap_or(source_uri);
    path.to_ascii_lowercase().ends_with(".m3u8")
}

/// Builds the AVDictionary for a native FFmpeg open: pass-through AVOptions
/// always, protocol options (auth headers, user agent, `rw_timeout`,
/// reconnect) only for remote sources.
pub(crate) fn build_protocol_dictionary(
    source_uri: &str,
    options: &SourceOptions,
) -> ffmpeg::Dictionary<'static> {
    let mut dictionary = ffmpeg::Dictionary::new();
    for (key, value) in options.extra_options() {
        dictionary.set(key, value);
    }
    if is_remote_uri(source_uri) {
        if !options.headers().is_empty() {
            let joined: String = options
                .headers()
                .iter()
                .map(|(name, value)| format!("{name}: {value}\r\n"))
                .collect();
            dictionary.set("headers", joined.trim_end_matches(['\r', '\n']));
        }
        if let Some(user_agent) = options.user_agent() {
            dictionary.set("user_agent", user_agent);
        }
        if let Some(timeout) = options.timeout() {
            dictionary.set("rw_timeout", timeout.as_micros().to_string().as_str());
        }
        if options.reconnect() {
            dictionary.set("reconnect", "1");
            dictionary.set("reconnect_streamed", "1");
            dictionary.set("reconnect_delay_max", "5");
        }
    }
    dictionary
}

/// AVDictionary for a cached-source custom AVIO open: avformat-level options
/// only (the HTTP layer is driven by the Rust reader, so protocol options
/// would be meaningless here).
#[cfg(feature = "http-cache")]
fn build_extra_dictionary(options: &SourceOptions) -> ffmpeg::Dictionary<'static> {
    let mut dictionary = ffmpeg::Dictionary::new();
    for (key, value) in options.extra_options() {
        dictionary.set(key, value);
    }
    dictionary
}

/// Opens `source_uri` honoring the source's transport options.
///
/// Remote sources get the protocol dictionary plus the shared cancel token as
/// the FFmpeg interrupt callback. When a cache is attached and the server
/// supports ranged reads, the source is read through a `Read + Seek` block
/// cache via a custom AVIO context instead of the native protocol layer.
fn open_input(
    source_uri: &str,
    options: &SourceOptions,
    cancel: &Arc<AtomicBool>,
) -> std::result::Result<ffmpeg::format::context::Input, OpenError> {
    let sanitized = sanitize_source_uri(source_uri);
    let interrupt = make_interrupt(Arc::clone(cancel));

    #[cfg(feature = "http-cache")]
    if let Some(reader) =
        cached_reader(source_uri, options, cancel, &sanitized).map_err(OpenError)?
    {
        let stream = ffmpeg::format::context::StreamIo::from_read_seek_with_capacity(
            reader,
            STREAM_IO_BUFFER_SIZE,
        )
        .map_err(|err| {
            OpenError(format!("failed to build cached stream for '{sanitized}': {err}"))
        })?;
        return ffmpeg::format::input_from_stream_with_interrupt(
            stream,
            Some(sanitized.as_str()),
            Some(build_extra_dictionary(options)),
            interrupt,
        )
        .map_err(|err| {
            OpenError(format!("failed to open media source '{sanitized}' via cache: {err}"))
        });
    }

    let dictionary = build_protocol_dictionary(source_uri, options);
    ffmpeg::format::input_with_interrupt_and_dictionary(source_uri, interrupt, dictionary)
        .map_err(|err| OpenError(format!("failed to open media source '{sanitized}': {err}")))
}

/// Returns the cache reader for a cacheable source, `None` to fall back to the
/// native protocol path (non-remote, HLS, or a server without ranged reads),
/// or an error when the probe itself failed (auth, DNS, timeouts, 4xx/5xx).
#[cfg(feature = "http-cache")]
fn cached_reader(
    source_uri: &str,
    options: &SourceOptions,
    cancel: &Arc<AtomicBool>,
    sanitized: &str,
) -> std::result::Result<Option<crate::cache::http::HttpRangeReader>, String> {
    let Some(cache) = options.cache() else {
        return Ok(None);
    };
    if !is_remote_uri(source_uri) || is_hls_uri(source_uri) {
        return Ok(None);
    }
    match crate::cache::http::maybe_cache_reader(source_uri, cache, options, cancel) {
        Ok(reader) => Ok(reader),
        Err(message) => Err(format!("cache probe failed for '{sanitized}': {message}")),
    }
}

impl ActiveInput {
    fn open(source: MediaSource, cancel: Arc<AtomicBool>) -> Result<Self> {
        let source_uri: Arc<str> = Arc::from(source.uri);
        let options = Arc::new(*source.options);
        let selection = source.stream_selection;
        let mut input = open_input(&source_uri, &options, &cancel)
            .map_err(|err| backend_error(err.message().to_string()))?;
        let selected = SelectedStreams::from_input(&input, &selection);
        // Still images are demuxed by `image2` or a per-codec `*_pipe`
        // demuxer. These hand out their single packet during the open/probe
        // and do not reliably seek back to it (avformat_seek_file reports
        // success yet the read position stays at EOF). Scanning would consume
        // that only packet, so the source ended before any decoder saw it.
        // There is nothing to discover anyway: a still starts at time zero.
        let still_image = is_still_image_demuxer(&input);
        // `image2` is the one still-image demuxer that hands out no packet at
        // all after the probe; feed those from the raw file instead. `*_pipe`
        // demuxers still yield their single packet normally.
        let is_image2 = {
            let format = input.format();
            format.name() == "image2"
        };
        // Only scan when a video stream is selected: the scan reads packets
        // (then rewinds), which would otherwise consume an entire
        // video-less source (SRT subtitles, WAV audio) without purpose.
        let video_start = if selected.video.is_some() && !still_image {
            let (read_packets, probed) = scan_video_start(&mut input, &selected);
            if read_packets {
                // The scan consumed packets; rewind to a clean read position.
                // Rewind whenever anything was read, not only when a numeric
                // start PTS was found: odd streams can expose the first video
                // packet with no PTS, and skipping the rewind would consume
                // that packet and race the source to EOF.
                if rewind_to_start(&mut input).is_err() {
                    input = open_input(&source_uri, &options, &cancel)
                        .map_err(|err| {
                            backend_error(format!(
                                "failed to reopen media source '{}' after the \
                                 video-start scan: {}",
                                sanitize_source_uri(&source_uri),
                                err.message()
                            ))
                        })?;
                }
            }
            probed
        } else if selected.video.is_some() {
            Some(MediaTime::ZERO)
        } else {
            None
        };
        let still_image_bytes = if is_image2 && selected.video.is_some() {
            std::fs::read(&*source_uri).ok()
        } else {
            None
        };
        Ok(Self {
            source_uri,
            input,
            selected,
            selection,
            options,
            cancel,
            video_start,
            awaiting_keyframe: Vec::new(),
            still_image_bytes,
            still_image,
        })
    }

    fn reopen(&mut self) -> Result<()> {
        self.input = open_input(&self.source_uri, &self.options, &self.cancel)
            .map_err(|err| {
                backend_error(format!(
                    "failed to reopen media source '{}': {}",
                    sanitize_source_uri(&self.source_uri),
                    err.message()
                ))
            })?;
        self.selected = SelectedStreams::from_input(&self.input, &self.selection);
        Ok(())
    }

    /// Format-level start time in microseconds, when positive. Containers
    /// like MPEG-TS or MP4 files with edit lists often start at a nonzero
    /// timestamp; seeks before it are rejected by `avformat_seek_file`.
    fn format_start_time_micros(&self) -> Option<i64> {
        Self::format_start_time_micros_for(&self.input)
    }

    fn format_start_time_micros_for(input: &ffmpeg::format::context::Input) -> Option<i64> {
        let raw = unsafe { (*input.as_ptr()).start_time };
        if raw > 0 {
            Some(raw)
        } else {
            None
        }
    }

    /// Earliest timestamp a seek can meaningfully land on: the later of the
    /// container start time and the selected video stream's first packet.
    fn seek_floor_micros(&self) -> Option<i64> {
        [
            self.video_start.as_ref().map(|pts| pts.as_micros()),
            self.format_start_time_micros(),
        ]
        .into_iter()
        .flatten()
        .max()
    }

    /// Seeks backward to the keyframe at or before `target` (microseconds).
    ///
    /// Seeks the already-open input directly (a reopen here would add a full
    /// open+probe round-trip to every scrub and stall arrow-key bursts). Only
    /// a failed seek falls back to a reopen, which restores the known-good
    /// start-of-file read position.
    ///
    /// The seek uses `AVSEEK_FLAG_BACKWARD`: without it the demuxer may land
    /// past the target's keyframe, and decoders then emit nothing until the
    /// next keyframe (observed on HLS/MPEG-TS, where a mid-GOP land point
    /// silenced output for the rest of the GOP and the engine's settle filter
    /// dropped everything).
    fn seek_backward(&mut self, target: MediaTime) -> Result<()> {
        // Clamp into the source timeline: seeking before start_time fails on
        // some containers and used to leave the engine settling against a
        // target position no frame ever reaches.
        let effective = match self.seek_floor_micros() {
            Some(floor) if floor > target.as_micros() => MediaTime::from_micros(floor),
            _ => target,
        };
        if seek_input_backward(&mut self.input, effective.as_micros()).is_ok() {
            // Adaptive sources may land some variant streams mid-GOP (the
            // requested variant is seeked precisely; sibling variants are
            // not). Decoding must resume from a keyframe, so hold video
            // packets until each stream delivers one.
            self.awaiting_keyframe = self.selected.video.map(|index| vec![index]).unwrap_or_default();
            return Ok(());
        }

        // Some sources reject seeks before their start time (nonzero
        // start_time, e.g. MPEG-TS). A failed avformat seek leaves the read
        // position undefined, and dropping the source here would kill
        // playback for the rest of the session; the reopen below restores
        // that known-good state and lets playback continue from the
        // beginning.
        self.reopen()
    }

    fn next_packet(
        &mut self,
        max_packet_size_bytes: usize,
        seek_epoch: u64,
    ) -> Result<Option<DemuxedPacket>> {
        // `image2` (used for most stills such as `.jpg`) exposes no packet
        // after the probe already consumed the image. Emit the original file
        // bytes once as a synthetic video packet so the decoder still sees it.
        if let Some(payload) = self.still_image_bytes.take() {
            if let Some(stream_index) = self.selected.video {
                return Ok(Some(DemuxedPacket {
                    base: Base::new(),
                    source_uri: self.source_uri.clone(),
                    stream_kind: StreamKind::Video,
                    stream_index,
                    pts: Some(MediaTime::ZERO),
                    dts: Some(MediaTime::ZERO),
                    duration: None,
                    payload,
                    end_of_stream: false,
                    seek_epoch,
                }));
            }
        }
        loop {
            let mut packets = self.input.packets();
            let Some((stream, packet)) = packets.next() else {
                return Ok(None);
            };

            let Some(stream_kind) = map_stream_kind(stream.parameters().medium()) else {
                continue;
            };

            if !self.selected.includes(stream_kind, stream.index()) {
                continue;
            }

            // After a seek, hold video packets until the stream's first
            // keyframe: packets preceding it cannot be decoded without their
            // reference chain (adaptive masters may land sibling variants
            // mid-GOP; see [`ActiveInput::awaiting_keyframe`]).
            if stream_kind == StreamKind::Video
                && self
                    .awaiting_keyframe
                    .contains(&stream.index())
            {
                if packet.is_key() {
                    self.awaiting_keyframe.retain(|index| *index != stream.index());
                } else {
                    continue;
                }
            }

            let payload = packet
                .data()
                .map(|bytes| {
                    if !self.still_image && bytes.len() > max_packet_size_bytes {
                        bytes[..max_packet_size_bytes].to_vec()
                    } else {
                        bytes.to_vec()
                    }
                })
                .unwrap_or_default();

            let time_base = stream.time_base();
            let pts = packet
                .pts()
                .and_then(|value| timestamp_to_media_time(value, time_base));
            let dts = packet
                .dts()
                .and_then(|value| timestamp_to_media_time(value, time_base));
            let duration = duration_ticks_to_std(packet.duration(), time_base);

            return Ok(Some(DemuxedPacket {
                base: Base::new(),
                source_uri: self.source_uri.clone(),
                stream_kind,
                stream_index: stream.index(),
                pts,
                dts,
                duration,
                payload,
                end_of_stream: false,
                seek_epoch,
            }));
        }
    }
}

#[allow(
    clippy::too_many_arguments,
    reason = "the loop state is a flat set of mutable locals; grouping them into a struct would add indirection without clarity"
)]
fn apply_control(
    control: DemuxControl,
    active_input: &mut Option<ActiveInput>,
    playing: &mut bool,
    seek_target: &mut Option<MediaTime>,
    seek_epoch: &mut u64,
    hold_packets: &mut bool,
    event_sink: &EventSink,
    parameters_slot: &Option<ParametersSlot>,
) -> Result<bool> {
    match control {
        DemuxControl::Load { source, cancel } => {
            *playing = false;
            *seek_target = None;
            *hold_packets = false;
            let source_uri = source.uri.clone();
            let sanitized = sanitize_source_uri(&source_uri);

            match ActiveInput::open(source, cancel.clone()) {
                Ok(active) => {
                    let info = probe_media_info(
                        &active.input,
                        &sanitize_source_uri(&active.source_uri),
                        active.video_start,
                        &active.selected,
                    );
                    if let Some(slot) = parameters_slot {
                        publish_stream_parameters(slot, &active.input, &active.source_uri);
                    }
                    *active_input = Some(active);
                    event_sink.send(PlaybackEvent::SourceInfo(info));
                }
                Err(err) => {
                    *active_input = None;
                    // A superseded open is silent noise: the runtime flipped
                    // the cancel token before queueing the newer control, so
                    // the abort is expected and its event would only confuse.
                    if !cancel.load(Ordering::Acquire) {
                        event_sink.send(PlaybackEvent::LoadFailed {
                            source: sanitized,
                            message: err.to_string(),
                        });
                    }
                }
            }
            Ok(false)
        }
        DemuxControl::PrimeVideo => {
            // Start at the first packet. Seeking here would discard useful
            // decoder state and may skip a keyframe before timestamp zero.
            if active_input.is_some() && !*playing && !*hold_packets {
                *seek_target = Some(MediaTime::ZERO);
            }
            Ok(false)
        }
        DemuxControl::Play => {
            *playing = true;
            Ok(false)
        }
        DemuxControl::Pause => {
            *playing = false;
            Ok(false)
        }
        DemuxControl::Seek { target, epoch } => {
            *seek_target = Some(target);
            *seek_epoch = epoch;
            // Hold every packet until `ResumeAfterSeek`: the runtime flushes
            // the whole downstream pipeline between the two controls, and a
            // packet emitted in between could lose the seek's keyframe.
            *hold_packets = true;
            if let Some(active) = active_input.as_mut() {
                if let Err(err) = active.seek_backward(target) {
                    let sanitized = sanitize_source_uri(&active.source_uri);
                    *active_input = None;
                    *playing = false;
                    *seek_target = None;
                    *hold_packets = false;
                    event_sink.send(PlaybackEvent::LoadFailed {
                        source: sanitized,
                        message: err.to_string(),
                    });
                }
            }
            Ok(false)
        }
        DemuxControl::ResumeAfterSeek => {
            *hold_packets = false;
            Ok(false)
        }
        DemuxControl::Stop => {
            *playing = false;
            *seek_target = None;
            *hold_packets = false;
            *active_input = None;
            Ok(false)
        }
        DemuxControl::Shutdown => Ok(true),
    }
}

/// Publishes per-stream codec parameters and time bases so decoders can build
/// contexts from the demuxer's single open instead of reopening the source.
fn publish_stream_parameters(
    slot: &ParametersSlot,
    input: &ffmpeg::format::context::Input,
    source_uri: &str,
) {
    let source_key: Arc<str> = Arc::from(source_uri);
    for stream in input.streams() {
        slot.publish(
            StreamKey {
                source_uri: source_key.clone(),
                stream_index: stream.index(),
            },
            StreamParameters::from_stream(&stream),
        );
    }
}

/// Extracts stream metadata directly from the open input, avoiding a decode
/// round-trip. Field access goes through `AVCodecParameters` because
/// `ffmpeg-next` does not expose dimensions/sample rates on `Parameters`.
///
/// The primary video/audio entries reflect the *selected* streams (which
/// matters for adaptive sources: an HLS master exposes every quality variant
/// as its own video stream, and only one is selected at a time).
fn probe_media_info(
    input: &ffmpeg::format::context::Input,
    source_uri: &str,
    video_start: Option<MediaTime>,
    selected: &SelectedStreams,
) -> MediaInfo {
    let raw_duration = input.duration();
    let duration_micros = if raw_duration > 0 {
        Some(raw_duration)
    } else {
        None
    };

    // Adaptive sources (HLS masters) expose one video stream per quality
    // variant. Each becomes a switchable variant entry.
    let is_hls = input.format().name().contains("hls");

    let mut video: Option<VideoStreamInfo> = None;
    let mut audio: Option<AudioStreamInfo> = None;
    let mut streams: Vec<StreamInfo> = Vec::new();
    let mut variants: Vec<VariantInfo> = Vec::new();

    for stream in input.streams() {
        // Album covers have a video codec but no playback timeline.
        if stream.disposition().contains(ffmpeg::format::stream::Disposition::ATTACHED_PIC) {
            continue;
        }
        let parameters = stream.parameters();
        let codec_name = parameters.id().name();
        let stream_index = stream.index();
        let medium = parameters.medium();
        let kind = match map_stream_kind(medium) {
            Some(kind) => kind,
            None => continue,
        };

        let language = stream.metadata().get("language").map(str::to_string);
        let title = stream.metadata().get("title").map(str::to_string);

        streams.push(StreamInfo {
            stream_index,
            kind,
            codec: Some(codec_name.to_string()),
            language,
            title,
        });

        let (width, height) = unsafe {
            let raw = parameters.as_ptr();
            ((*raw).width.max(0) as u32, (*raw).height.max(0) as u32)
        };

        match medium {
            ffmpeg::media::Type::Video => {
                if is_hls {
                    let bandwidth = unsafe {
                        let raw = parameters.as_ptr();
                        let bit_rate = (*raw).bit_rate;
                        u64::try_from(bit_rate).ok().filter(|value| *value > 0)
                    };
                    variants.push(VariantInfo {
                        stream_index,
                        bandwidth_bps: bandwidth,
                        width,
                        height,
                    });
                }

                if selected.video == Some(stream_index) && video.is_none() {
                    let frame_rate = rational_to_fps(stream.avg_frame_rate())
                        .or_else(|| rational_to_fps(stream.rate()));

                    video = Some(VideoStreamInfo {
                        stream_index,
                        codec: Some(codec_name.to_string()),
                        width,
                        height,
                        frame_rate,
                    });
                }
            }
            ffmpeg::media::Type::Audio => {
                if selected.audio != Some(stream_index) || audio.is_some() {
                    continue;
                }

                let (sample_rate, channels) = unsafe {
                    let raw = parameters.as_ptr();
                    (
                        (*raw).sample_rate.max(0) as u32,
                        // FFmpeg 7+ replaced `channels` with `ch_layout.nb_channels`.
                        (*raw).ch_layout.nb_channels.max(0) as u16,
                    )
                };

                audio = Some(AudioStreamInfo {
                    stream_index,
                    codec: Some(codec_name.to_string()),
                    sample_rate,
                    channels,
                });
            }
            _ => {}
        }
    }

    streams.sort_by_key(|stream| stream.stream_index);

    let active_variant = if variants.is_empty() {
        None
    } else {
        selected
            .video
            .and_then(|index| variants.iter().position(|variant| variant.stream_index == index))
    };

    MediaInfo {
        source_uri: source_uri.to_string(),
        duration_micros,
        start_time_micros: ActiveInput::format_start_time_micros_for(input),
        video_start_micros: video_start.map(|pts| pts.as_micros()),
        video,
        audio,
        streams,
        variants,
        active_variant,
    }
}

/// Whether `input` uses a still-image demuxer (`image2` or a `*_pipe`).
///
/// Those demuxers emit a single packet from the already-probed read position
/// and do not seek backward reliably, so the video-start scan must not consume
/// it.
fn is_still_image_demuxer(input: &ffmpeg::format::context::Input) -> bool {
    let format = input.format();
    let name = format.name();
    name == "image2" || name.ends_with("_pipe")
}

/// Reads forward just far enough to find the selected video stream's first
/// packet, and returns its PTS. Recordings frequently open with an
/// audio-only lead-in or a late first keyframe, so the earliest decodable
/// video frame can sit seconds past timestamp 0.
///
/// Also returns whether any packet at all was read, so the caller can restore
/// the read position even when no PTS was available (still images and odd
/// streams expose the first video packet with no timestamp).
fn scan_video_start(
    input: &mut ffmpeg::format::context::Input,
    selected: &SelectedStreams,
) -> (bool, Option<MediaTime>) {
    let mut packets = input.packets();
    let mut scanned = 0usize;
    while scanned < VIDEO_START_MAX_PACKETS {
        let Some((stream, packet)) = packets.next() else {
            break;
        };
        scanned += 1;

        let Some(stream_kind) = map_stream_kind(stream.parameters().medium()) else {
            continue;
        };
        if !selected.includes(stream_kind, stream.index()) {
            continue;
        }

        let pts = packet
            .pts()
            .and_then(|value| timestamp_to_media_time(value, stream.time_base()));
        if stream_kind == StreamKind::Video {
            return (true, pts);
        }
        // Non-video lead-in: give up when it stretches past the bound so a
        // pathological source cannot stall the open.
        if pts.is_some_and(|pts| pts.as_micros() > VIDEO_START_MAX_LEAD_MICROS) {
            break;
        }
    }
    (scanned > 0, None)
}

/// Rewinds to the first decodable sample after the video-start scan.
fn rewind_to_start(input: &mut ffmpeg::format::context::Input) -> Result<()> {
    seek_input_backward(input, 0)
}

/// Backward keyframe seek over the raw `avformat_seek_file` API.
///
/// `ffmpeg-next`'s `Input::seek` hardcodes seek flags to 0, which lets the
/// demuxer land *after* the target's keyframe; see [`ActiveInput::seek_backward`].
fn seek_input_backward(
    input: &mut ffmpeg::format::context::Input,
    micros: i64,
) -> Result<()> {
    let result = unsafe {
        ffmpeg::ffi::avformat_seek_file(
            input.as_mut_ptr(),
            -1,
            i64::MIN,
            micros,
            micros,
            ffmpeg::ffi::AVSEEK_FLAG_BACKWARD,
        )
    };
    if result < 0 {
        return Err(backend_error(format!(
            "avformat_seek_file to {micros}us failed with {result}"
        )));
    }
    Ok(())
}

fn rational_to_fps(rate: ffmpeg::Rational) -> Option<f64> {
    let (num, den) = (rate.numerator(), rate.denominator());
    if num <= 0 || den <= 0 {
        return None;
    }

    let fps = num as f64 / den as f64;
    if fps.is_finite() && fps > 0.0 {
        Some(fps)
    } else {
        None
    }
}

fn map_stream_kind(media_type: ffmpeg::media::Type) -> Option<StreamKind> {
    match media_type {
        ffmpeg::media::Type::Video => Some(StreamKind::Video),
        ffmpeg::media::Type::Audio => Some(StreamKind::Audio),
        ffmpeg::media::Type::Subtitle => Some(StreamKind::Subtitle),
        _ => None,
    }
}

fn timestamp_to_media_time(timestamp_ticks: i64, time_base: ffmpeg::Rational) -> Option<MediaTime> {
    let seconds = (timestamp_ticks as f64) * f64::from(time_base);
    if !seconds.is_finite() {
        return None;
    }

    let micros = (seconds * 1_000_000.0).round();
    if !micros.is_finite() {
        return None;
    }

    Some(MediaTime::from_micros(
        micros.clamp(i64::MIN as f64, i64::MAX as f64) as i64,
    ))
}

fn duration_ticks_to_std(duration_ticks: i64, time_base: ffmpeg::Rational) -> Option<Duration> {
    if duration_ticks <= 0 {
        return None;
    }

    let seconds = (duration_ticks as f64) * f64::from(time_base);
    if !seconds.is_finite() || seconds <= 0.0 {
        return None;
    }

    Some(Duration::from_secs_f64(seconds))
}

fn backend_error(message: String) -> EngineError {
    EngineError::Backend {
        component: "ffmpeg-demuxer",
        message,
    }
}

#[cfg(test)]
mod tests {
    use ffmpeg_next as ffmpeg;

    use super::SelectedStreams;
    use crate::{core::StreamKind, demuxer::StreamSelection};

    fn available() -> Vec<(usize, ffmpeg::media::Type)> {
        vec![
            (0, ffmpeg::media::Type::Video),
            (1, ffmpeg::media::Type::Audio),
            (2, ffmpeg::media::Type::Audio),
            (3, ffmpeg::media::Type::Subtitle),
        ]
    }

    #[test]
    fn selection_includes_only_one_stream_per_kind() {
        let selected = SelectedStreams {
            video: Some(0),
            audio: Some(1),
            subtitle: Some(3),
        };

        assert!(selected.includes(StreamKind::Video, 0));
        assert!(!selected.includes(StreamKind::Video, 2));
        assert!(selected.includes(StreamKind::Audio, 1));
        assert!(!selected.includes(StreamKind::Audio, 2));
        assert!(selected.includes(StreamKind::Subtitle, 3));
        assert!(!selected.includes(StreamKind::Subtitle, 4));
    }

    #[test]
    fn empty_selection_includes_nothing() {
        let selected = SelectedStreams::default();
        assert!(!selected.includes(StreamKind::Video, 0));
        assert!(!selected.includes(StreamKind::Audio, 0));
        assert!(!selected.includes(StreamKind::Subtitle, 0));
    }

    #[test]
    fn resolve_defaults_to_first_stream_of_each_kind() {
        let selected = SelectedStreams::resolve(&StreamSelection::default(), &available());
        assert_eq!(selected.video, Some(0));
        assert_eq!(selected.audio, Some(1));
        assert_eq!(selected.subtitle, Some(3));
    }

    #[test]
    fn resolve_honors_explicit_indices() {
        let selection = StreamSelection {
            audio: Some(2),
            ..StreamSelection::default()
        };
        let selected = SelectedStreams::resolve(&selection, &available());
        assert_eq!(selected.video, Some(0));
        assert_eq!(selected.audio, Some(2));
        assert_eq!(selected.subtitle, Some(3));
    }

    #[test]
    fn resolve_falls_back_when_requested_kind_mismatches() {
        // Index 2 exists, but as audio: the video request falls back to the
        // first video stream instead of demuxing the wrong medium.
        let selection = StreamSelection {
            video: Some(2),
            audio: Some(9),
            ..StreamSelection::default()
        };
        let selected = SelectedStreams::resolve(&selection, &available());
        assert_eq!(selected.video, Some(0));
        assert_eq!(selected.audio, Some(1));
    }

    #[test]
    fn resolve_leaves_missing_kinds_unselected() {
        let video_only = vec![(0, ffmpeg::media::Type::Video)];
        let selected = SelectedStreams::resolve(&StreamSelection::default(), &video_only);
        assert_eq!(selected.video, Some(0));
        assert_eq!(selected.audio, None);
        assert_eq!(selected.subtitle, None);
    }
}
