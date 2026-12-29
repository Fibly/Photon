use std::{
    collections::HashMap,
    hash::{Hash, Hasher},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, Sender, TryRecvError};
use ffmpeg_next as ffmpeg;

use crate::{
    codec_parameters::{ParametersSlot, StreamKey, StreamParameters},
    core::{
        ColorRange, ColorSpace, ColorTransfer, HdrMetadata, MediaTime, StreamKind,
        VideoPixelFormat,
    },
    demuxer::{DemuxedPacket, SourceOptions},
    error::{EngineError, Result},
    events::{SubtitleBitmap, SubtitleCue},
};

use super::{
    AudioDecoderWorker, DecodedAudioFrame, DecodedSubtitleCue, DecodedVideoFrame, DecoderControl,
    SubtitleDecoderWorker, VideoDecoderWorker, VideoPlane, VideoPlanes,
};

/// A packet-only timeout delays every synchronous flush while a seek holds
/// the demuxer. Prefer controls when both channels are ready so the decoder
/// sees the new epoch before processing any queued packets.
fn next_packet<D>(
    control: &Receiver<DecoderControl>,
    packets: &Receiver<DemuxedPacket>,
    decoders: &mut HashMap<DecoderKey, D>,
    options: &mut Arc<SourceOptions>,
    min_epoch: &mut u64,
    channel: &'static str,
) -> Result<Option<DemuxedPacket>> {
    loop {
        let command = crossbeam_channel::select_biased! {
            recv(control) -> command => command,
            recv(packets) -> packet => return Ok(packet.ok()),
        };
        match command.map_err(|_| EngineError::ChannelDisconnected { channel })? {
            DecoderControl::SetSource { options: new_options, .. } => {
                *options = new_options;
                decoders.clear();
            }
            DecoderControl::SetSeekEpoch { epoch } => *min_epoch = epoch,
            DecoderControl::Flush => decoders.clear(),
            DecoderControl::FlushAndSync { reply_tx } => {
                decoders.clear();
                let _ = reply_tx.send(Ok(()));
            }
            DecoderControl::Shutdown => return Ok(None),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FfmpegVideoDecoderConfig {
    /// Retained for compatibility. Idle workers now wait on both channels.
    pub idle_wait: Duration,
    pub convert_to_yuv420p: bool,
    /// When set, decoder contexts are built from demuxer-published stream
    /// parameters instead of reopening the source.
    pub parameters_slot: Option<ParametersSlot>,
}

impl Default for FfmpegVideoDecoderConfig {
    fn default() -> Self {
        Self {
            idle_wait: Duration::from_millis(4),
            convert_to_yuv420p: true,
            parameters_slot: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct FfmpegVideoDecoder {
    config: FfmpegVideoDecoderConfig,
}

impl FfmpegVideoDecoder {
    pub fn new(config: FfmpegVideoDecoderConfig) -> Self {
        Self { config }
    }
}

impl Default for FfmpegVideoDecoder {
    fn default() -> Self {
        Self::new(FfmpegVideoDecoderConfig::default())
    }
}

impl VideoDecoderWorker for FfmpegVideoDecoder {
    fn run(
        self: Box<Self>,
        packet_rx: Receiver<DemuxedPacket>,
        control_rx: Receiver<DecoderControl>,
        frame_tx: Sender<DecodedVideoFrame>,
    ) -> Result<()> {
        crate::init_ffmpeg()
            .map_err(|err| backend_error(format!("failed to initialize ffmpeg: {err}")))?;

        let mut stream_decoders: HashMap<DecoderKey, VideoStreamDecoderState> = HashMap::new();
        let mut min_seek_epoch: u64 = 0;
        // Transport options of the source the most recent `SetSource`
        // referred to; used by fallback opens (no published codec
        // parameters) so remote sources keep their auth headers/timeouts.
        let mut current_options: Arc<SourceOptions> = Arc::new(SourceOptions::default());
        // Streams whose decoder context failed to open, with a retry
        // cooldown so a persistently broken stream does not turn into an
        // open attempt per packet.
        let mut open_backoff: HashMap<DecoderKey, Instant> = HashMap::new();
        let decode_errors = crate::error::ErrorLogger::default();

        loop {
            let Some(packet) = next_packet(
                &control_rx,
                &packet_rx,
                &mut stream_decoders,
                &mut current_options,
                &mut min_seek_epoch,
                "decoder control channel",
            )? else {
                return Ok(());
            };

            if packet.seek_epoch < min_seek_epoch {
                // Stale packet from before the current seek: decoding it
                // would emit pre-seek frames into the freshly flushed
                // pipeline and drag the presentation clock back.
                continue;
            }

            if packet.end_of_stream {
                let keys: Vec<DecoderKey> = stream_decoders.keys().cloned().collect();
                let mut outcome = DecodeOutcome::Continue;
                for key in keys {
                    let Some(stream_decoder) = stream_decoders.get_mut(&key) else {
                        continue;
                    };
                    let eof_packet = DemuxedPacket {
                        base: crate::core::Base::new(),
                        source_uri: key.source_uri.clone(),
                        stream_kind: StreamKind::Video,
                        stream_index: key.stream_index,
                        pts: None,
                        dts: None,
                        duration: None,
                        payload: Vec::new(),
                        end_of_stream: true,
                        seek_epoch: packet.seek_epoch,
                    };
                    match stream_decoder.drain_after_eof(
                        &eof_packet,
                        &frame_tx,
                        &control_rx,
                        &mut min_seek_epoch,
                        self.config.convert_to_yuv420p,
                    ) {
                        Ok(DecodeOutcome::Continue) => {}
                        Ok(other) => {
                            outcome = other;
                            break;
                        }
                        Err(EngineError::ChannelDisconnected { .. }) => return Ok(()),
                        Err(err) => {
                            decode_errors.report(&format!(
                                "video EOF drain for stream {} failed (continuing): {err}",
                                key.stream_index
                            ));
                        }
                    }
                }
                stream_decoders.clear();
                if outcome.finish(&mut stream_decoders, &mut current_options) {
                    return Ok(());
                }
                continue;
            }

            if packet.stream_kind != StreamKind::Video {
                continue;
            }

            let key = DecoderKey {
                source_uri: packet.source_uri.clone(),
                stream_index: packet.stream_index,
            };

            if !stream_decoders.contains_key(&key) {
                // A failed context open must not kill the worker (and with
                // it the whole pipeline): skip the stream for a cooldown and
                // retry on a later packet.
                if open_backoff
                    .get(&key)
                    .is_some_and(|last| last.elapsed() < Duration::from_millis(500))
                {
                    continue;
                }
                let parameters = lookup_stream_parameters(
                    self.config.parameters_slot.as_ref(),
                    &packet.source_uri,
                    packet.stream_index,
                );
                match VideoStreamDecoderState::open(
                    packet.source_uri.clone(),
                    packet.stream_index,
                    parameters,
                    current_options.as_ref(),
                ) {
                    Ok(decoder) => {
                        open_backoff.remove(&key);
                        stream_decoders.insert(key.clone(), decoder);
                    }
                    Err(err) => {
                        // A still image can be demuxed by FFmpeg even when the
                        // linked build has no decoder for it (PNG needs zlib,
                        // which minimal FFmpeg builds disable). Decode the
                        // packet payload with the `image` crate instead of
                        // dropping the frame.
                        if let Some(outcome) = try_decode_still_image(
                            &packet,
                            &frame_tx,
                            &control_rx,
                            &mut min_seek_epoch,
                        )? {
                            if outcome.finish(&mut stream_decoders, &mut current_options) {
                                return Ok(());
                            }
                            continue;
                        }
                        decode_errors.report(&format!(
                            "video decoder open failed for stream {} in '{}' (retrying): {err}",
                            packet.stream_index, packet.source_uri
                        ));
                        open_backoff.insert(key, Instant::now());
                        continue;
                    }
                }
            }

            let Some(stream_decoder) = stream_decoders.get_mut(&key) else {
                continue;
            };

            match stream_decoder.decode_packet(
                &packet,
                &frame_tx,
                &control_rx,
                &mut min_seek_epoch,
                self.config.convert_to_yuv420p,
            ) {
                Ok(outcome) => {
                    if outcome.finish(&mut stream_decoders, &mut current_options) {
                        return Ok(());
                    }
                }
                // A consumer disappearing means the pipeline is shutting
                // down; every other per-packet error is recoverable. Decoders
                // resync at the next keyframe, so keep draining instead of
                // tearing down playback over a corrupt packet or a missing
                // reference frame.
                Err(EngineError::ChannelDisconnected { .. }) => return Ok(()),
                Err(err) => {
                    decode_errors.report(&format!(
                        "video decode for stream {} failed (continuing): {err}",
                        packet.stream_index
                    ));
                }
            }
        }
    }
}

/// Result of decoding one packet under control supervision.
enum DecodeOutcome {
    /// Packet fully decoded and its frames sent.
    Continue,
    /// A flush control arrived mid-decode; contexts must be cleared.
    Flushed,
    /// A source switch while busy must preserve the new transport options.
    SourceChanged(Arc<SourceOptions>),
    /// Shutdown control arrived; the worker must exit.
    Shutdown,
}

impl DecodeOutcome {
    /// Apply the command once the borrow of the active decoder has ended.
    /// Returns true if the worker should stop.
    fn finish<D>(
        self,
        decoders: &mut HashMap<DecoderKey, D>,
        options: &mut Arc<SourceOptions>,
    ) -> bool {
        match self {
            Self::Continue => return false,
            Self::Flushed => {}
            Self::SourceChanged(next) => *options = next,
            Self::Shutdown => return true,
        }
        decoders.clear();
        false
    }
}

/// Result of one non-blocking control poll at a decoder stall point.
enum ControlPoll {
    /// No control pending; keep going.
    Empty,
    /// A control arrived that changes what the caller does next.
    Outcome(DecodeOutcome),
}

/// Non-blocking control check shared by every decoder stall point.
fn poll_control(
    control_rx: &Receiver<DecoderControl>,
    min_seek_epoch: &mut u64,
) -> Result<ControlPoll> {
    match control_rx.try_recv() {
        Ok(control) => Ok(handle_control(control, min_seek_epoch)),
        Err(TryRecvError::Empty) => Ok(ControlPoll::Empty),
        Err(TryRecvError::Disconnected) => Err(EngineError::ChannelDisconnected {
            channel: "decoder control channel",
        }),
    }
}

fn handle_control(control: DecoderControl, min_seek_epoch: &mut u64) -> ControlPoll {
    match control {
        DecoderControl::SetSource { options, .. } => {
            ControlPoll::Outcome(DecodeOutcome::SourceChanged(options))
        }
        DecoderControl::Flush => ControlPoll::Outcome(DecodeOutcome::Flushed),
        // Epoch updates only affect future packet filtering. Remember them
        // even while a full output channel has the decoder parked.
        DecoderControl::SetSeekEpoch { epoch } => {
            *min_seek_epoch = epoch;
            ControlPoll::Empty
        }
        DecoderControl::FlushAndSync { reply_tx } => {
            let _ = reply_tx.send(Ok(()));
            ControlPoll::Outcome(DecodeOutcome::Flushed)
        }
        DecoderControl::Shutdown => ControlPoll::Outcome(DecodeOutcome::Shutdown),
    }
}

/// Wait for output capacity or a control, with priority for an already
/// pending flush. The consumer can stop draining this queue during a seek.
fn send_frame_with_control<T>(
    control_rx: &Receiver<DecoderControl>,
    min_seek_epoch: &mut u64,
    frame_tx: &Sender<T>,
    frame: T,
    output_channel: &'static str,
) -> Result<DecodeOutcome> {
    loop {
        crossbeam_channel::select_biased! {
            recv(control_rx) -> command => {
                let control = command.map_err(|_| EngineError::ChannelDisconnected {
                    channel: "decoder control channel",
                })?;
                if let ControlPoll::Outcome(outcome) = handle_control(control, min_seek_epoch) {
                    return Ok(outcome);
                }
            }
            send(frame_tx, frame) -> result => {
                return result.map(|()| DecodeOutcome::Continue)
                    .map_err(|_| EngineError::ChannelDisconnected { channel: output_channel });
            }
        }
    }
}

/// Decodes a still-image packet without libavcodec and sends it as a
/// YUV420P frame.
///
/// Minimal or image-less FFmpeg builds can demux a still image but expose no
/// decoder for its codec (this build disables zlib, so `CONFIG_PNG_DECODER`
/// is 0 while `BMP`/`MJPEG`/`GIF` are present). Rather than dropping the
/// single packet and leaving a blank player, detect a recognizable image
/// payload and decode it with the pure-Rust `image` crate.
///
/// Returns `None` when the payload is not an image this crate understands, so
/// callers can fall back to their normal error handling.
fn try_decode_still_image(
    packet: &DemuxedPacket,
    frame_tx: &Sender<DecodedVideoFrame>,
    control_rx: &Receiver<DecoderControl>,
    min_seek_epoch: &mut u64,
) -> Result<Option<DecodeOutcome>> {
    if packet.payload.is_empty() {
        return Ok(None);
    }
    let Ok(format) = image::guess_format(&packet.payload) else {
        return Ok(None);
    };
    let Ok(decoded) = image::load_from_memory_with_format(&packet.payload, format) else {
        return Ok(None);
    };
    // Decoding can take a moment for a large still; stay responsive to a
    // flush/shutdown that arrived while it ran.
    match poll_control(control_rx, min_seek_epoch)? {
        ControlPoll::Empty => {}
        ControlPoll::Outcome(outcome) => return Ok(Some(outcome)),
    }

    let rgba = decoded.to_rgba8();
    let (width, height) = rgba.dimensions();
    if width == 0 || height == 0 {
        return Ok(None);
    }
    let (y, u, v) = rgba_to_yuv420p(&rgba);
    let chroma_width = width.div_ceil(2) as usize;
    let frame = DecodedVideoFrame::new(
        packet.stream_index,
        packet.pts.unwrap_or(MediaTime::ZERO),
        packet.duration,
        width,
        height,
        VideoPixelFormat::Yuv420p,
        // `image` decodes to RGB; the BT.601 full-range matrix below matches
        // how the renderer inverts JPEG/PNG-style full-range content.
        ColorSpace::Bt601,
        ColorRange::Full,
        ColorTransfer::Sdr,
        (1, 1),
        VideoPlanes::Yuv420p {
            y: VideoPlane::from_bytes(y, width as usize),
            u: VideoPlane::from_bytes(u, chroma_width),
            v: VideoPlane::from_bytes(v, chroma_width),
        },
    );

    let outcome = send_frame_with_control(
        control_rx,
        min_seek_epoch,
        frame_tx,
        frame,
        "decoder -> engine video channel",
    )?;
    Ok(Some(outcome))
}

/// Converts an RGBA8 image to full-range BT.601 YUV420P planes.
///
/// Transparent pixels are composited over a gray checkerboard so alpha reads
/// correctly even though the engine's video formats carry no alpha channel.
/// The two grays come from the glass-ui palette (`--glass-bg-card` and
/// `--glass-bg-elevated`).
fn rgba_to_yuv420p(image: &image::RgbaImage) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    // Checker square size in image pixels. Images are scaled to fit the
    // window, so a fixed size keeps the pattern readable at typical sizes.
    const CHECKER_SIZE: u32 = 16;
    const CHECKER_A: [u8; 3] = [0x2a, 0x2d, 0x2f];
    const CHECKER_B: [u8; 3] = [0x3d, 0x41, 0x44];

    let width = image.width() as usize;
    let height = image.height() as usize;
    let mut rgb = vec![0u8; width * height * 3];

    for y in 0..height {
        for x in 0..width {
            let pixel = image.get_pixel(x as u32, y as u32);
            let alpha = pixel[3] as f32 / 255.0;
            let checker = if ((x as u32 / CHECKER_SIZE) + (y as u32 / CHECKER_SIZE)) & 1 == 0 {
                CHECKER_A
            } else {
                CHECKER_B
            };
            let index = (y * width + x) * 3;
            for channel in 0..3 {
                rgb[index + channel] =
                    (pixel[channel] as f32 * alpha + checker[channel] as f32 * (1.0 - alpha))
                        .round()
                        .clamp(0.0, 255.0) as u8;
            }
        }
    }

    let mut luma = vec![0u8; width * height];
    for row in 0..height {
        for column in 0..width {
            let index = (row * width + column) * 3;
            let (r, g, b) = (
                rgb[index] as f32,
                rgb[index + 1] as f32,
                rgb[index + 2] as f32,
            );
            luma[row * width + column] =
                (0.299 * r + 0.587 * g + 0.114 * b).round().clamp(0.0, 255.0) as u8;
        }
    }

    let chroma_width = width.div_ceil(2);
    let chroma_height = height.div_ceil(2);
    let mut u_plane = vec![0u8; chroma_width * chroma_height];
    let mut v_plane = vec![0u8; chroma_width * chroma_height];

    for chroma_row in 0..chroma_height {
        for chroma_column in 0..chroma_width {
            let mut sum = (0u32, 0u32, 0u32);
            let mut samples = 0u32;
            for dy in 0..2 {
                for dx in 0..2 {
                    let x = chroma_column * 2 + dx;
                    let y = chroma_row * 2 + dy;
                    if x < width && y < height {
                        let index = (y * width + x) * 3;
                        sum.0 += rgb[index] as u32;
                        sum.1 += rgb[index + 1] as u32;
                        sum.2 += rgb[index + 2] as u32;
                        samples += 1;
                    }
                }
            }
            let samples = samples.max(1) as f32;
            let (r, g, b) = (
                sum.0 as f32 / samples,
                sum.1 as f32 / samples,
                sum.2 as f32 / samples,
            );
            let index = chroma_row * chroma_width + chroma_column;
            u_plane[index] = (-0.169 * r - 0.331 * g + 0.5 * b + 128.0)
                .round()
                .clamp(0.0, 255.0) as u8;
            v_plane[index] = (0.5 * r - 0.419 * g - 0.081 * b + 128.0)
                .round()
                .clamp(0.0, 255.0) as u8;
        }
    }

    (luma, u_plane, v_plane)
}

#[derive(Debug, Clone)]
pub struct FfmpegAudioDecoderConfig {
    /// Retained for compatibility. Idle workers now wait on both channels.
    pub idle_wait: Duration,
    /// Sample rate to resample decoded audio to. `None` keeps the source rate.
    /// Should match the output device so the sink never rejects chunks.
    pub target_sample_rate: Option<u32>,
    /// Channel count to resample decoded audio to. `None` keeps the source
    /// layout.
    pub target_channels: Option<u16>,
    /// When set, decoder contexts are built from demuxer-published stream
    /// parameters instead of reopening the source.
    pub parameters_slot: Option<ParametersSlot>,
}

impl Default for FfmpegAudioDecoderConfig {
    fn default() -> Self {
        Self {
            idle_wait: Duration::from_millis(4),
            target_sample_rate: None,
            target_channels: None,
            parameters_slot: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct FfmpegAudioDecoder {
    config: FfmpegAudioDecoderConfig,
}

impl FfmpegAudioDecoder {
    pub fn new(config: FfmpegAudioDecoderConfig) -> Self {
        Self { config }
    }
}

impl Default for FfmpegAudioDecoder {
    fn default() -> Self {
        Self::new(FfmpegAudioDecoderConfig::default())
    }
}

impl AudioDecoderWorker for FfmpegAudioDecoder {
    fn run(
        self: Box<Self>,
        packet_rx: Receiver<DemuxedPacket>,
        control_rx: Receiver<DecoderControl>,
        frame_tx: Sender<DecodedAudioFrame>,
    ) -> Result<()> {
        crate::init_ffmpeg()
            .map_err(|err| audio_backend_error(format!("failed to initialize ffmpeg: {err}")))?;

        let mut stream_decoders: HashMap<DecoderKey, AudioStreamDecoderState> = HashMap::new();
        let mut min_seek_epoch: u64 = 0;
        let mut current_options: Arc<SourceOptions> = Arc::new(SourceOptions::default());
        let mut open_backoff: HashMap<DecoderKey, Instant> = HashMap::new();
        let decode_errors = crate::error::ErrorLogger::default();

        loop {
            let Some(packet) = next_packet(
                &control_rx,
                &packet_rx,
                &mut stream_decoders,
                &mut current_options,
                &mut min_seek_epoch,
                "audio decoder control channel",
            )? else {
                return Ok(());
            };

            if packet.seek_epoch < min_seek_epoch {
                continue;
            }

            if packet.end_of_stream {
                let keys: Vec<DecoderKey> = stream_decoders.keys().cloned().collect();
                let mut outcome = DecodeOutcome::Continue;
                for key in keys {
                    let Some(stream_decoder) = stream_decoders.get_mut(&key) else {
                        continue;
                    };
                    let eof_packet = DemuxedPacket {
                        base: crate::core::Base::new(),
                        source_uri: key.source_uri.clone(),
                        stream_kind: StreamKind::Audio,
                        stream_index: key.stream_index,
                        pts: None,
                        dts: None,
                        duration: None,
                        payload: Vec::new(),
                        end_of_stream: true,
                        seek_epoch: packet.seek_epoch,
                    };
                    match stream_decoder.drain_after_eof(
                        &eof_packet,
                        &frame_tx,
                        &control_rx,
                        &mut min_seek_epoch,
                    ) {
                        Ok(DecodeOutcome::Continue) => {}
                        Ok(other) => {
                            outcome = other;
                            break;
                        }
                        Err(EngineError::ChannelDisconnected { .. }) => return Ok(()),
                        Err(err) => {
                            decode_errors.report(&format!(
                                "audio EOF drain for stream {} failed (continuing): {err}",
                                key.stream_index
                            ));
                        }
                    }
                }
                stream_decoders.clear();
                if outcome.finish(&mut stream_decoders, &mut current_options) {
                    return Ok(());
                }
                continue;
            }

            if packet.stream_kind != StreamKind::Audio {
                continue;
            }

            let key = DecoderKey {
                source_uri: packet.source_uri.clone(),
                stream_index: packet.stream_index,
            };

            if !stream_decoders.contains_key(&key) {
                if open_backoff
                    .get(&key)
                    .is_some_and(|last| last.elapsed() < Duration::from_millis(500))
                {
                    continue;
                }
                let parameters = lookup_stream_parameters(
                    self.config.parameters_slot.as_ref(),
                    &packet.source_uri,
                    packet.stream_index,
                );
                match AudioStreamDecoderState::open(
                    packet.source_uri.clone(),
                    packet.stream_index,
                    parameters,
                    self.config.target_sample_rate,
                    self.config.target_channels,
                    current_options.as_ref(),
                ) {
                    Ok(decoder) => {
                        open_backoff.remove(&key);
                        stream_decoders.insert(key.clone(), decoder);
                    }
                    Err(err) => {
                        decode_errors.report(&format!(
                            "audio decoder open failed for stream {} in '{}' (retrying): {err}",
                            packet.stream_index, packet.source_uri
                        ));
                        open_backoff.insert(key, Instant::now());
                        continue;
                    }
                }
            }

            let Some(stream_decoder) = stream_decoders.get_mut(&key) else {
                continue;
            };

            match stream_decoder.decode_packet(&packet, &frame_tx, &control_rx, &mut min_seek_epoch) {
                Ok(outcome) => {
                    if outcome.finish(&mut stream_decoders, &mut current_options) {
                        return Ok(());
                    }
                }
                Err(EngineError::ChannelDisconnected { .. }) => return Ok(()),
                Err(err) => {
                    decode_errors.report(&format!(
                        "audio decode for stream {} failed (continuing): {err}",
                        packet.stream_index
                    ));
                }
            }
        }
    }
}

#[derive(Clone, Debug, Eq)]
struct DecoderKey {
    source_uri: Arc<str>,
    stream_index: usize,
}

impl PartialEq for DecoderKey {
    fn eq(&self, other: &Self) -> bool {
        self.stream_index == other.stream_index && self.source_uri == other.source_uri
    }
}

impl Hash for DecoderKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.source_uri.hash(state);
        self.stream_index.hash(state);
    }
}

struct VideoStreamDecoderState {
    time_base: ffmpeg::Rational,
    decoder: ffmpeg::decoder::Video,
    scaler: Option<ffmpeg::software::scaling::context::Context>,
    scaler_input: Option<(ffmpeg::format::Pixel, u32, u32)>,
}

impl VideoStreamDecoderState {
    fn open(
        source_uri: Arc<str>,
        stream_index: usize,
        parameters: Option<StreamParameters>,
        options: &SourceOptions,
    ) -> Result<Self> {
        let (time_base, context) = match parameters {
            Some(parameters) => {
                if parameters.codec.medium() != ffmpeg::media::Type::Video {
                    return Err(backend_error(format!(
                        "published parameters for stream {stream_index} in source '{}' are not video",
                        source_uri
                    )));
                }

                let time_base = parameters.time_base();
                let context = ffmpeg::codec::context::Context::from_parameters(parameters.codec)
                    .map_err(|err| {
                        backend_error(format!(
                            "failed to build decoder context from published parameters for stream {stream_index} in '{}': {err}",
                            source_uri
                        ))
                    })?;
                (time_base, context)
            }
            None => {
                let input = open_source_for_decoder(&source_uri, options, |err| {
                    backend_error(format!(
                        "failed to open source '{}' for decoder stream {stream_index}: {err}",
                        source_uri
                    ))
                })?;

                let Some(stream) = input.stream(stream_index) else {
                    return Err(backend_error(format!(
                        "source '{}' does not contain stream index {stream_index}",
                        source_uri
                    )));
                };

                if stream.parameters().medium() != ffmpeg::media::Type::Video {
                    return Err(backend_error(format!(
                        "stream index {stream_index} in source '{}' is not a video stream",
                        source_uri
                    )));
                }

                let context =
                    ffmpeg::codec::context::Context::from_parameters(stream.parameters())
                        .map_err(|err| {
                            backend_error(format!(
                                "failed to build decoder context for stream {stream_index} in '{}': {err}",
                                source_uri
                            ))
                        })?;
                (stream.time_base(), context)
            }
        };

        let mut context = context;
        // Frame threading buffers roughly one picture per worker. On many-core
        // machines auto can delay the first picture by many frames. Limit
        // HD H.264 to four workers. Keep auto for larger frames and other codecs.
        let h264 = context.id() == ffmpeg::codec::Id::H264;
        // SAFETY: `context` owns a valid `AVCodecContext` and we only change
        // an option field before the decoder is opened.
        unsafe {
            let codec = &mut *context.as_mut_ptr();
            let pixels = i64::from(codec.width) * i64::from(codec.height);
            codec.thread_count = if h264 && (1..=1920 * 1080).contains(&pixels) {
                thread::available_parallelism().map_or(0, |cores| cores.get().min(4) as i32)
            } else {
                0
            };
        }

        let mut decoder = context.decoder().video().map_err(|err| {
            backend_error(format!(
                "failed to open video decoder for stream {stream_index} in '{}': {err}",
                source_uri
            ))
        })?;
        decoder.set_packet_time_base(time_base);

        Ok(Self {
            time_base,
            decoder,
            scaler: None,
            scaler_input: None,
        })
    }

    fn decode_packet(
        &mut self,
        packet: &DemuxedPacket,
        frame_tx: &Sender<DecodedVideoFrame>,
        control_rx: &Receiver<DecoderControl>,
        min_seek_epoch: &mut u64,
        convert_to_yuv420p: bool,
    ) -> Result<DecodeOutcome> {
        if packet.payload.is_empty() {
            return Ok(DecodeOutcome::Continue);
        }

        let ff_packet = ffmpeg_packet_from_demuxed(packet, self.time_base)?;

        loop {
            match self.decoder.send_packet(&ff_packet) {
                Ok(()) => break,
                Err(ffmpeg::Error::Other {
                    errno: ffmpeg::error::EAGAIN,
                }) => match self.drain_frames(
                    packet,
                    frame_tx,
                    control_rx,
                    min_seek_epoch,
                    convert_to_yuv420p,
                    false,
                )? {
                    DecodeOutcome::Continue => {}
                    outcome => return Ok(outcome),
                },
                Err(err) => {
                    return Err(backend_error(format!(
                        "send_packet failed for stream {}: {err}",
                        packet.stream_index
                    )));
                }
            }
        }

        self.drain_frames(
            packet,
            frame_tx,
            control_rx,
            min_seek_epoch,
            convert_to_yuv420p,
            false,
        )
    }

    fn drain_after_eof(
        &mut self,
        packet: &DemuxedPacket,
        frame_tx: &Sender<DecodedVideoFrame>,
        control_rx: &Receiver<DecoderControl>,
        min_seek_epoch: &mut u64,
        convert_to_yuv420p: bool,
    ) -> Result<DecodeOutcome> {
        loop {
            match self.decoder.send_eof() {
                Ok(()) => break,
                Err(ffmpeg::Error::Other {
                    errno: ffmpeg::error::EAGAIN,
                }) => match self.drain_frames(
                    packet,
                    frame_tx,
                    control_rx,
                    min_seek_epoch,
                    convert_to_yuv420p,
                    false,
                )? {
                    DecodeOutcome::Continue => thread::sleep(Duration::from_millis(1)),
                    outcome => return Ok(outcome),
                },
                Err(ffmpeg::Error::Eof) => return Ok(DecodeOutcome::Continue),
                Err(err) => {
                    return Err(backend_error(format!(
                        "sending EOF failed for stream {}: {err}",
                        packet.stream_index
                    )));
                }
            }
        }

        self.drain_frames(
            packet,
            frame_tx,
            control_rx,
            min_seek_epoch,
            convert_to_yuv420p,
            true,
        )
    }

    fn drain_frames(
        &mut self,
        packet: &DemuxedPacket,
        frame_tx: &Sender<DecodedVideoFrame>,
        control_rx: &Receiver<DecoderControl>,
        min_seek_epoch: &mut u64,
        convert_to_yuv420p: bool,
        wait_for_eof: bool,
    ) -> Result<DecodeOutcome> {
        loop {
            // Poll controls per frame, not just per packet: a flush must not
            // wait for the rest of a multi-frame packet (large keyframes can
            // take tens of milliseconds to drain).
            match poll_control(control_rx, min_seek_epoch)? {
                ControlPoll::Empty => {}
                ControlPoll::Outcome(outcome) => return Ok(outcome),
            }
            let mut decoded = ffmpeg::frame::Video::empty();
            match self.decoder.receive_frame(&mut decoded) {
                Ok(()) => {
                    let output_frame =
                        self.build_decoded_frame(decoded, packet, convert_to_yuv420p)?;
                    match send_frame_with_control(
                        control_rx,
                        min_seek_epoch,
                        frame_tx,
                        output_frame,
                        "decoder -> engine video channel",
                    )? {
                        DecodeOutcome::Continue => {}
                        outcome => return Ok(outcome),
                    }
                }
                Err(ffmpeg::Error::Other {
                    errno: ffmpeg::error::EAGAIN,
                }) => {
                    if wait_for_eof {
                        thread::sleep(Duration::from_millis(1));
                    } else {
                        return Ok(DecodeOutcome::Continue);
                    }
                }
                Err(ffmpeg::Error::Eof) => return Ok(DecodeOutcome::Continue),
                Err(err) => {
                    return Err(backend_error(format!(
                        "receive_frame failed for stream {}: {err}",
                        packet.stream_index
                    )));
                }
            }
        }
    }

    fn build_decoded_frame(
        &mut self,
        frame: ffmpeg::frame::Video,
        packet: &DemuxedPacket,
        convert_to_yuv420p: bool,
    ) -> Result<DecodedVideoFrame> {
        // swscale drops side data. Capture it before moving the source.
        let hdr_metadata = parse_hdr_metadata(&frame);
        let source_frame = if convert_to_yuv420p && map_pixel_format(frame.format()).is_none() {
            self.convert_frame_to_yuv420p(&frame)?
        } else {
            frame
        };
        let Some(pixel_format) = map_pixel_format(source_frame.format()) else {
            return Err(backend_error(format!(
                "unsupported decoded pixel format {:?} for stream {}",
                source_frame.format(),
                packet.stream_index
            )));
        };

        let width = source_frame.width();
        let height = source_frame.height();
        let color_space = map_color_space(source_frame.color_space());
        let color_range = map_color_range(source_frame.color_range(), source_frame.format());
        let color_transfer = map_color_transfer(source_frame.color_transfer_characteristic());
        let sample_aspect_ratio = map_aspect_ratio(source_frame.aspect_ratio());
        let pts = source_frame
            .timestamp()
            .or(source_frame.pts())
            .and_then(|ticks| ticks_to_media_time(ticks, self.time_base))
            .or(packet.pts)
            .unwrap_or(MediaTime::ZERO);
        let duration = packet.duration;
        let planes = video_planes(source_frame, pixel_format)?;

        let mut decoded = DecodedVideoFrame::new(
            packet.stream_index,
            pts,
            duration,
            width,
            height,
            pixel_format,
            color_space,
            color_range,
            color_transfer,
            sample_aspect_ratio,
            planes,
        );
        decoded.hdr_metadata = hdr_metadata;
        Ok(decoded)
    }

    fn convert_frame_to_yuv420p(
        &mut self,
        frame: &ffmpeg::frame::Video,
    ) -> Result<ffmpeg::frame::Video> {
        // swscale aborts the process on pixel formats without a descriptor;
        // report them instead of crashing the player.
        if frame.format().descriptor().is_none() {
            return Err(backend_error(format!(
                "decoded frame has an invalid pixel format {:?}",
                frame.format()
            )));
        }
        let required_input = (frame.format(), frame.width(), frame.height());
        let needs_recreate = self
            .scaler_input
            .map(|cached| cached != required_input)
            .unwrap_or(true);

        if needs_recreate {
            let scaler = ffmpeg::software::scaling::context::Context::get(
                frame.format(),
                frame.width(),
                frame.height(),
                ffmpeg::format::Pixel::YUV420P,
                frame.width(),
                frame.height(),
                ffmpeg::software::scaling::flag::Flags::BILINEAR,
            )
            .map_err(|err| {
                backend_error(format!(
                    "failed to create scaler from {:?} to YUV420P: {err}",
                    frame.format()
                ))
            })?;
            self.scaler = Some(scaler);
            self.scaler_input = Some(required_input);
        }

        let Some(scaler) = self.scaler.as_mut() else {
            return Err(backend_error(
                "scaler was not available after initialization".to_string(),
            ));
        };

        let mut converted = ffmpeg::frame::Video::empty();
        scaler.run(frame, &mut converted).map_err(|err| {
            backend_error(format!("failed to convert decoded frame to YUV420P: {err}"))
        })?;

        // sws_scale_frame does not propagate presentation metadata onto the
        // output frame. Without the PTS, converted frames would fall back to
        // the currently decoded packet's timestamp, which is in decode order
        // (not display order) whenever the codec reorders frames.
        converted.set_pts(frame.pts());

        // Keep color metadata intact so the renderer sees the same
        // colorspace/range/transfer as the decoded frame.
        converted.set_color_space(frame.color_space());
        converted.set_color_range(frame.color_range());
        converted.set_color_primaries(frame.color_primaries());
        converted.set_color_transfer_characteristic(frame.color_transfer_characteristic());

        // Carry the sample aspect ratio over as well; `ffmpeg-next` exposes
        // no setter, so write the raw field directly.
        // SAFETY: both frames own valid `AVFrame`s and share the same
        // dimensions, so copying the ratio field is valid.
        unsafe {
            (*converted.as_mut_ptr()).sample_aspect_ratio = (*frame.as_ptr()).sample_aspect_ratio;
        }

        Ok(converted)
    }
}

struct AudioStreamDecoderState {
    time_base: ffmpeg::Rational,
    decoder: ffmpeg::decoder::Audio,
    target_sample_rate: Option<u32>,
    target_channels: Option<u16>,
    resampler: Option<ffmpeg::software::resampling::context::Context>,
    resampler_input: Option<ResamplerSignature>,
    /// Timestamp of the next chunk to emit, advanced by output sample counts.
    ///
    /// Decoder frame timestamps only anchor the stream after a flush; pacing
    /// the chunks by sample counts keeps the audio timeline exactly consistent
    /// with the sample math the clock uses, so any rate error in the decoder's
    /// own timestamps cannot accumulate into A/V drift. Reset (with the whole
    /// decoder state) on every flush/seek.
    pts_cursor: Option<MediaTime>,
}

/// Resampler cache key: `(source format, raw layout bits, rate, channels)`
/// paired with the `(target format, layout bits, rate, channels)`.
type ResamplerSignature = (
    (ffmpeg::format::Sample, u64, u32, u16),
    (ffmpeg::format::Sample, u64, u32, u16),
);

impl AudioStreamDecoderState {
    fn open(
        source_uri: Arc<str>,
        stream_index: usize,
        parameters: Option<StreamParameters>,
        target_sample_rate: Option<u32>,
        target_channels: Option<u16>,
        options: &SourceOptions,
    ) -> Result<Self> {
        let (time_base, context) = match parameters {
            Some(parameters) => {
                if parameters.codec.medium() != ffmpeg::media::Type::Audio {
                    return Err(audio_backend_error(format!(
                        "published parameters for stream {stream_index} in source '{}' are not audio",
                        source_uri
                    )));
                }

                let time_base = parameters.time_base();
                let context = ffmpeg::codec::context::Context::from_parameters(parameters.codec)
                    .map_err(|err| {
                        audio_backend_error(format!(
                            "failed to build audio decoder context from published parameters for stream {stream_index} in '{}': {err}",
                            source_uri
                        ))
                    })?;
                (time_base, context)
            }
            None => {
                let input = open_source_for_decoder(&source_uri, options, |err| {
                    audio_backend_error(format!(
                        "failed to open source '{}' for decoder stream {stream_index}: {err}",
                        source_uri
                    ))
                })?;

                let Some(stream) = input.stream(stream_index) else {
                    return Err(audio_backend_error(format!(
                        "source '{}' does not contain stream index {stream_index}",
                        source_uri
                    )));
                };

                if stream.parameters().medium() != ffmpeg::media::Type::Audio {
                    return Err(audio_backend_error(format!(
                        "stream index {stream_index} in source '{}' is not an audio stream",
                        source_uri
                    )));
                }

                let context =
                    ffmpeg::codec::context::Context::from_parameters(stream.parameters())
                        .map_err(|err| {
                            audio_backend_error(format!(
                                "failed to build audio decoder context for stream {stream_index} in '{}': {err}",
                                source_uri
                            ))
                        })?;
                (stream.time_base(), context)
            }
        };

        let mut decoder = context.decoder().audio().map_err(|err| {
            audio_backend_error(format!(
                "failed to open audio decoder for stream {stream_index} in '{}': {err}",
                source_uri
            ))
        })?;
        decoder.set_packet_time_base(time_base);

        Ok(Self {
            time_base,
            decoder,
            target_sample_rate,
            target_channels,
            resampler: None,
            resampler_input: None,
            pts_cursor: None,
        })
    }

    fn decode_packet(
        &mut self,
        packet: &DemuxedPacket,
        frame_tx: &Sender<DecodedAudioFrame>,
        control_rx: &Receiver<DecoderControl>,
        min_seek_epoch: &mut u64,
    ) -> Result<DecodeOutcome> {
        if packet.payload.is_empty() {
            return Ok(DecodeOutcome::Continue);
        }

        let ff_packet = ffmpeg_packet_from_demuxed(packet, self.time_base)?;

        loop {
            match self.decoder.send_packet(&ff_packet) {
                Ok(()) => break,
                Err(ffmpeg::Error::Other {
                    errno: ffmpeg::error::EAGAIN,
                }) => match self.drain_frames(packet, frame_tx, control_rx, min_seek_epoch, false)? {
                    DecodeOutcome::Continue => {}
                    outcome => return Ok(outcome),
                },
                Err(err) => {
                    return Err(audio_backend_error(format!(
                        "audio send_packet failed for stream {}: {err}",
                        packet.stream_index
                    )));
                }
            }
        }

        self.drain_frames(packet, frame_tx, control_rx, min_seek_epoch, false)
    }

    fn drain_after_eof(
        &mut self,
        packet: &DemuxedPacket,
        frame_tx: &Sender<DecodedAudioFrame>,
        control_rx: &Receiver<DecoderControl>,
        min_seek_epoch: &mut u64,
    ) -> Result<DecodeOutcome> {
        loop {
            match self.decoder.send_eof() {
                Ok(()) => break,
                Err(ffmpeg::Error::Other {
                    errno: ffmpeg::error::EAGAIN,
                }) => match self.drain_frames(
                    packet,
                    frame_tx,
                    control_rx,
                    min_seek_epoch,
                    false,
                )? {
                    DecodeOutcome::Continue => thread::sleep(Duration::from_millis(1)),
                    outcome => return Ok(outcome),
                },
                Err(ffmpeg::Error::Eof) => return Ok(DecodeOutcome::Continue),
                Err(err) => {
                    return Err(audio_backend_error(format!(
                        "audio sending EOF failed for stream {}: {err}",
                        packet.stream_index
                    )));
                }
            }
        }

        self.drain_frames(packet, frame_tx, control_rx, min_seek_epoch, true)
    }

    fn drain_frames(
        &mut self,
        packet: &DemuxedPacket,
        frame_tx: &Sender<DecodedAudioFrame>,
        control_rx: &Receiver<DecoderControl>,
        min_seek_epoch: &mut u64,
        wait_for_eof: bool,
    ) -> Result<DecodeOutcome> {
        let mut decoded = ffmpeg::frame::Audio::empty();
        loop {
            // Same per-frame control supervision as the video decoder: the
            // sink can backpressure for a long time and a flush must not
            // wait behind a full decoded-audio backlog.
            match poll_control(control_rx, min_seek_epoch)? {
                ControlPoll::Empty => {}
                ControlPoll::Outcome(outcome) => return Ok(outcome),
            }
            match self.decoder.receive_frame(&mut decoded) {
                Ok(()) => {
                    // Some decoders emit frames with an unspecified channel
                    // layout; swr rejects the mismatch with the conversion
                    // context, so normalize the frame before resampling.
                    if decoded.channel_layout().bits() == 0 && decoded.channels() > 0 {
                        decoded.set_channel_layout(ffmpeg::ChannelLayout::default(i32::from(
                            decoded.channels(),
                        )));
                    }

                    let output_frame = self.build_decoded_audio_frame(&decoded, packet)?;
                    match send_frame_with_control(
                        control_rx,
                        min_seek_epoch,
                        frame_tx,
                        output_frame,
                        "audio decoder -> audio sink channel",
                    )? {
                        DecodeOutcome::Continue => {}
                        outcome => return Ok(outcome),
                    }
                }
                Err(ffmpeg::Error::Other {
                    errno: ffmpeg::error::EAGAIN,
                }) => {
                    if wait_for_eof {
                        thread::sleep(Duration::from_millis(1));
                    } else {
                        return Ok(DecodeOutcome::Continue);
                    }
                }
                Err(ffmpeg::Error::Eof) => return Ok(DecodeOutcome::Continue),
                Err(err) => {
                    return Err(audio_backend_error(format!(
                        "audio receive_frame failed for stream {}: {err}",
                        packet.stream_index
                    )));
                }
            }
        }
    }

    fn build_decoded_audio_frame(
        &mut self,
        frame: &ffmpeg::frame::Audio,
        packet: &DemuxedPacket,
    ) -> Result<DecodedAudioFrame> {
        let converted = self.convert_to_f32_planar(frame)?;
        let sample_rate = converted.rate();
        let channels = converted.channels();
        if sample_rate == 0 {
            return Err(audio_backend_error(format!(
                "decoded audio frame has invalid sample_rate 0 for stream {}",
                packet.stream_index
            )));
        }

        if channels == 0 {
            return Err(audio_backend_error(format!(
                "decoded audio frame has invalid channel count 0 for stream {}",
                packet.stream_index
            )));
        }

        // The first frame after a flush anchors the stream; every later chunk
        // is paced by output sample counts so the chunk pts sequence advances
        // at exactly samples/seconds — the timeline the clock's own math
        // assumes. A rate error in the decoder timestamps therefore cannot
        // accumulate into drift; it stays a constant offset at worst.
        let pts = match self.pts_cursor.take() {
            Some(cursor) => cursor,
            None => frame
                .timestamp()
                .or(frame.pts())
                .and_then(|ticks| ticks_to_media_time(ticks, self.time_base))
                .or(packet.pts)
                .unwrap_or(MediaTime::ZERO),
        };
        let frame_duration_us = if sample_rate > 0 {
            (converted.samples() as i64 * 1_000_000) / i64::from(sample_rate)
        } else {
            0
        };
        self.pts_cursor = Some(pts.saturating_add_micros(frame_duration_us));

        let duration = packet
            .duration
            .or_else(|| frames_to_duration(converted.samples(), sample_rate));
        let interleaved = collect_interleaved_f32_samples(&converted)?;

        DecodedAudioFrame::new(
            packet.stream_index,
            pts,
            duration,
            sample_rate,
            channels,
            Arc::from(interleaved.into_boxed_slice()),
        )
    }

    fn convert_to_f32_planar(
        &mut self,
        frame: &ffmpeg::frame::Audio,
    ) -> Result<ffmpeg::frame::Audio> {
        let source_layout = normalized_channel_layout(frame.channel_layout(), frame.channels());
        let source_format = frame.format();
        let source_rate = frame.rate();
        let source_channels = frame.channels();
        if source_rate == 0 {
            return Err(audio_backend_error(
                "cannot convert frame with sample_rate 0".to_string(),
            ));
        }

        if source_channels == 0 {
            return Err(audio_backend_error(
                "cannot convert frame with zero channels".to_string(),
            ));
        }

        let target_format = ffmpeg::format::Sample::F32(ffmpeg::format::sample::Type::Planar);
        let target_rate = self.target_sample_rate.unwrap_or(source_rate);
        let target_channels = self.target_channels.unwrap_or(source_channels);
        let target_layout = match self.target_channels {
            Some(channels) if channels > 0 => ffmpeg::ChannelLayout::default(i32::from(channels)),
            _ => source_layout,
        };

        // Cache key must cover the RAW SOURCE configuration too: some
        // decoders emit frames whose layout flips between explicit and
        // unspecified (which normalization hides), and swr rejects reused
        // contexts on input change ("Input changed").
        let raw_layout_bits = frame.channel_layout().bits();
        let source_signature = (source_format, raw_layout_bits, source_rate, source_channels);
        let target_signature = (
            target_format,
            target_layout.bits(),
            target_rate,
            target_channels,
        );
        let requires_recreate = self
            .resampler_input
            .map(|cached| cached != (source_signature, target_signature))
            .unwrap_or(true);

        if requires_recreate {
            let resampler = ffmpeg::software::resampling::context::Context::get(
                source_format,
                source_layout,
                source_rate,
                target_format,
                target_layout,
                target_rate,
            )
            .map_err(|err| {
                audio_backend_error(format!(
                    "failed to create audio resampler from {:?} {}Hz to F32 planar {}Hz: {err}",
                    source_format, source_rate, target_rate
                ))
            })?;
            self.resampler = Some(resampler);
            self.resampler_input = Some((source_signature, target_signature));
        }

        let Some(resampler) = self.resampler.as_mut() else {
            return Err(audio_backend_error(
                "audio resampler was not available after initialization".to_string(),
            ));
        };

        let mut converted = ffmpeg::frame::Audio::empty();
        resampler.run(frame, &mut converted).map_err(|err| {
            audio_backend_error(format!(
                "failed to convert decoded frame to F32 planar: {err}"
            ))
        })?;

        Ok(converted)
    }
}

fn ffmpeg_packet_from_demuxed(
    packet: &DemuxedPacket,
    time_base: ffmpeg::Rational,
) -> Result<ffmpeg::Packet> {
    let mut ff_packet = ffmpeg::Packet::new(packet.payload.len());
    if let Some(data) = ff_packet.data_mut() {
        data.copy_from_slice(&packet.payload);
    } else {
        return Err(backend_error(
            "unable to access packet storage while building ffmpeg packet".to_string(),
        ));
    }

    ff_packet.set_stream(packet.stream_index);
    ff_packet.set_pts(
        packet
            .pts
            .and_then(|pts| media_time_to_ticks(pts, time_base)),
    );
    ff_packet.set_dts(
        packet
            .dts
            .and_then(|dts| media_time_to_ticks(dts, time_base)),
    );
    if let Some(duration) = packet.duration {
        if let Some(ticks) = duration_to_ticks(duration, time_base) {
            ff_packet.set_duration(ticks);
        }
    }

    Ok(ff_packet)
}

// A reference-counted AVFrame returned by receive_frame (or owned scaler
// output) holds every plane until the last reader is done, even across a
// seek, decoder shutdown or dropped frame. Never clone Video itself: that
// would allocate another frame and copy all of its pixels.
#[cfg(feature = "shared-frames")]
struct FramePlane(Arc<ffmpeg::frame::Video>, usize);

#[cfg(feature = "shared-frames")]
impl AsRef<[u8]> for FramePlane {
    fn as_ref(&self) -> &[u8] {
        self.0.data(self.1)
    }
}

fn video_planes(
    frame: ffmpeg::frame::Video,
    pixel_format: VideoPixelFormat,
) -> Result<VideoPlanes> {
    let count = match pixel_format {
        VideoPixelFormat::Yuv420p => 3,
        VideoPixelFormat::Nv12 => 2,
    };
    // ffmpeg-next casts a signed linesize to usize. Never form a slice from
    // a negative stride: Photon expects top-to-bottom planes.
    if frame.planes() < count || (0..count).any(|i| frame.stride(i) > i32::MAX as usize) {
        return Err(backend_error("invalid video plane layout".into()));
    }
    #[cfg(feature = "shared-frames")]
    let frame = Arc::new(frame);
    let plane = |index| VideoPlane {
        stride: frame.stride(index),
        #[cfg(feature = "shared-frames")]
        bytes: bytes::Bytes::from_owner(FramePlane(frame.clone(), index)),
        #[cfg(not(feature = "shared-frames"))]
        bytes: Arc::from(frame.data(index)),
    };
    Ok(match pixel_format {
        VideoPixelFormat::Yuv420p => VideoPlanes::Yuv420p {
            y: plane(0),
            u: plane(1),
            v: plane(2),
        },
        VideoPixelFormat::Nv12 => VideoPlanes::Nv12 {
            y: plane(0),
            uv: plane(1),
        },
    })
}

fn collect_interleaved_f32_samples(frame: &ffmpeg::frame::Audio) -> Result<Vec<f32>> {
    let expected_format = ffmpeg::format::Sample::F32(ffmpeg::format::sample::Type::Planar);
    if frame.format() != expected_format {
        return Err(audio_backend_error(format!(
            "expected F32 planar frame, got {:?}",
            frame.format()
        )));
    }

    let channels = frame.channels() as usize;
    if channels == 0 {
        return Err(audio_backend_error(
            "decoded audio frame reported zero channels".to_string(),
        ));
    }

    let samples_per_channel = frame.samples();
    let plane_count = frame.planes();
    if plane_count < channels {
        return Err(audio_backend_error(format!(
            "audio frame planes {} smaller than channels {}",
            plane_count, channels
        )));
    }

    let mut interleaved = vec![0.0_f32; samples_per_channel.saturating_mul(channels)];
    for channel in 0..channels {
        let plane = frame.plane::<f32>(channel);
        if plane.len() < samples_per_channel {
            return Err(audio_backend_error(format!(
                "audio frame plane {} length {} smaller than expected {}",
                channel,
                plane.len(),
                samples_per_channel
            )));
        }

        for sample_index in 0..samples_per_channel {
            interleaved[sample_index * channels + channel] = plane[sample_index];
        }
    }

    Ok(interleaved)
}

fn normalized_channel_layout(
    layout: ffmpeg::ChannelLayout,
    channels: u16,
) -> ffmpeg::ChannelLayout {
    if layout.bits() == 0 {
        ffmpeg::ChannelLayout::default(i32::from(channels))
    } else {
        layout
    }
}

fn map_pixel_format(pixel_format: ffmpeg::format::Pixel) -> Option<VideoPixelFormat> {
    match pixel_format {
        ffmpeg::format::Pixel::YUV420P => Some(VideoPixelFormat::Yuv420p),
        ffmpeg::format::Pixel::NV12 => Some(VideoPixelFormat::Nv12),
        _ => None,
    }
}

fn map_color_space(color_space: ffmpeg::color::Space) -> ColorSpace {
    match color_space {
        ffmpeg::color::Space::BT2020NCL | ffmpeg::color::Space::BT2020CL => ColorSpace::Bt2020,
        ffmpeg::color::Space::BT470BG
        | ffmpeg::color::Space::SMPTE170M
        | ffmpeg::color::Space::FCC
        | ffmpeg::color::Space::SMPTE240M => ColorSpace::Bt601,
        _ => ColorSpace::Bt709,
    }
}

/// Detects the luma range, honoring legacy `yuvj*` pixel formats that imply
/// full range even when the range flag is unspecified.
fn map_color_range(range: ffmpeg::color::Range, pixel_format: ffmpeg::format::Pixel) -> ColorRange {
    match range {
        ffmpeg::color::Range::JPEG => ColorRange::Full,
        _ => match pixel_format {
            ffmpeg::format::Pixel::YUVJ420P
            | ffmpeg::format::Pixel::YUVJ422P
            | ffmpeg::format::Pixel::YUVJ444P => ColorRange::Full,
            _ => ColorRange::Limited,
        },
    }
}

fn map_aspect_ratio(ratio: ffmpeg::Rational) -> (u32, u32) {
    let (num, den) = (ratio.numerator(), ratio.denominator());
    if num > 0 && den > 0 {
        (num as u32, den as u32)
    } else {
        (1, 1)
    }
}

fn map_color_transfer(transfer: ffmpeg::color::TransferCharacteristic) -> ColorTransfer {
    match transfer {
        ffmpeg::color::TransferCharacteristic::SMPTE2084 => ColorTransfer::Hdr10,
        ffmpeg::color::TransferCharacteristic::ARIB_STD_B67 => ColorTransfer::Hlg,
        _ => ColorTransfer::Sdr,
    }
}

/// Largest luminance that is meaningful in the PQ range, in cd/m2. Values
/// beyond it (or non-positive/non-finite ones) are treated as absent.
const MAX_MEANINGFUL_NITS: f64 = 10_000.0;

/// Reads HDR mastering metadata (SMPTE ST 2086 + CTA-861.3) from frame side
/// data, returning `None` when the frame carries none of it.
///
/// `ffmpeg-next` exposes side data as raw bytes and does not bind the payload
/// structs, so the two fixed FFmpeg layouts are decoded directly:
///
/// - `AVContentLightMetadata` = `unsigned MaxCLL; unsigned MaxFALL;` in
///   cd/m2 (8 bytes).
/// - `AVMasteringDisplayMetadata` (88 bytes): `display_primaries[3][2]`,
///   `white_point[2]`, `min_luminance`, `max_luminance` as `AVRational`
///   (num/den in cd/m2), then `int has_primaries` and `int has_luminance`.
fn parse_hdr_metadata(frame: &ffmpeg::frame::Video) -> Option<HdrMetadata> {
    let mut metadata = HdrMetadata::default();

    if let Some(side_data) = frame.side_data(ffmpeg::util::frame::side_data::Type::ContentLightLevel)
    {
        let data = side_data.data();
        if data.len() >= 8 {
            metadata.max_cll = sanitize_nits(f64::from(u32_ne(data, 0)));
            metadata.max_fall = sanitize_nits(f64::from(u32_ne(data, 4)));
        }
    }

    if let Some(side_data) =
        frame.side_data(ffmpeg::util::frame::side_data::Type::MasteringDisplayMetadata)
    {
        let data = side_data.data();
        if data.len() >= 88 {
            let has_luminance = i32_ne(data, 84) != 0;
            if has_luminance {
                let num = i32_ne(data, 72);
                let den = i32_ne(data, 76);
                if den > 0 {
                    metadata.mastering_max_luminance =
                        sanitize_nits(f64::from(num) / f64::from(den));
                }
            }
        }
    }

    metadata.is_present().then_some(metadata)
}

fn sanitize_nits(nits: f64) -> Option<f64> {
    (nits.is_finite() && nits > 0.0 && nits <= MAX_MEANINGFUL_NITS).then_some(nits)
}

/// Reads a native-endian `u32` from an FFmpeg struct's raw bytes.
fn u32_ne(data: &[u8], offset: usize) -> u32 {
    u32::from_ne_bytes(
        data[offset..offset + 4]
            .try_into()
            .expect("caller validated the byte range"),
    )
}

/// Reads a native-endian `i32` from an FFmpeg struct's raw bytes.
fn i32_ne(data: &[u8], offset: usize) -> i32 {
    i32::from_ne_bytes(
        data[offset..offset + 4]
            .try_into()
            .expect("caller validated the byte range"),
    )
}

fn media_time_to_ticks(time: MediaTime, time_base: ffmpeg::Rational) -> Option<i64> {
    let num = f64::from(time_base.numerator());
    let den = f64::from(time_base.denominator());
    if !num.is_finite() || !den.is_finite() || num == 0.0 || den == 0.0 {
        return None;
    }

    let seconds = time.as_micros() as f64 / 1_000_000.0;
    let ticks = seconds * (den / num);
    if !ticks.is_finite() {
        return None;
    }

    Some(ticks.round().clamp(i64::MIN as f64, i64::MAX as f64) as i64)
}

fn ticks_to_media_time(ticks: i64, time_base: ffmpeg::Rational) -> Option<MediaTime> {
    let seconds = (ticks as f64) * f64::from(time_base);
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

fn duration_to_ticks(duration: Duration, time_base: ffmpeg::Rational) -> Option<i64> {
    let num = f64::from(time_base.numerator());
    let den = f64::from(time_base.denominator());
    if !num.is_finite() || !den.is_finite() || num == 0.0 || den == 0.0 {
        return None;
    }

    let seconds = duration.as_secs_f64();
    let ticks = seconds * (den / num);
    if !ticks.is_finite() {
        return None;
    }

    Some(ticks.round().clamp(i64::MIN as f64, i64::MAX as f64) as i64)
}

fn frames_to_duration(frames: usize, sample_rate: u32) -> Option<Duration> {
    if sample_rate == 0 {
        return None;
    }

    let micros = (frames as u128 * 1_000_000u128) / u128::from(sample_rate);
    Some(Duration::from_micros(micros.min(u64::MAX as u128) as u64))
}

fn backend_error(message: String) -> EngineError {
    EngineError::Backend {
        component: "ffmpeg-video-decoder",
        message,
    }
}

/// Opens a source for a decoder's fallback path (no published codec
/// parameters). Remote sources get the same protocol options (auth headers,
/// user agent, timeouts, reconnect) the demuxer uses, so remote streams do
/// not silently fail their decoder context opens.
fn open_source_for_decoder(
    source_uri: &str,
    options: &SourceOptions,
    map_error: impl FnOnce(ffmpeg::Error) -> EngineError,
) -> Result<ffmpeg::format::context::Input> {
    if !crate::demuxer::is_remote_uri(source_uri) {
        return ffmpeg::format::input(source_uri).map_err(map_error);
    }
    let dictionary = crate::demuxer::build_protocol_dictionary(source_uri, options);
    ffmpeg::format::input_with_dictionary(source_uri, dictionary).map_err(map_error)
}

fn audio_backend_error(message: String) -> EngineError {
    EngineError::Backend {
        component: "ffmpeg-audio-decoder",
        message,
    }
}

fn subtitle_backend_error(message: String) -> EngineError {
    EngineError::Backend {
        component: "ffmpeg-subtitle-decoder",
        message,
    }
}

/// Looks up demuxer-published parameters for a stream, if a slot is wired.
fn lookup_stream_parameters(
    slot: Option<&ParametersSlot>,
    source_uri: &Arc<str>,
    stream_index: usize,
) -> Option<StreamParameters> {
    slot?.lookup(&StreamKey {
        source_uri: source_uri.clone(),
        stream_index,
    })
}

#[derive(Debug, Clone, Default)]
pub struct FfmpegSubtitleDecoder {
    /// When set, decoder contexts are built from demuxer-published stream
    /// parameters instead of reopening the source.
    pub parameters_slot: Option<ParametersSlot>,
}

impl FfmpegSubtitleDecoder {
    /// Decoder that reads stream parameters published by the demuxer.
    pub fn with_parameters_slot(parameters_slot: ParametersSlot) -> Self {
        Self {
            parameters_slot: Some(parameters_slot),
        }
    }
}

impl SubtitleDecoderWorker for FfmpegSubtitleDecoder {
    fn run(
        self: Box<Self>,
        packet_rx: Receiver<DemuxedPacket>,
        control_rx: Receiver<DecoderControl>,
        cue_tx: Sender<DecodedSubtitleCue>,
    ) -> Result<()> {
        crate::init_ffmpeg()
            .map_err(|err| subtitle_backend_error(format!("failed to initialize ffmpeg: {err}")))?;

        let mut stream_decoders: HashMap<DecoderKey, SubtitleStreamDecoderState> = HashMap::new();
        let mut min_seek_epoch: u64 = 0;
        let mut current_options: Arc<SourceOptions> = Arc::new(SourceOptions::default());
        let mut open_backoff: HashMap<DecoderKey, Instant> = HashMap::new();
        let decode_errors = crate::error::ErrorLogger::default();

        loop {
            let Some(packet) = next_packet(
                &control_rx,
                &packet_rx,
                &mut stream_decoders,
                &mut current_options,
                &mut min_seek_epoch,
                "subtitle decoder control channel",
            )? else {
                return Ok(());
            };

            if packet.seek_epoch < min_seek_epoch {
                continue;
            }

            if packet.stream_kind != StreamKind::Subtitle {
                continue;
            }

            let key = DecoderKey {
                source_uri: packet.source_uri.clone(),
                stream_index: packet.stream_index,
            };

            if !stream_decoders.contains_key(&key) {
                if open_backoff
                    .get(&key)
                    .is_some_and(|last| last.elapsed() < Duration::from_millis(500))
                {
                    continue;
                }
                let parameters = lookup_stream_parameters(
                    self.parameters_slot.as_ref(),
                    &packet.source_uri,
                    packet.stream_index,
                );
                match SubtitleStreamDecoderState::open(
                    packet.source_uri.clone(),
                    packet.stream_index,
                    parameters,
                    current_options.as_ref(),
                ) {
                    Ok(decoder) => {
                        open_backoff.remove(&key);
                        stream_decoders.insert(key.clone(), decoder);
                    }
                    Err(err) => {
                        decode_errors.report(&format!(
                            "subtitle decoder open failed for stream {} in '{}' (retrying): {err}",
                            packet.stream_index, packet.source_uri
                        ));
                        open_backoff.insert(key, Instant::now());
                        continue;
                    }
                }
            }

            let Some(stream_decoder) = stream_decoders.get_mut(&key) else {
                continue;
            };

            if let Err(err) = stream_decoder.decode_packet(&packet, &cue_tx) {
                // Subtitle decode failures are cosmetic; never let one kill
                // the worker (and with it the rest of the pipeline).
                decode_errors.report(&format!(
                    "subtitle decode for stream {} failed (continuing): {err}",
                    packet.stream_index
                ));
            }
        }
    }
}

struct SubtitleStreamDecoderState {
    time_base: ffmpeg::Rational,
    decoder: ffmpeg::codec::decoder::subtitle::Subtitle,
}

impl SubtitleStreamDecoderState {
    fn open(
        source_uri: Arc<str>,
        stream_index: usize,
        parameters: Option<StreamParameters>,
        options: &SourceOptions,
    ) -> Result<Self> {
        let (time_base, context) = match parameters {
            Some(parameters) => {
                if parameters.codec.medium() != ffmpeg::media::Type::Subtitle {
                    return Err(subtitle_backend_error(format!(
                        "published parameters for stream {stream_index} in source '{}' are not subtitles",
                        source_uri
                    )));
                }

                let time_base = parameters.time_base();
                let context = ffmpeg::codec::context::Context::from_parameters(parameters.codec)
                    .map_err(|err| {
                        subtitle_backend_error(format!(
                            "failed to build subtitle decoder context from published parameters for stream {stream_index} in '{}': {err}",
                            source_uri
                        ))
                    })?;
                (time_base, context)
            }
            None => {
                let input = open_source_for_decoder(&source_uri, options, |err| {
                    subtitle_backend_error(format!(
                        "failed to open source '{}' for subtitle stream {stream_index}: {err}",
                        source_uri
                    ))
                })?;

                let Some(stream) = input.stream(stream_index) else {
                    return Err(subtitle_backend_error(format!(
                        "source '{}' does not contain stream index {stream_index}",
                        source_uri
                    )));
                };

                if stream.parameters().medium() != ffmpeg::media::Type::Subtitle {
                    return Err(subtitle_backend_error(format!(
                        "stream index {stream_index} in source '{}' is not a subtitle stream",
                        source_uri
                    )));
                }

                let context =
                    ffmpeg::codec::context::Context::from_parameters(stream.parameters())
                        .map_err(|err| {
                            subtitle_backend_error(format!(
                                "failed to build subtitle decoder context for stream {stream_index} in '{}': {err}",
                                source_uri
                            ))
                        })?;
                (stream.time_base(), context)
            }
        };

        let mut decoder = context.decoder().subtitle().map_err(|err| {
            subtitle_backend_error(format!(
                "failed to open subtitle decoder for stream {stream_index} in '{}': {err}",
                source_uri
            ))
        })?;
        decoder.set_packet_time_base(time_base);

        Ok(Self { time_base, decoder })
    }

    fn decode_packet(&mut self, packet: &DemuxedPacket, cue_tx: &Sender<DecodedSubtitleCue>) -> Result<()> {
        if packet.payload.is_empty() {
            return Ok(());
        }

        let ff_packet = ffmpeg_packet_from_demuxed(packet, self.time_base)?;
        let mut subtitle = ffmpeg::Subtitle::new();

        match self.decoder.decode(&ff_packet, &mut subtitle) {
            Ok(true) => self.emit_cue(&subtitle, packet, cue_tx),
            Ok(false) => {}
            Err(err) => {
                // Subtitle streams frequently contain packets the decoder
                // rejects (malformed or fragmented lines); tolerate them to
                // keep the cue stream alive.
                eprintln!(
                    "subtitle decode failed for stream {}: {err}",
                    packet.stream_index
                );
            }
        }

        Ok(())
    }

    fn emit_cue(
        &self,
        subtitle: &ffmpeg::Subtitle,
        packet: &DemuxedPacket,
        cue_tx: &Sender<DecodedSubtitleCue>,
    ) {
        // FFmpeg's subtitle decode path rescales AVSubtitle.pts into
        // AV_TIME_BASE (microseconds) using the configured packet timebase,
        // so read it directly instead of converting stream ticks again.
        let base_pts = subtitle
            .pts()
            .map(MediaTime::from_micros)
            .or(packet.pts)
            .unwrap_or(MediaTime::ZERO);

        let start = base_pts.saturating_add_micros(i64::from(subtitle.start()) * 1_000);
        let end = base_pts.saturating_add_micros(i64::from(subtitle.end()) * 1_000);
        if end < start {
            return;
        }

        let mut text_lines: Vec<String> = Vec::new();
        let mut bitmaps: Vec<SubtitleBitmap> = Vec::new();
        for rect in subtitle.rects() {
            match rect {
                ffmpeg::codec::subtitle::Rect::Text(text) => {
                    text_lines.push(text.get().to_string());
                }
                ffmpeg::codec::subtitle::Rect::Ass(ass) => {
                    text_lines.push(ass_dialogue_text(ass.get()));
                }
                ffmpeg::codec::subtitle::Rect::Bitmap(_) => {
                    // SAFETY: the rect belongs to the AVSubtitle decoded
                    // above, which outlives this conversion.
                    let converted =
                        unsafe { bitmap_rect_to_rgba(rect.as_ptr()) };
                    match converted {
                        Some(layer) => bitmaps.push(layer),
                        None => eprintln!(
                            "bitmap subtitle cue for stream {} has no decodable pixels; skipping the image",
                            packet.stream_index
                        ),
                    }
                }
                _ => {}
            }
        }

        let text = text_lines.join("\n");
        let bitmap = merge_bitmaps(bitmaps);

        if text.trim().is_empty() && bitmap.is_none() {
            return;
        }

        let cue = SubtitleCue {
            start_micros: start.as_micros(),
            end_micros: end.as_micros(),
            text,
            bitmap,
        };

        // Bounded channel: backpressure when the scheduler cannot keep up is
        // strictly better than unbounded growth (the scheduler only stalls
        // when its consumer is gone anyway).
        let _ = cue_tx.send(DecodedSubtitleCue {
            source_uri: packet.source_uri.clone(),
            cue,
        });
    }
}

/// Converts a decoded ASS/SSA subtitle string into plain dialogue text.
///
/// ASS rects carry dialogue lines in two shapes:
///
/// - Real ASS/SSA content (the `ass` codec) yields full `Dialogue:` lines
///   with ten comma-separated fields: `Layer, Start, End, Style, Name,
///   MarginL, MarginR, MarginV, Effect, Text` (only the final `Text` field
///   is displayed, and it may itself contain commas).
/// - Converted text codecs (SRT, WebVTT-flavoured text, tx3g) yield the same
///   fields without the `Dialogue:` marker and without the `End` field, so
///   nine fields.
///
/// Both shapes are recognized by checking whether the third field is a
/// timestamp (the `End` field). The parser strips the prefix fields, drops
/// `{\...}` override blocks, and translates ASS escapes (`\N`/`\n` become
/// line breaks, `\h` becomes a space). Lines that parse to no dialogue
/// (headers, `Comment:` lines) are dropped.
pub(crate) fn ass_dialogue_text(ass: &str) -> String {
    let mut lines = Vec::new();
    for line in ass.lines() {
        let Some(dialog) = ass_dialogue_fields(line) else {
            continue;
        };

        let text = strip_ass_overrides(dialog);
        if !text.is_empty() {
            lines.push(text);
        }
    }

    lines.join("\n")
}

/// Splits one dialogue line into its displayable text field.
///
/// Returns `None` when the line is not a dialogue line (headers, `Comment:`
/// lines) or does not have the expected field count.
fn ass_dialogue_fields(line: &str) -> Option<&str> {
    let trimmed = line.trim();
    let marked = trimmed
        .strip_prefix("Dialogue:")
        .or_else(|| trimmed.strip_prefix("dialogue:"))
        .map(|rest| rest.trim_start());
    let fields = marked.unwrap_or(trimmed);

    // A dialogue line begins with a numeric layer (`Marked=0` for legacy
    // SSA); anything else is not spoken content.
    if !starts_numeric_or_marked(fields) {
        return None;
    }

    // The third field decides the shape: a timestamp (`0:00:02.50`) means
    // the full `Dialogue:` form with an `End` field, anything else is the
    // converted form without it.
    let has_end_field = nth_field(fields, 2)?.contains(':');
    let text_commas = if has_end_field { 9 } else { 8 };

    let text = split_after(fields, text_commas)?.trim();
    if text.is_empty() {
        return None;
    }

    Some(text)
}

/// The `index`-th comma-separated field (zero-based).
fn nth_field(fields: &str, index: usize) -> Option<&str> {
    let mut rest = fields;
    for _ in 0..index {
        let comma = rest.find(',')?;
        rest = &rest[comma + 1..];
    }
    Some(rest.split(',').next().unwrap_or(rest))
}

/// Everything after the `count`-th comma.
fn split_after(fields: &str, count: usize) -> Option<&str> {
    let mut rest = fields;
    for _ in 0..count {
        let comma = rest.find(',')?;
        rest = &rest[comma + 1..];
    }
    Some(rest)
}

/// Whether `field` begins like a layer field (`0`, `Marked=0`, ...).
fn starts_numeric_or_marked(fields: &str) -> bool {
    fields
        .strip_prefix("Marked=")
        .map_or_else(
            || fields.chars().next().is_some_and(|first| first.is_ascii_digit()),
            |rest| rest.chars().next().is_some_and(|first| first.is_ascii_digit()),
        )
}

/// Removes `{\...}` inline override blocks and expands ASS escapes.
fn strip_ass_overrides(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find('{') {
        out.push_str(&rest[..open]);
        let Some(close) = rest[open..].find('}') else {
            // Unterminated block: everything from `{` on is an override.
            return out;
        };
        rest = &rest[open + close + 1..];
    }
    out.push_str(rest);

    out.replace("\\N", "\n")
        .replace("\\n", "\n")
        .replace("\\h", " ")
}

/// Converts one decoded bitmap subtitle rect into a packed RGBA8 layer.
///
/// Bitmap subtitle formats (PGS, DVB, DVD) store palette-indexed pixels in
/// `data[0]` (with `linesize[0]` stride) and an ARGB palette in `data[1]`:
/// little-endian `0xAABBGGRR` words, so the byte order per entry is B, G, R,
/// A. A `None` result means the rect cannot be converted (no pixels or no
/// palette) and the image should be skipped.
unsafe fn bitmap_rect_to_rgba(
    rect: *const ffmpeg::ffi::AVSubtitleRect,
) -> Option<SubtitleBitmap> {
    // SAFETY: the pointer belongs to the AVSubtitle the caller just decoded;
    // its planes, linesize, and palette stay valid for as long as the
    // subtitle is alive, which covers the copy below.
    let rect: &ffmpeg::ffi::AVSubtitleRect = unsafe { &*rect };

    let width = rect.w.max(0) as u32;
    let height = rect.h.max(0) as u32;
    let stride = rect.linesize[0].max(0) as usize;
    let indices = rect.data[0].cast_const();
    let palette = rect.data[1].cast_const();
    if width == 0 || height == 0 || stride == 0 || indices.is_null() || palette.is_null() {
        return None;
    }

    let palette_words = palette.cast::<u32>();
    let mut rgba = Vec::with_capacity(width as usize * height as usize * 4);

    // SAFETY: every subtitle bitmap format stores a 256-entry palette in
    // data[1], which covers any 8-bit pixel index; the index plane has
    // `height` rows of `stride` bytes.
    for y in 0..height as usize {
        let row = unsafe { std::slice::from_raw_parts(indices.add(y * stride), width as usize) };
        for &index in row {
            let entry = unsafe { *palette_words.add(index as usize) };
            // Little-endian palette word: B, G, R, A bytes.
            rgba.extend_from_slice(&entry.to_le_bytes());
        }
    }

    Some(SubtitleBitmap {
        rgba: Arc::from(rgba.into_boxed_slice()),
        width,
        height,
        x: rect.x.max(0) as u32,
        y: rect.y.max(0) as u32,
    })
}

/// Composites decoded bitmap rects into one layer covering their union.
///
/// Bitmap subtitle packets usually carry a single rect; multiple rects are
/// composited over each other in decode order so nothing is dropped.
fn merge_bitmaps(mut bitmaps: Vec<SubtitleBitmap>) -> Option<SubtitleBitmap> {
    let first = bitmaps.pop()?;
    if bitmaps.is_empty() {
        return Some(first);
    }

    let mut origin_x = first.x;
    let mut origin_y = first.y;
    let mut extent_x = first.x + first.width;
    let mut extent_y = first.y + first.height;
    for layer in &bitmaps {
        origin_x = origin_x.min(layer.x);
        origin_y = origin_y.min(layer.y);
        extent_x = extent_x.max(layer.x + layer.width);
        extent_y = extent_y.max(layer.y + layer.height);
    }

    let width = extent_x - origin_x;
    let height = extent_y - origin_y;
    let mut canvas = vec![0u8; width as usize * height as usize * 4];
    for layer in std::iter::once(first).chain(bitmaps) {
        let base_x = (layer.x - origin_x) as usize;
        let base_y = (layer.y - origin_y) as usize;
        let row_bytes = layer.width as usize * 4;
        for row in 0..layer.height as usize {
            let src = &layer.rgba[row * row_bytes..(row + 1) * row_bytes];
            let dst_row = (base_y + row) * width as usize * 4 + base_x * 4;
            for (dst, src) in canvas[dst_row..dst_row + src.len()]
                .chunks_exact_mut(4)
                .zip(src.chunks_exact(4))
            {
                let alpha = u32::from(src[3]);
                if alpha == 255 {
                    dst.copy_from_slice(src);
                } else if alpha > 0 {
                    // Porter-Duff "over" on straight alpha.
                    for (channel, source) in dst.iter_mut().zip(src.iter()).take(3) {
                        *channel = ((u32::from(*source) * alpha
                            + u32::from(*channel) * (255 - alpha))
                            / 255) as u8;
                    }
                    dst[3] = u32::from(dst[3]).max(alpha) as u8;
                }
            }
        }
    }

    Some(SubtitleBitmap {
        rgba: Arc::from(canvas.into_boxed_slice()),
        width,
        height,
        x: origin_x,
        y: origin_y,
    })
}

#[cfg(test)]
mod planes;

#[cfg(test)]
mod idle_tests {
    use super::*;
    use crossbeam_channel::bounded;

    #[test]
    fn source_change_during_a_blocked_send_keeps_new_options() {
        let (tx, rx) = bounded(1);
        let (output, _frames) = bounded(0);
        let mut options = Arc::new(SourceOptions::default());
        let next = Arc::new(SourceOptions::default().with_timeout(Duration::from_secs(3)));
        tx.send(DecoderControl::SetSource {
            source_uri: "second".into(),
            options: next.clone(),
        })
        .unwrap();
        let outcome = send_frame_with_control(&rx, &mut 0, &output, 99, "test").unwrap();
        assert!(!outcome.finish(&mut HashMap::<DecoderKey, ()>::new(), &mut options));
        assert!(Arc::ptr_eq(&next, &options));
    }

    #[test]
    fn flush_preempts_an_available_frame_slot_and_preserves_the_epoch() {
        let (tx, rx) = bounded(2);
        let (output, frames) = bounded(1);
        let (reply_tx, reply_rx) = bounded(1);
        tx.send(DecoderControl::SetSeekEpoch { epoch: 7 }).unwrap();
        tx.send(DecoderControl::FlushAndSync { reply_tx }).unwrap();
        let mut epoch = 0;
        let result = send_frame_with_control(&rx, &mut epoch, &output, 99, "test").unwrap();
        assert!(matches!(result, DecodeOutcome::Flushed));
        assert_eq!(epoch, 7);
        assert!(frames.is_empty());
        reply_rx.try_recv().unwrap().unwrap();
    }

    #[test]
    fn a_parked_decoder_wakes_for_output_capacity_or_shutdown() {
        for shutdown in [false, true] {
            let (tx, rx) = bounded(1);
            let (output, frames) = bounded(1);
            output.send(1).unwrap();
            let worker = thread::spawn(move || {
                let mut epoch = 0;
                send_frame_with_control(&rx, &mut epoch, &output, 2, "test").unwrap()
            });
            if shutdown {
                tx.send(DecoderControl::Shutdown).unwrap();
                assert!(matches!(worker.join().unwrap(), DecodeOutcome::Shutdown));
                assert_eq!(frames.try_recv().unwrap(), 1);
                assert!(frames.is_empty());
            } else {
                assert_eq!(frames.try_recv().unwrap(), 1);
                assert_eq!(frames.recv_timeout(Duration::from_secs(2)).unwrap(), 2);
                assert!(matches!(worker.join().unwrap(), DecodeOutcome::Continue));
            }
        }
    }

    #[test]
    fn control_wakes_an_idle_decoder_without_packets() {
        let (tx, rx) = bounded(3);
        let (_keep_open, packets) = bounded(1);
        let (reply_tx, reply_rx) = bounded(1);
        let worker = thread::spawn(move || {
            let mut epoch = 0;
            let result = next_packet(
                &rx,
                &packets,
                &mut HashMap::<DecoderKey, ()>::new(),
                &mut Arc::new(SourceOptions::default()),
                &mut epoch,
                "test decoder",
            );
            assert!(result.unwrap().is_none());
            assert_eq!(epoch, 42);
        });
        tx.send(DecoderControl::SetSeekEpoch { epoch: 42 }).unwrap();
        tx.send(DecoderControl::FlushAndSync { reply_tx }).unwrap();
        reply_rx.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        tx.send(DecoderControl::Shutdown).unwrap();
        worker.join().unwrap();
    }
}

#[cfg(test)]
mod tests {
    use ffmpeg_next as ffmpeg;
    use std::sync::Arc;

    use super::{ass_dialogue_text, map_color_transfer, map_pixel_format, merge_bitmaps};
    use crate::core::{ColorTransfer, VideoPixelFormat};
    use crate::events::SubtitleBitmap;

    #[test]
    fn unsupported_pixel_formats_trigger_auto_convert() {
        // Formats outside {YUV420P, NV12} map to None, which makes the decoder
        // scale them to 8-bit YUV420P — this is how 10-bit sources
        // (yuv420p10le, P010) are handled.
        assert_eq!(
            map_pixel_format(ffmpeg::format::Pixel::YUV420P),
            Some(VideoPixelFormat::Yuv420p)
        );
        assert_eq!(
            map_pixel_format(ffmpeg::format::Pixel::NV12),
            Some(VideoPixelFormat::Nv12)
        );
        assert_eq!(map_pixel_format(ffmpeg::format::Pixel::YUV420P10LE), None);
        assert_eq!(map_pixel_format(ffmpeg::format::Pixel::P010LE), None);
    }

    #[test]
    fn hdr_transfer_characteristics_are_detected() {
        assert_eq!(
            map_color_transfer(ffmpeg::color::TransferCharacteristic::SMPTE2084),
            ColorTransfer::Hdr10
        );
        assert_eq!(
            map_color_transfer(ffmpeg::color::TransferCharacteristic::ARIB_STD_B67),
            ColorTransfer::Hlg
        );
        assert_eq!(
            map_color_transfer(ffmpeg::color::TransferCharacteristic::BT709),
            ColorTransfer::Sdr
        );
        assert_eq!(
            map_color_transfer(ffmpeg::color::TransferCharacteristic::Unspecified),
            ColorTransfer::Sdr
        );
    }

    #[test]
    fn ass_dialogue_fields_and_tags_are_stripped() {
        let line = "Dialogue: 0,0:00:00.20,0:00:02.50,Default,,0,0,0,,Hello {\\i1}world{\\i0}!";
        assert_eq!(ass_dialogue_text(line), "Hello world!");

        // Text with commas survives: everything past the ninth comma is text.
        let commas = "Dialogue: 0,0:00:01.00,0:00:02.00,Sign,,0,0,0,,-1, 2, 3";
        assert_eq!(ass_dialogue_text(commas), "-1, 2, 3");
    }

    #[test]
    fn srt_converted_ass_lines_parse_without_dialogue_prefix() {
        // SRT (and similar) codecs are converted to ASS without the
        // `Dialogue:` marker and without the `End` field.
        assert_eq!(
            ass_dialogue_text("0,0,Default,,0,0,0,,Hello cue one"),
            "Hello cue one"
        );
        assert_eq!(
            ass_dialogue_text("0,1.5,Sign,,0,0,0,,-1, 2, 3"),
            "-1, 2, 3"
        );
    }

    #[test]
    fn ass_dialogue_escapes_are_translated() {
        let line = "Dialogue: 0,0:00:00.00,0:00:01.00,Default,,0,0,0,,line one\\Nline two\\hend";
        assert_eq!(ass_dialogue_text(line), "line one\nline two end");
    }

    #[test]
    fn ass_non_dialogue_lines_are_dropped() {
        let input = "[Script Info]\nTitle: test\nComment: not spoken\n";
        assert_eq!(ass_dialogue_text(input), "");

        let mixed = "Comment: notes\nDialogue: 0,0:00:00.00,0:00:01.00,Default,,0,0,0,,shown";
        assert_eq!(ass_dialogue_text(mixed), "shown");
    }

    #[test]
    fn ass_unterminated_override_block_is_dropped() {
        let line = "Dialogue: 0,0:00:00.00,0:00:01.00,Default,,0,0,0,,text {\\i1never closed";
        assert_eq!(ass_dialogue_text(line), "text ");
    }

    #[test]
    fn ass_malformed_dialogue_line_yields_nothing() {
        // An `End`-timestamp line missing its fixed fields is not
        // salvageable: silently exposing the tail would corrupt the text.
        let line = "Dialogue: 0,0:00:00.00,0:00:01.00,Default,just text";
        assert_eq!(ass_dialogue_text(line), "");
    }

    #[test]
    fn merged_bitmap_covers_union_of_rects() {
        let layer = |x: u32, y: u32, width: u32, height: u32, rgba: &[u8]| SubtitleBitmap {
            rgba: Arc::from(rgba),
            width,
            height,
            x,
            y,
        };

        let first = layer(0, 0, 1, 1, &[1, 2, 3, 255]);
        let second = layer(2, 1, 1, 1, &[4, 5, 6, 0]);

        let merged = merge_bitmaps(vec![first, second]).expect("two rects merge into one canvas");
        assert_eq!((merged.x, merged.y, merged.width, merged.height), (0, 0, 3, 2));

        // The opaque pixel is composited at its original position; the
        // fully transparent pixel stays transparent.
        assert_eq!(&merged.rgba[0..4], &[1, 2, 3, 255]);
        assert_eq!(&merged.rgba[2 * 4..3 * 4], &[0, 0, 0, 0]);
    }
}
