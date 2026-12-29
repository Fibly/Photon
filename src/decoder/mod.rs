use std::{sync::Arc, time::Duration};

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};

#[cfg(feature = "ffmpeg")]
mod ffmpeg_backend;

use crate::{
    core::{
        Base, ColorRange, ColorSpace, ColorTransfer, HasBase, HdrMetadata, MediaTime, StreamKind,
        VideoPixelFormat,
    },
    demuxer::{DemuxedPacket, SourceOptions},
    error::{EngineError, Result},
    events::SubtitleCue,
};

#[cfg(feature = "ffmpeg")]
pub use ffmpeg_backend::{
    FfmpegAudioDecoder, FfmpegAudioDecoderConfig, FfmpegSubtitleDecoder, FfmpegVideoDecoder,
    FfmpegVideoDecoderConfig,
};

/// One decoded subtitle cue, tagged with the source it belongs to.
///
/// The source tag lets the runtime's subtitle scheduler drop cues that were
/// decoded for a source that has since been replaced (decode-time emission
/// and scheduler resets are asynchronous and could otherwise interleave).
#[derive(Debug, Clone)]
pub struct DecodedSubtitleCue {
    pub source_uri: Arc<str>,
    pub cue: SubtitleCue,
}

#[derive(Debug, Default)]
pub struct NoopSubtitleDecoder;

impl SubtitleDecoderWorker for NoopSubtitleDecoder {
    fn run(
        self: Box<Self>,
        packet_rx: Receiver<DemuxedPacket>,
        control_rx: Receiver<DecoderControl>,
        _cue_tx: Sender<DecodedSubtitleCue>,
    ) -> Result<()> {
        let _ = self;

        loop {
            match control_rx.try_recv() {
                Ok(DecoderControl::SetSource { .. })
                | Ok(DecoderControl::Flush)
                | Ok(DecoderControl::SetSeekEpoch { .. }) => continue,
                Ok(DecoderControl::FlushAndSync { reply_tx }) => {
                    let _ = reply_tx.send(Ok(()));
                    continue;
                }
                Ok(DecoderControl::Shutdown) => return Ok(()),
                Err(crossbeam_channel::TryRecvError::Empty) => {}
                Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    return Err(EngineError::ChannelDisconnected {
                        channel: "subtitle decoder control channel",
                    });
                }
            }

            match packet_rx.recv_timeout(Duration::from_millis(8)) {
                Ok(_) => {}
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            }
        }
    }
}

/// Immutable pixels. With `shared-frames` a plane can keep the decoder's
/// original storage alive. Both representations dereference to `[u8]`.
#[cfg(feature = "shared-frames")]
pub type PlaneBytes = bytes::Bytes;
#[cfg(not(feature = "shared-frames"))]
pub type PlaneBytes = Arc<[u8]>;

#[derive(Debug, Clone)]
pub struct VideoPlane {
    pub bytes: PlaneBytes,
    pub stride: usize,
}

impl VideoPlane {
    pub fn from_bytes(bytes: Vec<u8>, stride: usize) -> Self {
        Self {
            bytes: bytes.into(),
            stride,
        }
    }
}

#[derive(Debug, Clone)]
pub enum VideoPlanes {
    Yuv420p {
        y: VideoPlane,
        u: VideoPlane,
        v: VideoPlane,
    },
    Nv12 {
        y: VideoPlane,
        uv: VideoPlane,
    },
}

#[derive(Debug, Clone)]
pub struct DecodedVideoFrame {
    pub base: Base,
    pub stream_index: usize,
    pub stream_kind: StreamKind,
    pub pts: MediaTime,
    pub duration: Option<Duration>,
    pub width: u32,
    pub height: u32,
    pub pixel_format: VideoPixelFormat,
    pub color_space: ColorSpace,
    pub color_range: ColorRange,
    /// Transfer characteristic; `Hdr10`/`Hlg` mark HDR sources.
    pub color_transfer: ColorTransfer,
    /// HDR mastering metadata (MaxCLL/MaxFALL, mastering display peak) from
    /// frame side data; `None` when the source carries none.
    pub hdr_metadata: Option<HdrMetadata>,
    /// Pixel aspect ratio as `(numerator, denominator)`; `(1, 1)` when square.
    pub sample_aspect_ratio: (u32, u32),
    pub planes: VideoPlanes,
}

impl DecodedVideoFrame {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        stream_index: usize,
        pts: MediaTime,
        duration: Option<Duration>,
        width: u32,
        height: u32,
        pixel_format: VideoPixelFormat,
        color_space: ColorSpace,
        color_range: ColorRange,
        color_transfer: ColorTransfer,
        sample_aspect_ratio: (u32, u32),
        planes: VideoPlanes,
    ) -> Self {
        Self {
            base: Base::new(),
            stream_index,
            stream_kind: StreamKind::Video,
            pts,
            duration,
            width,
            height,
            pixel_format,
            color_space,
            color_range,
            color_transfer,
            hdr_metadata: None,
            sample_aspect_ratio,
            planes,
        }
    }
}

impl HasBase for DecodedVideoFrame {
    fn base(&self) -> &Base {
        &self.base
    }
}

pub trait VideoFrameSink: Send + Sync {
    fn push_video_frame(&self, frame: DecodedVideoFrame) -> Result<()>;
}

#[derive(Debug, Clone)]
pub struct DecodedAudioFrame {
    pub base: Base,
    pub stream_index: usize,
    pub stream_kind: StreamKind,
    pub pts: MediaTime,
    pub duration: Option<Duration>,
    pub sample_rate: u32,
    pub channels: u16,
    pub samples: Arc<[f32]>,
}

impl DecodedAudioFrame {
    pub fn new(
        stream_index: usize,
        pts: MediaTime,
        duration: Option<Duration>,
        sample_rate: u32,
        channels: u16,
        samples: Arc<[f32]>,
    ) -> Result<Self> {
        if sample_rate == 0 {
            return Err(EngineError::InvalidAudioChunk {
                reason: "sample_rate must be greater than zero".to_string(),
            });
        }

        if channels == 0 {
            return Err(EngineError::InvalidAudioChunk {
                reason: "channels must be greater than zero".to_string(),
            });
        }

        if samples.len() % channels as usize != 0 {
            return Err(EngineError::InvalidAudioChunk {
                reason: format!(
                    "sample buffer len {} is not divisible by channels {}",
                    samples.len(),
                    channels
                ),
            });
        }

        Ok(Self {
            base: Base::new(),
            stream_index,
            stream_kind: StreamKind::Audio,
            pts,
            duration,
            sample_rate,
            channels,
            samples,
        })
    }

    pub fn frames(&self) -> usize {
        self.samples.len() / self.channels as usize
    }
}

impl HasBase for DecodedAudioFrame {
    fn base(&self) -> &Base {
        &self.base
    }
}

#[derive(Debug, Clone)]
pub enum DecoderControl {
    SetSource {
        source_uri: Arc<str>,
        /// Transport options of the source (auth headers, timeouts, cache),
        /// used by a decoder's fallback open when no codec parameters were
        /// published for the stream being decoded.
        options: Arc<SourceOptions>,
    },
    Flush,
    FlushAndSync {
        reply_tx: Sender<Result<()>>,
    },
    /// Drop every packet whose [`DemuxedPacket::seek_epoch`] is lower than
    /// this: those were read before the seek that started this generation
    /// and would otherwise decode into stale frames after the flush.
    SetSeekEpoch {
        epoch: u64,
    },
    Shutdown,
}

pub trait VideoDecoderWorker: Send + 'static {
    fn run(
        self: Box<Self>,
        packet_rx: Receiver<DemuxedPacket>,
        control_rx: Receiver<DecoderControl>,
        frame_tx: Sender<DecodedVideoFrame>,
    ) -> Result<()>;
}

pub trait AudioDecoderWorker: Send + 'static {
    fn run(
        self: Box<Self>,
        packet_rx: Receiver<DemuxedPacket>,
        control_rx: Receiver<DecoderControl>,
        frame_tx: Sender<DecodedAudioFrame>,
    ) -> Result<()>;
}

/// Worker that decodes subtitle packets into cues and forwards them to the
/// runtime's scheduler, which publishes them to subscribers at display time.
pub trait SubtitleDecoderWorker: Send + 'static {
    fn run(
        self: Box<Self>,
        packet_rx: Receiver<DemuxedPacket>,
        control_rx: Receiver<DecoderControl>,
        cue_tx: Sender<DecodedSubtitleCue>,
    ) -> Result<()>;
}

#[derive(Debug, Default)]
pub struct NoopVideoDecoder;

impl VideoDecoderWorker for NoopVideoDecoder {
    fn run(
        self: Box<Self>,
        packet_rx: Receiver<DemuxedPacket>,
        control_rx: Receiver<DecoderControl>,
        _frame_tx: Sender<DecodedVideoFrame>,
    ) -> Result<()> {
        let _ = self;

        loop {
            match control_rx.try_recv() {
                Ok(DecoderControl::SetSource { .. })
                | Ok(DecoderControl::Flush)
                | Ok(DecoderControl::SetSeekEpoch { .. }) => continue,
                Ok(DecoderControl::FlushAndSync { reply_tx }) => {
                    let _ = reply_tx.send(Ok(()));
                    continue;
                }
                Ok(DecoderControl::Shutdown) => return Ok(()),
                Err(crossbeam_channel::TryRecvError::Empty) => {}
                Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    return Err(EngineError::ChannelDisconnected {
                        channel: "decoder control channel",
                    });
                }
            }

            match packet_rx.recv_timeout(Duration::from_millis(8)) {
                Ok(_) => {}
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            }
        }
    }
}

#[derive(Debug, Default)]
pub struct NoopAudioDecoder;

impl AudioDecoderWorker for NoopAudioDecoder {
    fn run(
        self: Box<Self>,
        packet_rx: Receiver<DemuxedPacket>,
        control_rx: Receiver<DecoderControl>,
        _frame_tx: Sender<DecodedAudioFrame>,
    ) -> Result<()> {
        let _ = self;

        loop {
            match control_rx.try_recv() {
                Ok(DecoderControl::SetSource { .. })
                | Ok(DecoderControl::Flush)
                | Ok(DecoderControl::SetSeekEpoch { .. }) => continue,
                Ok(DecoderControl::FlushAndSync { reply_tx }) => {
                    let _ = reply_tx.send(Ok(()));
                    continue;
                }
                Ok(DecoderControl::Shutdown) => return Ok(()),
                Err(crossbeam_channel::TryRecvError::Empty) => {}
                Err(crossbeam_channel::TryRecvError::Disconnected) => {
                    return Err(EngineError::ChannelDisconnected {
                        channel: "audio decoder control channel",
                    });
                }
            }

            match packet_rx.recv_timeout(Duration::from_millis(8)) {
                Ok(_) => {}
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            }
        }
    }
}
