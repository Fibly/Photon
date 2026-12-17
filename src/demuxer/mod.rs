use std::{sync::Arc, time::Duration};

use crossbeam_channel::{Receiver, Sender};

#[cfg(feature = "ffmpeg")]
mod ffmpeg_backend;

use crate::{
    error::{EngineError, Result},
    events::EventSink,
};

#[cfg(feature = "ffmpeg")]
pub use ffmpeg_backend::{FfmpegDemuxer, FfmpegDemuxerConfig};

#[derive(Debug, Clone)]
pub struct MediaSource {
    pub base: crate::core::Base,
    pub uri: String,
    /// Per-kind stream choice. Unspecified kinds pick the demuxer default
    /// (first stream of that kind).
    pub stream_selection: StreamSelection,
}

impl MediaSource {
    pub fn new(uri: impl Into<String>) -> Self {
        Self {
            base: crate::core::Base::new(),
            uri: uri.into(),
            stream_selection: StreamSelection::default(),
        }
    }

    /// Selects specific streams by container stream index. A request that
    /// does not name a stream of the requested kind falls back to the
    /// demuxer default (first stream of that kind).
    pub fn with_stream_selection(mut self, selection: StreamSelection) -> Self {
        self.stream_selection = selection;
        self
    }

    pub fn stream_selection(&self) -> StreamSelection {
        self.stream_selection
    }
}

impl crate::core::HasBase for MediaSource {
    fn base(&self) -> &crate::core::Base {
        &self.base
    }
}

/// Explicit per-kind stream selection for a [`MediaSource`].
///
/// `None` means "demuxer default" (the first stream of that kind); `Some`
/// names a container stream index, which is honored when a stream of the
/// matching kind carries that index and silently falls back to the default
/// otherwise.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StreamSelection {
    pub video: Option<usize>,
    pub audio: Option<usize>,
    pub subtitle: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct DemuxedPacket {
    pub base: crate::core::Base,
    pub source_uri: Arc<str>,
    pub stream_kind: crate::core::StreamKind,
    pub stream_index: usize,
    pub pts: Option<crate::core::MediaTime>,
    pub dts: Option<crate::core::MediaTime>,
    pub duration: Option<Duration>,
    pub payload: Vec<u8>,
    /// Orderly end-of-stream marker emitted by the demuxer after the last
    /// packet of a source. It travels through the same packet channel as
    /// media packets so decoders only flush their buffered final frames once
    /// every real packet ahead of them has been decoded.
    pub end_of_stream: bool,
    /// Seek generation this packet belongs to. Packets read before the
    /// demuxer applied a seek carry a lower epoch than the seek's, letting
    /// downstream stages drop stale in-flight packets instead of decoding
    /// frames from the pre-seek position after the flush.
    pub seek_epoch: u64,
}

impl crate::core::HasBase for DemuxedPacket {
    fn base(&self) -> &crate::core::Base {
        &self.base
    }
}

pub trait PacketSink: Send + Sync {
    fn push_packet(&self, packet: DemuxedPacket) -> Result<()>;
}

#[derive(Debug, Clone)]
pub enum DemuxControl {
    Load {
        source: MediaSource,
    },
    Play,
    Pause,
    /// `epoch` is the seek generation: the demuxer stamps every packet it
    /// reads afterwards with it, so consumers can discard anything older.
    Seek {
        target: crate::core::MediaTime,
        epoch: u64,
    },
    /// Releases the packet hold a [`DemuxControl::Seek`] installed. The
    /// runtime sends this after every downstream stage has been flushed, so
    /// post-seek packets can never race the flush chain and lose the keyframe
    /// the decoder needs. While paused, releasing the hold lets the demuxer
    /// emit just enough packets to satisfy the pending seek target (paused
    /// scrubbing), then it parks again.
    ResumeAfterSeek,
    Stop,
    Shutdown,
}

/// Worker that reads a media source into [`DemuxedPacket`]s.
///
/// `event_sink` receives load results (including
/// [`crate::events::PlaybackEvent::LoadFailed`]), probed source metadata, and
/// end-of-stream notifications.
pub trait DemuxerWorker: Send + 'static {
    fn run(
        self: Box<Self>,
        control_rx: Receiver<DemuxControl>,
        packet_tx: Sender<DemuxedPacket>,
        event_sink: EventSink,
    ) -> Result<()>;
}

#[derive(Debug, Default)]
pub struct NoopDemuxer;

impl DemuxerWorker for NoopDemuxer {
    fn run(
        self: Box<Self>,
        control_rx: Receiver<DemuxControl>,
        _packet_tx: Sender<DemuxedPacket>,
        _event_sink: EventSink,
    ) -> Result<()> {
        loop {
            match control_rx.recv() {
                Ok(DemuxControl::Shutdown) => return Ok(()),
                Ok(_) => {}
                Err(_) => {
                    return Err(EngineError::ChannelDisconnected {
                        channel: "demux control channel",
                    });
                }
            }
        }
    }
}
