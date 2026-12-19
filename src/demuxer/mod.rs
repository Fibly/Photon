use std::{
    fmt,
    sync::Arc,
    time::Duration,
};

use crossbeam_channel::{Receiver, Sender};

#[cfg(feature = "ffmpeg")]
mod ffmpeg_backend;

use crate::{
    error::{EngineError, Result},
    events::EventSink,
};

#[cfg(feature = "ffmpeg")]
pub use ffmpeg_backend::{FfmpegDemuxer, FfmpegDemuxerConfig};

#[cfg(feature = "ffmpeg")]
pub(crate) use ffmpeg_backend::build_protocol_dictionary;

/// Transport options for remote/streaming sources: auth headers, timeouts,
/// reconnect policy, and an optional on-disk cache.
///
/// Header values never appear in `Debug` output (which is where log lines and
/// error reports take their text), and query strings of remote URIs are
/// stripped by `sanitize_source_uri` before they reach event payloads or
/// error messages.
#[derive(Clone, Default)]
pub struct SourceOptions {
    /// HTTP headers sent with every request (e.g. `Authorization`).
    headers: Vec<(String, String)>,
    user_agent: Option<String>,
    /// Bound on connect and read waits. Maps to FFmpeg's `rw_timeout`
    /// (native protocol opens) and the HTTP client's own timeouts.
    timeout: Option<Duration>,
    /// Reconnect after network EOF/disconnect instead of failing the source.
    reconnect: bool,
    /// Raw pass-through AVOptions (`probesize`, `analyzeduration`,
    /// `http_persistent`, ...).
    extra_options: Vec<(String, String)>,
    /// Shared on-disk cache for progressive (`Range`-capable) sources.
    cache: Option<Arc<crate::cache::SourceCache>>,
    /// Stable per-source identity used as the cache key (e.g. a Jellyfin
    /// item/source id). Defaults to a hash of the sanitized URI.
    cache_key: Option<String>,
}

impl SourceOptions {
    /// Builder: sends an HTTP header with every request for this source.
    pub fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Builder: overrides the HTTP user agent.
    pub fn with_user_agent(mut self, user_agent: impl Into<String>) -> Self {
        self.user_agent = Some(user_agent.into());
        self
    }

    /// Builder: bounds connect/read waits at `timeout` (0 disables).
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Builder: reconnect after network EOF/disconnect.
    pub fn with_reconnect(mut self, reconnect: bool) -> Self {
        self.reconnect = reconnect;
        self
    }

    /// Builder: pass-through AVOption for the FFmpeg open.
    pub fn with_option(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_options.push((name.into(), value.into()));
        self
    }

    /// Builder: reads the source through `cache` (opt-in disk cache).
    pub fn with_cache(
        mut self,
        cache: impl Into<Arc<crate::cache::SourceCache>>,
        cache_key: Option<String>,
    ) -> Self {
        self.cache = Some(cache.into());
        self.cache_key = cache_key;
        self
    }

    pub fn headers(&self) -> &[(String, String)] {
        &self.headers
    }

    pub fn user_agent(&self) -> Option<&str> {
        self.user_agent.as_deref()
    }

    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    pub fn reconnect(&self) -> bool {
        self.reconnect
    }

    pub fn extra_options(&self) -> &[(String, String)] {
        &self.extra_options
    }

    pub fn cache(&self) -> Option<&Arc<crate::cache::SourceCache>> {
        self.cache.as_ref()
    }

    pub fn cache_key(&self) -> Option<&str> {
        self.cache_key.as_deref()
    }
}

impl fmt::Debug for SourceOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourceOptions")
            .field("headers", &format_args!("[{} header(s)]", self.headers.len()))
            .field("user_agent", &self.user_agent)
            .field("timeout", &self.timeout)
            .field("reconnect", &self.reconnect)
            .field("extra_options", &self.extra_options)
            .field(
                "cache",
                &self.cache.as_ref().map(|_| "SourceCache").is_some(),
            )
            .field("cache_key", &self.cache_key)
            .finish()
    }
}

/// Strips query strings and fragments from a remote URI so tokens never land
/// in logs, event payloads, or cache metadata.
#[cfg(feature = "ffmpeg")]
pub(crate) fn sanitize_source_uri(uri: &str) -> String {
    let sanitized = uri.split(['?', '#']).next().unwrap_or(uri);
    sanitized.to_string()
}

/// True when a URI is an HTTP(S) remote source.
#[cfg(feature = "ffmpeg")]
pub(crate) fn is_remote_uri(uri: &str) -> bool {
    uri.starts_with("http://") || uri.starts_with("https://")
}

#[derive(Debug, Clone)]
pub struct MediaSource {
    pub base: crate::core::Base,
    pub uri: String,
    /// Per-kind stream choice. Unspecified kinds pick the demuxer default
    /// (first stream of that kind).
    pub stream_selection: StreamSelection,
    /// Transport options (auth headers, timeouts, reconnect, cache). Local
    /// files need none; `Default` keeps that behavior. Boxed so `MediaSource`
    /// stays small for the control-channel enums that carry it.
    pub options: Box<SourceOptions>,
}

impl MediaSource {
    pub fn new(uri: impl Into<String>) -> Self {
        Self {
            base: crate::core::Base::new(),
            uri: uri.into(),
            stream_selection: StreamSelection::default(),
            options: Box::new(SourceOptions::default()),
        }
    }

    /// Selects specific streams by container stream index. A request that
    /// does not name a stream of the requested kind falls back to the
    /// demuxer default (first stream of that kind).
    pub fn with_stream_selection(mut self, selection: StreamSelection) -> Self {
        self.stream_selection = selection;
        self
    }

    /// Attaches transport options for a remote/streaming source.
    pub fn with_options(mut self, options: SourceOptions) -> Self {
        self.options = Box::new(options);
        self
    }

    pub fn stream_selection(&self) -> StreamSelection {
        self.stream_selection
    }

    pub fn options(&self) -> &SourceOptions {
        &self.options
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
        /// Open-cancel token shared with the runtime: the runtime flips it
        /// when this load is superseded by a newer load, a stop, or a
        /// shutdown. The demuxer's FFmpeg interrupt callback polls it so a
        /// stalled network open/read aborts promptly instead of wedging the
        /// worker thread until its timeout fires.
        cancel: Arc<std::sync::atomic::AtomicBool>,
    },
    /// Read the initial video decoding lead from the current position.
    PrimeVideo,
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
