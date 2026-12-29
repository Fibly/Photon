pub mod audio;
pub mod cache;
pub mod clock;
#[cfg(feature = "ffmpeg")]
pub mod codec_parameters;
pub mod core;
pub mod decoder;
pub mod demuxer;
pub mod engine;
pub mod error;
pub mod events;
#[cfg(all(feature = "vulkan", feature = "ffmpeg", feature = "audio"))]
pub mod player;
pub mod renderer;

pub use error::{EngineError, Result};

/// Initialize FFmpeg once for the process. The bindings populate shared
/// error strings, so decoder, demuxer and application workers must not
/// call their initializer concurrently.
#[cfg(feature = "ffmpeg")]
pub fn init_ffmpeg() -> std::result::Result<(), ffmpeg_next::Error> {
    static INIT: std::sync::OnceLock<std::result::Result<(), ffmpeg_next::Error>> =
        std::sync::OnceLock::new();
    *INIT.get_or_init(ffmpeg_next::init)
}

/// Commonly used types for embedding the engine in an application.
pub mod prelude {
    #[cfg(feature = "audio")]
    pub use crate::audio::{AudioFrameSink, CpalAudioOutputConfig};
    pub use crate::cache::{SourceCache, SourceCacheConfig};
    pub use crate::clock::MasterClock;
    pub use crate::core::{ColorRange, ColorSpace, MediaTime, VideoPixelFormat};
    pub use crate::decoder::{DecodedAudioFrame, DecodedVideoFrame};
    pub use crate::demuxer::{MediaSource, StreamSelection};
    pub use crate::engine::{EngineBuilder, EngineRuntime, PlaybackState, RuntimeConfig};
    pub use crate::error::{EngineError, Result};
    pub use crate::events::{
        AudioStreamInfo, MediaInfo, PlaybackEvent, StreamInfo, SubtitleBitmap, SubtitleCue,
        VariantInfo, VideoStreamInfo,
    };
    pub use crate::renderer::{
        ChannelOrder, LatestFrameRenderer, LatestFrameSlot, RenderFrame, RgbaConfig, RgbaConverter,
        ScalingMode, VideoRenderer, convert_frame_to_rgba,
    };
    #[cfg(feature = "vulkan")]
    pub use crate::renderer::{VulkanPresentConfig, VulkanPresentRenderer};
}
