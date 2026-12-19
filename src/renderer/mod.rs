use std::time::Duration;

use crossbeam_channel::Receiver;

#[cfg(feature = "vulkan")]
mod vulkan_backend;
#[cfg(feature = "vulkan")]
mod vulkan_present;

pub mod convert;

use crate::{
    core::{
        Base, ColorRange, ColorSpace, ColorTransfer, HasBase, HdrMetadata, MediaTime,
        VideoPixelFormat,
    },
    decoder::{DecodedVideoFrame, VideoPlanes},
    error::{EngineError, Result},
};

pub use convert::{
    ChannelOrder, RgbaConfig, RgbaConverter, ScalingMode, ToneMappingMode, convert_frame_to_rgba,
};

#[cfg(feature = "vulkan")]
pub use vulkan_backend::{
    ColorConversionUniform, FrameUploadBatch, NullVulkanBackend, PlaneUploadPlan,
    PlaneUploadRecord, VulkanCommandBackend, VulkanRenderer, VulkanRendererConfig,
};
#[cfg(feature = "vulkan")]
pub use vulkan_present::{VulkanPresentConfig, VulkanPresentRenderer};

pub use proxy::{LatestFrameRenderer, LatestFrameSlot};

mod proxy;

#[derive(Debug, Clone)]
pub struct RenderFrame {
    pub base: Base,
    pub pts: MediaTime,
    pub duration: Option<Duration>,
    pub width: u32,
    pub height: u32,
    pub pixel_format: VideoPixelFormat,
    pub color_space: ColorSpace,
    pub color_range: ColorRange,
    /// Transfer characteristic; `Hdr10`/`Hlg` mark HDR sources.
    pub color_transfer: ColorTransfer,
    /// HDR mastering metadata (MaxCLL/MaxFALL, mastering peak) from frame
    /// side data; `None` when the source carries none.
    pub hdr_metadata: Option<HdrMetadata>,
    /// Pixel aspect ratio as `(numerator, denominator)`; `(1, 1)` when square.
    /// Presenters letterbox by display aspect ratio, not raw pixel dims.
    pub sample_aspect_ratio: (u32, u32),
    pub planes: VideoPlanes,
}

impl HasBase for RenderFrame {
    fn base(&self) -> &Base {
        &self.base
    }
}

impl From<DecodedVideoFrame> for RenderFrame {
    fn from(frame: DecodedVideoFrame) -> Self {
        Self {
            base: frame.base,
            pts: frame.pts,
            duration: frame.duration,
            width: frame.width,
            height: frame.height,
            pixel_format: frame.pixel_format,
            color_space: frame.color_space,
            color_range: frame.color_range,
            color_transfer: frame.color_transfer,
            hdr_metadata: frame.hdr_metadata,
            sample_aspect_ratio: frame.sample_aspect_ratio,
            planes: frame.planes,
        }
    }
}

pub trait VideoRenderer: Send {
    fn upload_frame(&mut self, frame: RenderFrame) -> Result<()>;
    fn draw(&mut self) -> Result<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RendererControl {
    Shutdown,
}

#[derive(Debug, Default)]
pub struct NullRenderer;

impl VideoRenderer for NullRenderer {
    fn upload_frame(&mut self, _frame: RenderFrame) -> Result<()> {
        Ok(())
    }

    fn draw(&mut self) -> Result<()> {
        Ok(())
    }
}

pub fn run_renderer_loop(
    mut renderer: Box<dyn VideoRenderer>,
    frame_rx: Receiver<RenderFrame>,
    control_rx: Receiver<RendererControl>,
    _idle_wait: Duration,
) -> Result<()> {
    loop {
        crossbeam_channel::select_biased! {
            recv(control_rx) -> control => match control {
                Ok(RendererControl::Shutdown) => return Ok(()),
                Err(_) => return Err(EngineError::ChannelDisconnected {
                    channel: "renderer control channel",
                }),
            },
            recv(frame_rx) -> frame => {
                let Ok(frame) = frame else { return Ok(()) };
                renderer.upload_frame(frame)?;
                renderer.draw()?;
            }
        }
    }
}

#[cfg(test)]
mod wake_tests {
    use super::*;

    #[test]
    fn shutdown_without_a_frame_ignores_the_legacy_idle_timeout() {
        let (_frames, video) = crossbeam_channel::bounded(1);
        let (controls, commands) = crossbeam_channel::bounded(1);
        let (done, completion) = crossbeam_channel::bounded(1);
        let worker = std::thread::spawn(move || {
            let result = run_renderer_loop(
                Box::new(NullRenderer), video, commands, Duration::from_secs(30),
            );
            done.send(result).unwrap();
        });
        controls.send(RendererControl::Shutdown).unwrap();
        completion.recv_timeout(Duration::from_secs(2)).unwrap().unwrap();
        worker.join().unwrap();
    }
}
