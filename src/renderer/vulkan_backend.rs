use ash::vk;

use crate::{
    core::{ColorSpace, VideoPixelFormat},
    decoder::{PlaneBytes, VideoPlanes},
    error::{EngineError, Result},
};

use super::{RenderFrame, VideoRenderer};

#[derive(Debug, Clone)]
pub struct VulkanRendererConfig {
    pub max_frames_in_flight: usize,
    pub swapchain_format: vk::Format,
    pub vsync: bool,
    pub staging_offset_alignment: vk::DeviceSize,
}

impl Default for VulkanRendererConfig {
    fn default() -> Self {
        Self {
            max_frames_in_flight: 2,
            swapchain_format: vk::Format::B8G8R8A8_UNORM,
            vsync: true,
            staging_offset_alignment: 256,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PlaneUploadPlan {
    pub plane_index: u8,
    pub image_format: vk::Format,
    pub extent: vk::Extent2D,
    pub stride: usize,
    pub bytes_len: usize,
}

#[derive(Debug, Clone)]
pub struct PlaneUploadRecord {
    pub plan: PlaneUploadPlan,
    pub bytes: PlaneBytes,
    pub staging_offset: vk::DeviceSize,
}

#[derive(Debug, Clone)]
pub struct FrameUploadBatch {
    pub frame_size: vk::Extent2D,
    pub pixel_format: VideoPixelFormat,
    pub color_space: ColorSpace,
    pub total_staging_bytes: vk::DeviceSize,
    pub planes: Vec<PlaneUploadRecord>,
}

#[derive(Debug, Clone, Copy)]
pub struct ColorConversionUniform {
    pub yuv_to_rgb: [[f32; 4]; 4],
    pub source_color_space: ColorSpace,
    pub source_format: VideoPixelFormat,
}

impl ColorConversionUniform {
    pub fn from_frame(frame: &RenderFrame) -> Self {
        Self {
            yuv_to_rgb: color_matrix_for(frame.color_space),
            source_color_space: frame.color_space,
            source_format: frame.pixel_format,
        }
    }
}

pub trait VulkanCommandBackend: Send {
    fn upload_planes(&mut self, batch: &FrameUploadBatch) -> Result<()>;
    fn draw_composited_frame(&mut self, uniform: &ColorConversionUniform) -> Result<()>;
}

#[derive(Debug, Default)]
pub struct NullVulkanBackend;

impl VulkanCommandBackend for NullVulkanBackend {
    fn upload_planes(&mut self, _batch: &FrameUploadBatch) -> Result<()> {
        Ok(())
    }

    fn draw_composited_frame(&mut self, _uniform: &ColorConversionUniform) -> Result<()> {
        Ok(())
    }
}

pub struct VulkanRenderer {
    config: VulkanRendererConfig,
    backend: Box<dyn VulkanCommandBackend>,
    pending_batch: Option<FrameUploadBatch>,
    pending_uniform: Option<ColorConversionUniform>,
    submitted_frames: u64,
}

impl std::fmt::Debug for VulkanRenderer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VulkanRenderer")
            .field("config", &self.config)
            .field("pending_batch", &self.pending_batch)
            .field("pending_uniform", &self.pending_uniform)
            .field("submitted_frames", &self.submitted_frames)
            .finish()
    }
}

impl VulkanRenderer {
    pub fn new(config: VulkanRendererConfig) -> Self {
        Self::with_backend(config, Box::new(NullVulkanBackend))
    }

    pub fn with_backend(
        config: VulkanRendererConfig,
        backend: Box<dyn VulkanCommandBackend>,
    ) -> Self {
        Self {
            config,
            backend,
            pending_batch: None,
            pending_uniform: None,
            submitted_frames: 0,
        }
    }

    pub fn take_pending_uploads(&mut self) -> Vec<PlaneUploadPlan> {
        self.take_pending_batch()
            .map(|batch| {
                batch
                    .planes
                    .into_iter()
                    .map(|plane| plane.plan)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    }

    pub fn take_pending_batch(&mut self) -> Option<FrameUploadBatch> {
        self.pending_uniform = None;
        self.pending_batch.take()
    }

    pub fn pending_uniform(&self) -> Option<ColorConversionUniform> {
        self.pending_uniform
    }

    pub fn submitted_frames(&self) -> u64 {
        self.submitted_frames
    }
}

impl VideoRenderer for VulkanRenderer {
    fn upload_frame(&mut self, frame: RenderFrame) -> Result<()> {
        if frame.width == 0 || frame.height == 0 {
            return Err(backend_error(
                "cannot upload a frame with zero dimensions".to_string(),
            ));
        }

        let batch = build_upload_batch(&frame, self.config.staging_offset_alignment)?;
        self.pending_uniform = Some(ColorConversionUniform::from_frame(&frame));
        self.pending_batch = Some(batch);
        Ok(())
    }

    fn draw(&mut self) -> Result<()> {
        let Some(batch) = self.pending_batch.as_ref() else {
            return Ok(());
        };

        let Some(uniform) = self.pending_uniform else {
            return Err(backend_error(
                "draw called without prepared color conversion uniform".to_string(),
            ));
        };

        if self.config.max_frames_in_flight == 0 {
            return Err(backend_error(
                "invalid renderer config: max_frames_in_flight must be > 0".to_string(),
            ));
        }

        self.backend.upload_planes(batch)?;
        self.backend.draw_composited_frame(&uniform)?;

        self.submitted_frames = self.submitted_frames.saturating_add(1);
        self.pending_batch = None;
        self.pending_uniform = None;
        Ok(())
    }
}

fn build_upload_batch(frame: &RenderFrame, alignment: vk::DeviceSize) -> Result<FrameUploadBatch> {
    let frame_size = vk::Extent2D {
        width: frame.width,
        height: frame.height,
    };

    let raw_planes = extract_raw_planes(frame);
    let mut planes = Vec::with_capacity(raw_planes.len());
    let mut total_staging_bytes = 0_u64;

    for raw in raw_planes {
        let image_format = plane_vk_format(frame.pixel_format, raw.plane_index)?;
        let bytes_per_texel = bytes_per_texel(image_format)?;
        let minimum_row_bytes = raw.extent.width as usize * bytes_per_texel;
        if raw.stride < minimum_row_bytes {
            return Err(backend_error(format!(
                "plane {} stride {} is smaller than required row bytes {}",
                raw.plane_index, raw.stride, minimum_row_bytes
            )));
        }

        let required_bytes = raw
            .stride
            .checked_mul(raw.extent.height as usize)
            .ok_or_else(|| backend_error("plane byte size overflow".to_string()))?;
        if raw.bytes.len() < required_bytes {
            return Err(backend_error(format!(
                "plane {} has {} bytes but requires at least {}",
                raw.plane_index,
                raw.bytes.len(),
                required_bytes
            )));
        }

        let staging_offset = align_up(total_staging_bytes, alignment);
        total_staging_bytes = staging_offset.saturating_add(required_bytes as u64);

        planes.push(PlaneUploadRecord {
            plan: PlaneUploadPlan {
                plane_index: raw.plane_index,
                image_format,
                extent: raw.extent,
                stride: raw.stride,
                bytes_len: required_bytes,
            },
            bytes: raw.bytes,
            staging_offset,
        });
    }

    Ok(FrameUploadBatch {
        frame_size,
        pixel_format: frame.pixel_format,
        color_space: frame.color_space,
        total_staging_bytes,
        planes,
    })
}

struct RawPlane {
    plane_index: u8,
    extent: vk::Extent2D,
    stride: usize,
    bytes: PlaneBytes,
}

fn extract_raw_planes(frame: &RenderFrame) -> Vec<RawPlane> {
    let full_extent = vk::Extent2D {
        width: frame.width,
        height: frame.height,
    };
    let chroma_extent = vk::Extent2D {
        width: (frame.width / 2).max(1),
        height: (frame.height / 2).max(1),
    };

    match &frame.planes {
        VideoPlanes::Yuv420p { y, u, v } => vec![
            RawPlane {
                plane_index: 0,
                extent: full_extent,
                stride: y.stride,
                bytes: y.bytes.clone(),
            },
            RawPlane {
                plane_index: 1,
                extent: chroma_extent,
                stride: u.stride,
                bytes: u.bytes.clone(),
            },
            RawPlane {
                plane_index: 2,
                extent: chroma_extent,
                stride: v.stride,
                bytes: v.bytes.clone(),
            },
        ],
        VideoPlanes::Nv12 { y, uv } => vec![
            RawPlane {
                plane_index: 0,
                extent: full_extent,
                stride: y.stride,
                bytes: y.bytes.clone(),
            },
            RawPlane {
                plane_index: 1,
                extent: chroma_extent,
                stride: uv.stride,
                bytes: uv.bytes.clone(),
            },
        ],
    }
}

fn plane_vk_format(pixel_format: VideoPixelFormat, plane_index: u8) -> Result<vk::Format> {
    match (pixel_format, plane_index) {
        (VideoPixelFormat::Yuv420p, 0..=2) => Ok(vk::Format::R8_UNORM),
        (VideoPixelFormat::Nv12, 0) => Ok(vk::Format::R8_UNORM),
        (VideoPixelFormat::Nv12, 1) => Ok(vk::Format::R8G8_UNORM),
        _ => Err(backend_error(format!(
            "unsupported plane index {plane_index} for pixel format {pixel_format:?}"
        ))),
    }
}

fn bytes_per_texel(format: vk::Format) -> Result<usize> {
    match format {
        vk::Format::R8_UNORM => Ok(1),
        vk::Format::R8G8_UNORM => Ok(2),
        _ => Err(backend_error(format!(
            "unsupported Vulkan plane format for uploads: {format:?}"
        ))),
    }
}

fn align_up(value: vk::DeviceSize, alignment: vk::DeviceSize) -> vk::DeviceSize {
    if alignment <= 1 {
        return value;
    }
    let remainder = value % alignment;
    if remainder == 0 {
        value
    } else {
        value.saturating_add(alignment - remainder)
    }
}

// Canonical ITU matrix constants; trailing digits are kept for readability.
#[allow(clippy::excessive_precision)]
fn color_matrix_for(color_space: ColorSpace) -> [[f32; 4]; 4] {
    match color_space {
        ColorSpace::Bt601 => [
            [1.164_383, 0.0, 1.595_855, -0.874_452],
            [1.164_383, -0.391_842, -0.812_968, 0.531_367],
            [1.164_383, 2.017_222, 0.0, -1.086_240],
            [0.0, 0.0, 0.0, 1.0],
        ],
        ColorSpace::Bt709 => [
            [1.164_383, 0.0, 1.792_741, -0.972_945],
            [1.164_383, -0.213_249, -0.532_909, 0.301_483],
            [1.164_383, 2.112_402, 0.0, -1.133_402],
            [0.0, 0.0, 0.0, 1.0],
        ],
        ColorSpace::Bt2020 => [
            [1.164_383, 0.0, 1.678_674, -0.915_688],
            [1.164_383, -0.187_326, -0.650_424, 0.347_458],
            [1.164_383, 2.141_772, 0.0, -1.148_145],
            [0.0, 0.0, 0.0, 1.0],
        ],
    }
}

fn backend_error(message: String) -> EngineError {
    EngineError::Backend {
        component: "vulkan-renderer",
        message,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use ash::vk;

    use crate::{
        core::{Base, ColorSpace, MediaTime, VideoPixelFormat},
        decoder::{VideoPlane, VideoPlanes},
        renderer::VideoRenderer,
    };

    use super::{
        ColorConversionUniform, VulkanCommandBackend, VulkanRenderer, VulkanRendererConfig,
    };
    use crate::renderer::RenderFrame;

    #[derive(Debug, Default)]
    struct ProbeCounts {
        uploads: u32,
        draws: u32,
    }

    #[derive(Debug)]
    struct ProbeBackend {
        counts: Arc<Mutex<ProbeCounts>>,
    }

    impl VulkanCommandBackend for ProbeBackend {
        fn upload_planes(&mut self, _batch: &super::FrameUploadBatch) -> crate::Result<()> {
            let mut counts = self.counts.lock().expect("probe backend mutex poisoned");
            counts.uploads += 1;
            Ok(())
        }

        fn draw_composited_frame(
            &mut self,
            _uniform: &ColorConversionUniform,
        ) -> crate::Result<()> {
            let mut counts = self.counts.lock().expect("probe backend mutex poisoned");
            counts.draws += 1;
            Ok(())
        }
    }

    #[test]
    fn yuv420p_upload_batch_respects_alignment() {
        let mut renderer = VulkanRenderer::new(VulkanRendererConfig {
            staging_offset_alignment: 16,
            ..VulkanRendererConfig::default()
        });
        renderer
            .upload_frame(sample_yuv420p_frame(4, 4))
            .expect("upload_frame should build a valid upload batch");

        let batch = renderer
            .take_pending_batch()
            .expect("pending batch should be available");
        assert_eq!(batch.planes.len(), 3);
        assert_eq!(batch.planes[0].staging_offset, 0);
        assert_eq!(batch.planes[1].staging_offset, 16);
        assert_eq!(batch.planes[2].staging_offset, 32);
        assert_eq!(batch.total_staging_bytes, 36);
        assert_eq!(batch.planes[1].plan.image_format, vk::Format::R8_UNORM);
    }

    #[test]
    fn nv12_stride_is_validated() {
        let mut renderer = VulkanRenderer::new(VulkanRendererConfig::default());
        let frame = RenderFrame {
            base: Base::new(),
            pts: MediaTime::ZERO,
            duration: None,
            width: 4,
            height: 4,
            pixel_format: VideoPixelFormat::Nv12,
            color_space: ColorSpace::Bt709,
            color_range: crate::core::ColorRange::Limited,
            color_transfer: crate::core::ColorTransfer::Sdr,
            hdr_metadata: None,
            sample_aspect_ratio: (1, 1),
            planes: VideoPlanes::Nv12 {
                y: VideoPlane::from_bytes(vec![16; 16], 3),
                uv: VideoPlane::from_bytes(vec![128; 8], 2),
            },
        };

        let err = renderer
            .upload_frame(frame)
            .expect_err("invalid NV12 strides should fail upload");
        let message = err.to_string();
        assert!(message.contains("stride"));
    }

    #[test]
    fn draw_submits_to_backend_once() {
        let counts = Arc::new(Mutex::new(ProbeCounts::default()));
        let backend = Box::new(ProbeBackend {
            counts: counts.clone(),
        });
        let mut renderer = VulkanRenderer::with_backend(VulkanRendererConfig::default(), backend);

        renderer
            .upload_frame(sample_yuv420p_frame(4, 4))
            .expect("upload should succeed");
        renderer.draw().expect("draw should succeed");

        let snapshot = counts.lock().expect("probe backend mutex poisoned");
        assert_eq!(snapshot.uploads, 1);
        assert_eq!(snapshot.draws, 1);
        assert_eq!(renderer.submitted_frames(), 1);
        assert!(renderer.pending_uniform().is_none());
    }

    fn sample_yuv420p_frame(width: u32, height: u32) -> RenderFrame {
        let y_stride = width as usize;
        let c_stride = (width / 2).max(1) as usize;
        let y_len = y_stride * height as usize;
        let c_len = c_stride * (height / 2).max(1) as usize;

        RenderFrame {
            base: Base::new(),
            pts: MediaTime::ZERO,
            duration: None,
            width,
            height,
            pixel_format: VideoPixelFormat::Yuv420p,
            color_space: ColorSpace::Bt709,
            color_range: crate::core::ColorRange::Limited,
            color_transfer: crate::core::ColorTransfer::Sdr,
            hdr_metadata: None,
            sample_aspect_ratio: (1, 1),
            planes: VideoPlanes::Yuv420p {
                y: VideoPlane::from_bytes(vec![16; y_len], y_stride),
                u: VideoPlane::from_bytes(vec![128; c_len], c_stride),
                v: VideoPlane::from_bytes(vec![128; c_len], c_stride),
            },
        }
    }
}
