//! CPU YUV420p/NV12 -> RGBA conversion with aspect-preserving letterboxing.
//!
//! This module has no GPU dependencies: [`RgbaConverter`] is the public
//! offscreen path for embedding video into other renderers (wgpu, egui, SDL),
//! and the Vulkan presenter uses the same code for its swapchain uploads.

mod sdr;

use crate::{
    core::{ColorRange, ColorSpace, ColorTransfer, DEFAULT_HDR_SOURCE_PEAK_NITS},
    decoder::{VideoPlane, VideoPlanes},
    error::{EngineError, Result},
};

use super::RenderFrame;

/// HDR to SDR treatment applied to frames carrying an HDR transfer
/// characteristic ([`ColorTransfer::Hdr10`] or [`ColorTransfer::Hlg`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ToneMappingMode {
    /// BT.2390 EETF: PQ/HLG EOTF to linear BT.2020, knee-based highlight
    /// roll-off toward the SDR range (source peak → 203 nits, per
    /// `core::HdrMetadata` with a 1000-nit fallback), BT.2020 → BT.709
    /// gamut conversion, then sRGB encoding. Default.
    #[default]
    Bt2390,
    /// Legacy behavior: decode HDR samples like SDR and clamp out-of-range
    /// values (highlights blow out to white with no roll-off).
    Clip,
}

/// Frame scaling filter used during conversion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScalingMode {
    /// Bilinear 2x2 filtering; smoother motion and gradients at the cost of
    /// roughly 3x conversion work. Default.
    #[default]
    Bilinear,
    /// Nearest-neighbor; fastest, but visibly aliased on non-integer scales.
    Nearest,
}

/// Byte order of the converted pixels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChannelOrder {
    /// `B, G, R, A` (matches `B8G8R8A8*` surfaces). Default.
    #[default]
    Bgra,
    /// `R, G, B, A` (matches `R8G8B8A8*` surfaces).
    Rgba,
}

/// Output geometry and quality settings for [`RgbaConverter`].
#[derive(Debug, Clone, Copy)]
pub struct RgbaConfig {
    /// Output width in pixels.
    pub width: u32,
    /// Output height in pixels.
    pub height: u32,
    /// Letterbox color (ARGB all channels).
    pub clear_color: [u8; 4],
    /// Scaling filter.
    pub scaling: ScalingMode,
    /// Output byte order.
    pub channel_order: ChannelOrder,
    /// HDR to SDR treatment for HDR10/HLG frames; ignored for SDR frames.
    pub tone_mapping: ToneMappingMode,
}

impl Default for RgbaConfig {
    fn default() -> Self {
        Self {
            width: 1280,
            height: 720,
            clear_color: [0, 0, 0, 255],
            scaling: ScalingMode::default(),
            channel_order: ChannelOrder::default(),
            tone_mapping: ToneMappingMode::default(),
        }
    }
}

/// Per-destination-column sampling positions for bilinear filtering:
/// luma `(x0, wx)` and chroma `(cx0, cwx)` with fractional weights in
/// `[0, 255]`.
#[derive(Debug, Clone, Copy)]
struct ColumnSample {
    x0: u32,
    wx: u32,
    cx0: u32,
    cwx: u32,
}

struct ScalerCache {
    src_width: u32,
    src_height: u32,
    display_width: u32,
    dst_width: u32,
    dst_height: u32,
    scaled_width: u32,
    scaled_height: u32,
    offset_x: u32,
    offset_y: u32,
    x_indices: Vec<u32>,
    y_indices: Vec<u32>,
    bilinear_columns: Vec<ColumnSample>,
}

/// Reusable offscreen converter: renders [`RenderFrame`]s into an RGBA buffer
/// with cached scaling tables, row-parallel filtering, and letterboxing.
///
/// Rebuilding scaling tables only happens when the source dimensions, pixel
/// aspect ratio, or output size change, so steady-state playback reuses them.
pub struct RgbaConverter {
    config: RgbaConfig,
    buffer: Vec<u8>,
    scaler: Option<ScalerCache>,
}

impl RgbaConverter {
    /// Creates a converter for the given output configuration.
    pub fn new(config: RgbaConfig) -> Result<Self> {
        if config.width == 0 || config.height == 0 {
            return Err(convert_error(
                "RgbaConfig width and height must be non-zero".to_string(),
            ));
        }

        let len = usize::try_from(config.width)
            .ok()
            .and_then(|w| w.checked_mul(usize::try_from(config.height).unwrap_or(0)))
            .and_then(|pixels| pixels.checked_mul(4))
            .ok_or_else(|| convert_error("RgbaConfig output size overflows".to_string()))?;

        Ok(Self {
            config,
            buffer: vec![0; len],
            scaler: None,
        })
    }

    /// Output size as `(width, height)`.
    pub fn size(&self) -> (u32, u32) {
        (self.config.width, self.config.height)
    }

    /// Converts `frame` into the internal buffer, returning the filled slice.
    ///
    /// The frame is letterboxed to preserve its display aspect ratio
    /// (pixel dimensions scaled by the sample aspect ratio).
    pub fn convert(&mut self, frame: &RenderFrame) -> Result<&[u8]> {
        if frame.width == 0 || frame.height == 0 {
            return Err(convert_error(
                "cannot convert a frame with zero dimensions".to_string(),
            ));
        }

        validate_plane_layout(frame.width, frame.height, &frame.planes)?;

        if self.buffer.is_empty() {
            // convert_owned handed the last allocation to the caller.
            self.buffer.resize(
                self.config.width as usize * self.config.height as usize * 4,
                0,
            );
        }
        if self.config.scaling == ScalingMode::Bilinear
            && self.config.channel_order == ChannelOrder::Rgba
            && sdr::convert(
                frame,
                self.config.width,
                self.config.height,
                &mut self.buffer,
            )
            .is_some()
        {
            return Ok(&self.buffer);
        }
        self.convert_scaled(frame)
    }

    /// Transfer the pixels to a consumer that needs to retain the frame after
    /// the next call, without copying the entire converted image.
    pub fn convert_owned(&mut self, frame: &RenderFrame) -> Result<Vec<u8>> {
        self.convert(frame)?;
        Ok(std::mem::take(&mut self.buffer))
    }

    /// Return a previously consumed image for use by the next conversion.
    /// Ignore unrelated sizes and never replace a buffer still owned here.
    pub fn recycle_buffer(&mut self, pixels: Vec<u8>) {
        let (width, height) = self.size();
        if self.buffer.is_empty() && pixels.len() == width as usize * height as usize * 4 {
            self.buffer = pixels;
        }
    }

    fn convert_scaled(&mut self, frame: &RenderFrame) -> Result<&[u8]> {
        let display_width = display_width_of(frame);
        let rebuild_scaler = match self.scaler.as_ref() {
            Some(scaler) => {
                scaler.src_width != frame.width
                    || scaler.src_height != frame.height
                    || scaler.display_width != display_width
                    || scaler.dst_width != self.config.width
                    || scaler.dst_height != self.config.height
            }
            None => true,
        };
        if rebuild_scaler {
            self.scaler = build_scaler_cache(
                frame.width,
                frame.height,
                display_width,
                self.config.width,
                self.config.height,
            );
        }
        let Some(scaler) = self.scaler.as_ref() else {
            return Ok(&self.buffer);
        };

        let dst_width = self.config.width;
        let dst_height = self.config.height;
        let clear_color = self.config.clear_color;
        let scaling = self.config.scaling;
        let channel_order = self.config.channel_order;
        let tone_mapping = self.config.tone_mapping;

        let Self { buffer, .. } = self;

        fill_letterbox(buffer, dst_width, dst_height, scaler, &clear_color);

        let pitch = self.config.width as usize * 4;
        let base_row = scaler.offset_y as usize;
        let scaled_height = scaler.scaled_height as usize;
        let scaled_width = scaler.scaled_width as usize;

        let threads = std::thread::available_parallelism()
            .map(|count| count.get())
            .unwrap_or(1)
            .clamp(1, 8);
        let use_threads = threads > 1 && scaled_height >= threads * 2;

        let color = ColorParams {
            color_space: frame.color_space,
            color_range: frame.color_range,
            color_transfer: frame.color_transfer,
            tone_mapping,
            source_peak: frame
                .hdr_metadata
                .map(|metadata| metadata.source_peak_or(HDR_SOURCE_PEAK_NITS))
                .unwrap_or(HDR_SOURCE_PEAK_NITS),
        };
        let order = channel_order;
        let x_indices: &[u32] = &scaler.x_indices;
        let y_indices: &[u32] = &scaler.y_indices;
        let columns: &[ColumnSample] = &scaler.bilinear_columns;
        let (src_width, src_height) = (scaler.src_width, scaler.src_height);
        let scaler_scaled_height = scaler.scaled_height;

        if use_threads {
            let chunk_rows = scaled_height / threads;
            let remainder = scaled_height % threads;
            let video_rows = &mut buffer[base_row * pitch..(base_row + scaled_height) * pitch];

            std::thread::scope(|scope| {
                let mut remaining = video_rows;
                let mut start = 0_usize;
                for thread_index in 0..threads {
                    let rows = chunk_rows + usize::from(thread_index < remainder);
                    let (head, tail) = remaining.split_at_mut(rows * pitch);
                    remaining = tail;
                    let chunk_y_indices = &y_indices[start..start + rows];
                    let offset_x = scaler.offset_x as usize;
                    let first_row = start;

                    scope.spawn(move || match (&frame.planes, scaling) {
                        (VideoPlanes::Yuv420p { y, u, v }, ScalingMode::Nearest) => {
                            convert_rows_yuv420p(
                                head,
                                pitch,
                                scaled_width,
                                offset_x,
                                y,
                                u,
                                v,
                                x_indices,
                                chunk_y_indices,
                                color,
                                order,
                            )
                        }
                        (VideoPlanes::Yuv420p { y, u, v }, ScalingMode::Bilinear) => {
                            convert_rows_yuv420p_bilinear(
                                head,
                                pitch,
                                scaled_width,
                                offset_x,
                                y,
                                u,
                                v,
                                columns,
                                first_row,
                                rows,
                                src_width,
                                src_height,
                                scaler_scaled_height,
                                color,
                                order,
                            )
                        }
                        (VideoPlanes::Nv12 { y, uv }, ScalingMode::Nearest) => convert_rows_nv12(
                            head,
                            pitch,
                            scaled_width,
                            offset_x,
                            y,
                            uv,
                            x_indices,
                            chunk_y_indices,
                            color,
                            order,
                        ),
                        (VideoPlanes::Nv12 { y, uv }, ScalingMode::Bilinear) => {
                            convert_rows_nv12_bilinear(
                                head,
                                pitch,
                                scaled_width,
                                offset_x,
                                y,
                                uv,
                                columns,
                                first_row,
                                rows,
                                src_width,
                                src_height,
                                scaler_scaled_height,
                                color,
                                order,
                            )
                        }
                    });

                    start += rows;
                }
            });
        } else {
            let video_rows = &mut buffer[base_row * pitch..(base_row + scaled_height) * pitch];
            let offset_x = scaler.offset_x as usize;
            match (&frame.planes, scaling) {
                (VideoPlanes::Yuv420p { y, u, v }, ScalingMode::Nearest) => convert_rows_yuv420p(
                    video_rows,
                    pitch,
                    scaled_width,
                    offset_x,
                    y,
                    u,
                    v,
                    x_indices,
                    y_indices,
                    color,
                    order,
                ),
                (VideoPlanes::Yuv420p { y, u, v }, ScalingMode::Bilinear) => {
                    convert_rows_yuv420p_bilinear(
                        video_rows,
                        pitch,
                        scaled_width,
                        offset_x,
                        y,
                        u,
                        v,
                        columns,
                        0,
                        scaled_height,
                        src_width,
                        src_height,
                        scaler_scaled_height,
                        color,
                        order,
                    )
                }
                (VideoPlanes::Nv12 { y, uv }, ScalingMode::Nearest) => convert_rows_nv12(
                    video_rows,
                    pitch,
                    scaled_width,
                    offset_x,
                    y,
                    uv,
                    x_indices,
                    y_indices,
                    color,
                    order,
                ),
                (VideoPlanes::Nv12 { y, uv }, ScalingMode::Bilinear) => convert_rows_nv12_bilinear(
                    video_rows,
                    pitch,
                    scaled_width,
                    offset_x,
                    y,
                    uv,
                    columns,
                    0,
                    scaled_height,
                    src_width,
                    src_height,
                    scaler_scaled_height,
                    color,
                    order,
                ),
            }
        }

        Ok(&self.buffer)
    }
}

/// One-shot conversion of `frame` into a fresh RGBA buffer of `width` x `height`.
pub fn convert_frame_to_rgba(
    frame: &RenderFrame,
    width: u32,
    height: u32,
    scaling: ScalingMode,
) -> Result<Vec<u8>> {
    let mut converter = RgbaConverter::new(RgbaConfig {
        width,
        height,
        scaling,
        ..RgbaConfig::default()
    })?;

    Ok(converter.convert(frame)?.to_vec())
}

fn fill_letterbox(
    buffer: &mut [u8],
    dst_width: u32,
    dst_height: u32,
    scaler: &ScalerCache,
    clear: &[u8; 4],
) {
    let pitch = dst_width as usize * 4;
    let top_rows = scaler.offset_y as usize;
    let video_top = top_rows + scaler.scaled_height as usize;
    let left_bytes = scaler.offset_x as usize * 4;
    let right_start = (scaler.offset_x as usize + scaler.scaled_width as usize) * 4;

    for row in 0..top_rows {
        fill_row(&mut buffer[row * pitch..(row + 1) * pitch], clear);
    }
    for row in video_top..dst_height as usize {
        fill_row(&mut buffer[row * pitch..(row + 1) * pitch], clear);
    }
    for row in top_rows..video_top {
        let row_bytes = &mut buffer[row * pitch..(row + 1) * pitch];
        fill_row(&mut row_bytes[..left_bytes], clear);
        fill_row(&mut row_bytes[right_start..], clear);
    }
}

fn fill_row(row: &mut [u8], clear: &[u8; 4]) {
    for pixel in row.chunks_exact_mut(4) {
        pixel.copy_from_slice(clear);
    }
}

/// Display width after applying the pixel aspect ratio; falls back to the raw
/// pixel width for square/unknown SAR.
fn display_width_of(frame: &RenderFrame) -> u32 {
    let (num, den) = frame.sample_aspect_ratio;
    if num > 0 && den > 0 && num != den {
        let scaled = (f64::from(frame.width) * f64::from(num) / f64::from(den)).round() as u32;
        if scaled > 0 {
            return scaled;
        }
    }

    frame.width
}

fn build_scaler_cache(
    src_width: u32,
    src_height: u32,
    display_width: u32,
    dst_width: u32,
    dst_height: u32,
) -> Option<ScalerCache> {
    let (scaled_width, scaled_height, offset_x, offset_y) =
        fit_dimensions(display_width, src_height, dst_width, dst_height);
    if scaled_width == 0 || scaled_height == 0 {
        return None;
    }

    let x_indices = (0..scaled_width)
        .map(|x| ((u64::from(x) * u64::from(src_width)) / u64::from(scaled_width)) as u32)
        .collect();
    let y_indices = (0..scaled_height)
        .map(|y| ((u64::from(y) * u64::from(src_height)) / u64::from(scaled_height)) as u32)
        .collect();

    // Bilinear column positions: rational (col * src_dim / scaled_dim) split
    // into integer part and a Q8 fractional weight.
    let chroma_den = 2 * scaled_width;
    let bilinear_columns = (0..scaled_width)
        .map(|col| {
            let num = u64::from(col) * u64::from(src_width);
            let x0 = (num / u64::from(scaled_width)) as u32;
            let wx = ((num % u64::from(scaled_width)) * 256 / u64::from(scaled_width)) as u32;
            let cnum = num;
            let cx0 = (cnum / u64::from(chroma_den)) as u32;
            let cwx = ((cnum % u64::from(chroma_den)) * 256 / u64::from(chroma_den)) as u32;
            ColumnSample { x0, wx, cx0, cwx }
        })
        .collect();

    Some(ScalerCache {
        src_width,
        src_height,
        display_width,
        dst_width,
        dst_height,
        scaled_width,
        scaled_height,
        offset_x,
        offset_y,
        x_indices,
        y_indices,
        bilinear_columns,
    })
}

fn validate_plane_layout(width: u32, height: u32, planes: &VideoPlanes) -> Result<()> {
    let chroma_width = usize::try_from(width).unwrap_or(0) / 2 + usize::from(width % 2 != 0);
    let chroma_rows = usize::try_from(height).unwrap_or(0) / 2 + usize::from(height % 2 != 0);
    let max_row = usize::try_from(height).unwrap_or(0).saturating_sub(1);
    let max_chroma_row = chroma_rows.saturating_sub(1);

    let plane_bytes = |plane: &VideoPlane| plane.bytes.len();

    let check =
        |name: &str, stride: usize, min_stride: usize, len: usize, min_len: usize| -> Result<()> {
            if stride < min_stride {
                return Err(convert_error(format!(
                    "{name} stride {stride} is smaller than required {min_stride}"
                )));
            }
            if len < min_len {
                return Err(convert_error(format!(
                    "{name} plane has {len} bytes but requires at least {min_len}"
                )));
            }
            Ok(())
        };

    match planes {
        VideoPlanes::Yuv420p { y, u, v } => {
            let width = usize::try_from(width).unwrap_or(0);
            check(
                "Y",
                y.stride,
                width,
                plane_bytes(y),
                max_row * y.stride + width,
            )?;
            check(
                "U",
                u.stride,
                chroma_width,
                plane_bytes(u),
                max_chroma_row * u.stride + chroma_width,
            )?;
            check(
                "V",
                v.stride,
                chroma_width,
                plane_bytes(v),
                max_chroma_row * v.stride + chroma_width,
            )?;
        }
        VideoPlanes::Nv12 { y, uv } => {
            let width = usize::try_from(width).unwrap_or(0);
            let uv_row_bytes = chroma_width * 2;
            check(
                "Y",
                y.stride,
                width,
                plane_bytes(y),
                max_row * y.stride + width,
            )?;
            check(
                "UV",
                uv.stride,
                uv_row_bytes,
                plane_bytes(uv),
                max_chroma_row * uv.stride + uv_row_bytes,
            )?;
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn convert_rows_yuv420p(
    dst: &mut [u8],
    pitch: usize,
    scaled_width: usize,
    offset_x: usize,
    y_plane: &VideoPlane,
    u_plane: &VideoPlane,
    v_plane: &VideoPlane,
    x_indices: &[u32],
    y_indices: &[u32],
    color: ColorParams,
    order: ChannelOrder,
) {
    for (row, &src_y_raw) in y_indices.iter().enumerate() {
        let src_y = src_y_raw as usize;
        let chroma_y = src_y / 2;
        let y_row = &y_plane.bytes[src_y * y_plane.stride..];
        let u_row = &u_plane.bytes[chroma_y * u_plane.stride..];
        let v_row = &v_plane.bytes[chroma_y * v_plane.stride..];
        let out_row =
            &mut dst[row * pitch + offset_x * 4..row * pitch + offset_x * 4 + scaled_width * 4];

        for (column, &src_x_raw) in x_indices.iter().enumerate() {
            let src_x = src_x_raw as usize;
            let chroma_x = src_x / 2;
            let (red, green, blue) = color.to_rgb(y_row[src_x], u_row[chroma_x], v_row[chroma_x]);

            let pixel = &mut out_row[column * 4..column * 4 + 4];
            match order {
                ChannelOrder::Bgra => {
                    pixel[0] = blue;
                    pixel[1] = green;
                    pixel[2] = red;
                    pixel[3] = 255;
                }
                ChannelOrder::Rgba => {
                    pixel[0] = red;
                    pixel[1] = green;
                    pixel[2] = blue;
                    pixel[3] = 255;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn convert_rows_nv12(
    dst: &mut [u8],
    pitch: usize,
    scaled_width: usize,
    offset_x: usize,
    y_plane: &VideoPlane,
    uv_plane: &VideoPlane,
    x_indices: &[u32],
    y_indices: &[u32],
    color: ColorParams,
    order: ChannelOrder,
) {
    for (row, &src_y_raw) in y_indices.iter().enumerate() {
        let src_y = src_y_raw as usize;
        let chroma_y = src_y / 2;
        let y_row = &y_plane.bytes[src_y * y_plane.stride..];
        let uv_row = &uv_plane.bytes[chroma_y * uv_plane.stride..];
        let out_row =
            &mut dst[row * pitch + offset_x * 4..row * pitch + offset_x * 4 + scaled_width * 4];

        for (column, &src_x_raw) in x_indices.iter().enumerate() {
            let src_x = src_x_raw as usize;
            let chroma_x = src_x / 2;
            let uv_index = chroma_x * 2;
            let (red, green, blue) =
                color.to_rgb(y_row[src_x], uv_row[uv_index], uv_row[uv_index + 1]);

            let pixel = &mut out_row[column * 4..column * 4 + 4];
            match order {
                ChannelOrder::Bgra => {
                    pixel[0] = blue;
                    pixel[1] = green;
                    pixel[2] = red;
                    pixel[3] = 255;
                }
                ChannelOrder::Rgba => {
                    pixel[0] = red;
                    pixel[1] = green;
                    pixel[2] = blue;
                    pixel[3] = 255;
                }
            }
        }
    }
}

#[inline]
fn interp2(a: u8, b: u8, w: u32) -> u32 {
    (u32::from(a) * (256 - w) + u32::from(b) * w) >> 8
}

/// Bilinear blend of a 2x2 texel neighborhood with Q8 fractional weights.
#[inline]
fn interp2d(top0: u8, top1: u8, bot0: u8, bot1: u8, wx: u32, wy: u32) -> u8 {
    let top = interp2(top0, top1, wx);
    let bottom = interp2(bot0, bot1, wx);
    ((top * (256 - wy) + bottom * wy) >> 8) as u8
}

/// Shared row prologue for bilinear conversion: maps the destination row to
/// `(luma y0, wy, chroma cy0, cwy)` with Q8 fractional weights.
#[inline]
fn bilinear_row_positions(
    global_row: usize,
    src_height: u32,
    scaled_height: u32,
) -> (usize, u32, usize, u32) {
    let num = u64::from(global_row as u32) * u64::from(src_height);
    let denom = u64::from(scaled_height);
    let chroma_denom = denom * 2;

    let y0 = (num / denom) as usize;
    let wy = ((num % denom) * 256 / denom) as u32;
    let cy0 = (num / chroma_denom) as usize;
    let cwy = ((num % chroma_denom) * 256 / chroma_denom) as u32;

    (y0, wy, cy0, cwy)
}

#[allow(clippy::too_many_arguments)]
fn convert_rows_yuv420p_bilinear(
    dst: &mut [u8],
    pitch: usize,
    scaled_width: usize,
    offset_x: usize,
    y_plane: &VideoPlane,
    u_plane: &VideoPlane,
    v_plane: &VideoPlane,
    columns: &[ColumnSample],
    first_row: usize,
    rows: usize,
    src_width: u32,
    src_height: u32,
    scaled_height: u32,
    color: ColorParams,
    order: ChannelOrder,
) {
    let chroma_width = src_width.div_ceil(2) as usize;
    let chroma_height = src_height.div_ceil(2) as usize;

    for (row, chunk_row) in (first_row..first_row + rows).enumerate() {
        let (y0, wy, cy0, cwy) = bilinear_row_positions(chunk_row, src_height, scaled_height);
        let y1 = (y0 + 1).min(src_height as usize - 1);
        let cy1 = (cy0 + 1).min(chroma_height - 1);

        let y_top = &y_plane.bytes[y0 * y_plane.stride..];
        let y_bot = &y_plane.bytes[y1 * y_plane.stride..];
        let u_top = &u_plane.bytes[cy0 * u_plane.stride..];
        let u_bot = &u_plane.bytes[cy1 * u_plane.stride..];
        let v_top = &v_plane.bytes[cy0 * v_plane.stride..];
        let v_bot = &v_plane.bytes[cy1 * v_plane.stride..];

        let out_row =
            &mut dst[row * pitch + offset_x * 4..row * pitch + offset_x * 4 + scaled_width * 4];

        for (column, sample) in columns.iter().enumerate() {
            let x1 = (sample.x0 as usize + 1).min(src_width as usize - 1);
            let cx1 = (sample.cx0 as usize + 1).min(chroma_width - 1);

            let y_value = interp2d(
                y_top[sample.x0 as usize],
                y_top[x1],
                y_bot[sample.x0 as usize],
                y_bot[x1],
                sample.wx,
                wy,
            );
            let u_value = interp2d(
                u_top[sample.cx0 as usize],
                u_top[cx1],
                u_bot[sample.cx0 as usize],
                u_bot[cx1],
                sample.cwx,
                cwy,
            );
            let v_value = interp2d(
                v_top[sample.cx0 as usize],
                v_top[cx1],
                v_bot[sample.cx0 as usize],
                v_bot[cx1],
                sample.cwx,
                cwy,
            );

            let (red, green, blue) = color.to_rgb(y_value, u_value, v_value);
            let pixel = &mut out_row[column * 4..column * 4 + 4];
            match order {
                ChannelOrder::Bgra => {
                    pixel[0] = blue;
                    pixel[1] = green;
                    pixel[2] = red;
                    pixel[3] = 255;
                }
                ChannelOrder::Rgba => {
                    pixel[0] = red;
                    pixel[1] = green;
                    pixel[2] = blue;
                    pixel[3] = 255;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn convert_rows_nv12_bilinear(
    dst: &mut [u8],
    pitch: usize,
    scaled_width: usize,
    offset_x: usize,
    y_plane: &VideoPlane,
    uv_plane: &VideoPlane,
    columns: &[ColumnSample],
    first_row: usize,
    rows: usize,
    src_width: u32,
    src_height: u32,
    scaled_height: u32,
    color: ColorParams,
    order: ChannelOrder,
) {
    let chroma_width = src_width.div_ceil(2) as usize;
    let chroma_height = src_height.div_ceil(2) as usize;

    for (row, chunk_row) in (first_row..first_row + rows).enumerate() {
        let (y0, wy, cy0, cwy) = bilinear_row_positions(chunk_row, src_height, scaled_height);
        let y1 = (y0 + 1).min(src_height as usize - 1);
        let cy1 = (cy0 + 1).min(chroma_height - 1);

        let y_top = &y_plane.bytes[y0 * y_plane.stride..];
        let y_bot = &y_plane.bytes[y1 * y_plane.stride..];
        let uv_top = &uv_plane.bytes[cy0 * uv_plane.stride..];
        let uv_bot = &uv_plane.bytes[cy1 * uv_plane.stride..];

        let out_row =
            &mut dst[row * pitch + offset_x * 4..row * pitch + offset_x * 4 + scaled_width * 4];

        for (column, sample) in columns.iter().enumerate() {
            let x1 = (sample.x0 as usize + 1).min(src_width as usize - 1);
            let cx1 = (sample.cx0 as usize + 1).min(chroma_width - 1);
            let uv_top_index = sample.cx0 as usize * 2;
            let uv_top_x1 = cx1 * 2;

            let y_value = interp2d(
                y_top[sample.x0 as usize],
                y_top[x1],
                y_bot[sample.x0 as usize],
                y_bot[x1],
                sample.wx,
                wy,
            );
            let u_value = interp2d(
                uv_top[uv_top_index],
                uv_top[uv_top_x1],
                uv_bot[uv_top_index],
                uv_bot[uv_top_x1],
                sample.cwx,
                cwy,
            );
            let v_value = interp2d(
                uv_top[uv_top_index + 1],
                uv_top[uv_top_x1 + 1],
                uv_bot[uv_top_index + 1],
                uv_bot[uv_top_x1 + 1],
                sample.cwx,
                cwy,
            );

            let (red, green, blue) = color.to_rgb(y_value, u_value, v_value);
            let pixel = &mut out_row[column * 4..column * 4 + 4];
            match order {
                ChannelOrder::Bgra => {
                    pixel[0] = blue;
                    pixel[1] = green;
                    pixel[2] = red;
                    pixel[3] = 255;
                }
                ChannelOrder::Rgba => {
                    pixel[0] = red;
                    pixel[1] = green;
                    pixel[2] = blue;
                    pixel[3] = 255;
                }
            }
        }
    }
}

fn fit_dimensions(
    source_width: u32,
    source_height: u32,
    target_width: u32,
    target_height: u32,
) -> (u32, u32, u32, u32) {
    if source_width == 0 || source_height == 0 || target_width == 0 || target_height == 0 {
        return (0, 0, 0, 0);
    }

    let scale = (f64::from(target_width) / f64::from(source_width))
        .min(f64::from(target_height) / f64::from(source_height));

    let scaled_width = ((f64::from(source_width) * scale).round() as u32).clamp(1, target_width);
    let scaled_height = ((f64::from(source_height) * scale).round() as u32).clamp(1, target_height);

    (
        scaled_width,
        scaled_height,
        (target_width - scaled_width) / 2,
        (target_height - scaled_height) / 2,
    )
}

/// Color decode parameters shared by every per-pixel conversion of a frame.
#[derive(Debug, Clone, Copy)]
struct ColorParams {
    color_space: ColorSpace,
    color_range: ColorRange,
    color_transfer: ColorTransfer,
    tone_mapping: ToneMappingMode,
    /// Tone-mapping source peak in cd/m2 (MaxCLL / mastering metadata, with a
    /// 1000 cd/m2 fallback for untagged sources).
    source_peak: f64,
}

impl ColorParams {
    /// Converts one 8-bit YUV sample to 8-bit RGB. HDR transfers are tone
    /// mapped per [`ToneMappingMode`]; SDR samples (and `Clip`) take the
    /// fixed-point fast path.
    #[inline]
    fn to_rgb(self, y: u8, u: u8, v: u8) -> (u8, u8, u8) {
        if self.color_transfer == ColorTransfer::Sdr || self.tone_mapping == ToneMappingMode::Clip {
            yuv_to_rgb(y, u, v, self.color_space, self.color_range)
        } else {
            hdr_yuv_to_sdr_rgb(
                y,
                u,
                v,
                self.color_range,
                self.color_transfer,
                self.color_space,
                self.source_peak,
            )
        }
    }
}

/// Fallback peak of HDR sources in cd/m2, used when the frame carries no
/// MaxCLL (CTA-861.3) or mastering-display (ST 2086) metadata. Matches the
/// HLG reference display peak and the common HDR10 mastering peak; frames
/// with side data use their declared peak instead (see `core::HdrMetadata`).
const HDR_SOURCE_PEAK_NITS: f64 = DEFAULT_HDR_SOURCE_PEAK_NITS;
/// Luminance that maps to SDR white after tone mapping (BT.2408 reference
/// white). Highlights above this roll off into the 8-bit headroom.
const TONE_MAP_TARGET_PEAK_NITS: f64 = 203.0;

/// SMPTE ST 2084 (PQ) inverse EOTF: linear light in cd/m2 to a signal in
/// [0, 1] over the 10_000 cd/m2 PQ range.
#[inline]
fn pq_oetf(nits: f64) -> f64 {
    const M1: f64 = 2610.0 / 16384.0;
    const M2: f64 = 2523.0 / 4096.0 * 128.0;
    const C1: f64 = 3424.0 / 4096.0;
    const C2: f64 = 2413.0 / 4096.0 * 32.0;
    const C3: f64 = 2392.0 / 4096.0 * 32.0;

    let y = (nits / 10_000.0).clamp(0.0, 1.0);
    let yp = y.powf(M1);
    ((C1 + C2 * yp) / (1.0 + C3 * yp)).powf(M2)
}

/// SMPTE ST 2084 (PQ) EOTF: signal in [0, 1] to linear light in cd/m2.
#[inline]
fn pq_eotf(signal: f64) -> f64 {
    const M1_INV: f64 = 16384.0 / 2610.0;
    const M2_INV: f64 = 4096.0 / (2523.0 * 128.0);
    const C1: f64 = 3424.0 / 4096.0;
    const C2: f64 = 2413.0 / 4096.0 * 32.0;
    const C3: f64 = 2392.0 / 4096.0 * 32.0;

    let signal = signal.clamp(0.0, 1.0);
    let xp = signal.powf(M2_INV);
    let num = (xp - C1).max(0.0);
    let den = (C2 - C3 * xp).max(1e-9);
    10_000.0 * (num / den).powf(M1_INV)
}

/// ARIB STD-B67 HLG inverse OETF: signal in [0, 1] to scene-linear light
/// normalized to [0, 1].
#[inline]
fn hlg_inverse_oetf(signal: f64) -> f64 {
    const A: f64 = 0.17883277;
    const B: f64 = 0.28466892;
    const C: f64 = 0.55991073;

    let e = signal.clamp(0.0, 1.0);
    if e <= 0.5 {
        (e * e) / 3.0
    } else {
        (((e - C) / A).exp() + B) / 12.0
    }
}

/// BT.2390 EETF scale factor for the PQ-encoded luma `luma_nits` of a source
/// with `source_peak` cd/m2: 1.0 below the knee, rolling highlights off
/// toward the target peak above it.
fn bt2390_luma_scale(luma_nits: f64, source_peak: f64) -> f64 {
    let src_norm = pq_oetf(source_peak);
    let max_lum = pq_oetf(TONE_MAP_TARGET_PEAK_NITS) / src_norm;
    let knee = 1.5 * max_lum - 0.5;
    let yp = pq_oetf(luma_nits) / src_norm;
    if yp <= 0.0 || yp <= knee || knee >= 1.0 {
        return 1.0;
    }

    let t = (yp - knee) / (1.0 - knee);
    let t2 = t * t;
    let t3 = t2 * t;
    let p = (2.0 * t3 - 3.0 * t2 + 1.0) * knee
        + (t3 - 2.0 * t2 + t) * (1.0 - knee)
        + (-2.0 * t3 + 3.0 * t2) * max_lum;

    p / yp
}

/// Tone maps linear BT.2020 RGB (cd/m2) with a `source_peak` cd/m2 content
/// peak to the SDR target range by scaling each channel's PQ encoding with
/// the BT.2390 luma scale factor.
fn bt2390_tone_map(
    red_nits: f64,
    green_nits: f64,
    blue_nits: f64,
    source_peak: f64,
) -> (f64, f64, f64) {
    let luma = 0.2627 * red_nits + 0.6780 * green_nits + 0.0593 * blue_nits;
    let scale = bt2390_luma_scale(luma, source_peak);
    let map = |nits: f64| pq_eotf(pq_oetf(nits) * scale);
    (map(red_nits), map(green_nits), map(blue_nits))
}

/// Matrix (Kr, Kb) coefficients for the YUV families carried in
/// [`ColorSpace`].
#[inline]
fn matrix_coefficients(color_space: ColorSpace) -> (f64, f64) {
    match color_space {
        ColorSpace::Bt601 => (0.299, 0.114),
        ColorSpace::Bt709 => (0.2126, 0.0722),
        ColorSpace::Bt2020 => (0.2627, 0.0593),
    }
}

/// Full HDR sample path: 8-bit YUV -> linear HDR -> BT.2390 tone map ->
/// (BT.2020 -> BT.709 gamut) -> sRGB. `source_peak` is the tone-mapping
/// source peak in cd/m2 (see [`crate::core::HdrMetadata::source_peak_or`]).
fn hdr_yuv_to_sdr_rgb(
    y: u8,
    u: u8,
    v: u8,
    color_range: ColorRange,
    color_transfer: ColorTransfer,
    color_space: ColorSpace,
    source_peak: f64,
) -> (u8, u8, u8) {
    // 1. Normalize to luma [0, 1] and chroma [-0.5, 0.5].
    let (yf, cb, cr) = match color_range {
        ColorRange::Limited => (
            (f64::from(y) - 16.0) / 219.0,
            (f64::from(u) - 128.0) / 224.0,
            (f64::from(v) - 128.0) / 224.0,
        ),
        ColorRange::Full => (
            f64::from(y) / 255.0,
            (f64::from(u) - 128.0) / 255.0,
            (f64::from(v) - 128.0) / 255.0,
        ),
    };

    // 2. YUV -> non-linear RGB with the source matrix coefficients.
    let (kr, kb) = matrix_coefficients(color_space);
    let kg = 1.0 - kr - kb;
    let red_signal = yf + 2.0 * (1.0 - kr) * cr;
    let green_signal = yf - (2.0 * kr * (1.0 - kr) / kg) * cr - (2.0 * kb * (1.0 - kb) / kg) * cb;
    let blue_signal = yf + 2.0 * (1.0 - kb) * cb;

    // 3. EOTF to linear light in cd/m2. HLG is scene-referred, so the OOTF
    //    (gamma 1.2 at the source's reference display peak) is applied first.
    let (red_nits, green_nits, blue_nits) = match color_transfer {
        ColorTransfer::Hdr10 => (
            pq_eotf(red_signal),
            pq_eotf(green_signal),
            pq_eotf(blue_signal),
        ),
        ColorTransfer::Hlg => {
            let rs = hlg_inverse_oetf(red_signal);
            let gs = hlg_inverse_oetf(green_signal);
            let bs = hlg_inverse_oetf(blue_signal);
            let scene_luma = 0.2627 * rs + 0.6780 * gs + 0.0593 * bs;
            let ootf_scale = scene_luma.powf(0.2) * source_peak;
            (rs * ootf_scale, gs * ootf_scale, bs * ootf_scale)
        }
        ColorTransfer::Sdr => unreachable!("SDR frames take the fast path"),
    };

    // 4. BT.2390 tone mapping.
    let (red_t, green_t, blue_t) = bt2390_tone_map(red_nits, green_nits, blue_nits, source_peak);

    // 5. Normalize against the SDR reference white.
    let mut red_linear = (red_t / TONE_MAP_TARGET_PEAK_NITS).max(0.0);
    let mut green_linear = (green_t / TONE_MAP_TARGET_PEAK_NITS).max(0.0);
    let mut blue_linear = (blue_t / TONE_MAP_TARGET_PEAK_NITS).max(0.0);

    // 6. BT.2020 -> BT.709 gamut conversion (identity for BT.601/709).
    if color_space == ColorSpace::Bt2020 {
        let r = 1.6605 * red_linear - 0.5876 * green_linear - 0.0728 * blue_linear;
        let g = -0.1246 * red_linear + 1.1329 * green_linear - 0.0083 * blue_linear;
        let b = -0.0181 * red_linear - 0.1006 * green_linear + 1.1187 * blue_linear;
        red_linear = r.max(0.0);
        green_linear = g.max(0.0);
        blue_linear = b.max(0.0);
    }

    // 7. sRGB encode.
    (
        srgb_encode(red_linear),
        srgb_encode(green_linear),
        srgb_encode(blue_linear),
    )
}

#[inline]
fn srgb_encode(linear: f64) -> u8 {
    let linear = linear.clamp(0.0, 1.0);
    let encoded = if linear <= 0.003_130_8 {
        linear * 12.92
    } else {
        1.055 * linear.powf(1.0 / 2.4) - 0.055
    };
    (encoded * 255.0 + 0.5) as u8
}

fn coefficients(color_space: ColorSpace, color_range: ColorRange) -> (i32, i32, i32, i32) {
    match (color_space, color_range) {
        (ColorSpace::Bt601, crate::core::ColorRange::Limited) => (104_586, 25_680, 53_279, 132_201),
        (ColorSpace::Bt601, crate::core::ColorRange::Full) => (91_881, 22_554, 46_802, 116_130),
        (ColorSpace::Bt709, crate::core::ColorRange::Limited) => (117_489, 13_975, 34_925, 138_439),
        (ColorSpace::Bt709, crate::core::ColorRange::Full) => (103_188, 12_274, 30_680, 121_617),
        (ColorSpace::Bt2020, crate::core::ColorRange::Limited) => {
            (110_014, 12_277, 42_626, 140_363)
        }
        (ColorSpace::Bt2020, crate::core::ColorRange::Full) => (96_650, 10_784, 37_444, 123_282),
    }
}

#[inline]
fn yuv_to_rgb(
    y: u8,
    u: u8,
    v: u8,
    color_space: ColorSpace,
    color_range: crate::core::ColorRange,
) -> (u8, u8, u8) {
    // Q16.16 fixed-point coefficients (value * 65536).
    let luma = match color_range {
        crate::core::ColorRange::Limited => (i32::from(y) - 16) * 76_310,
        crate::core::ColorRange::Full => i32::from(y) << 16,
    };
    let chroma_u = i32::from(u) - 128;
    let chroma_v = i32::from(v) - 128;

    let (rv, gu, gv, bu) = coefficients(color_space, color_range);
    let red = luma + rv * chroma_v;
    let green = luma - gu * chroma_u - gv * chroma_v;
    let blue = luma + bu * chroma_u;

    (
        clamp_channel(red),
        clamp_channel(green),
        clamp_channel(blue),
    )
}

#[inline]
fn clamp_channel(value: i32) -> u8 {
    ((value + (1 << 15)) >> 16).clamp(0, 255) as u8
}

fn convert_error(message: String) -> EngineError {
    EngineError::Backend {
        component: "rgba-converter",
        message,
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        core::{Base, ColorRange, ColorSpace, ColorTransfer, MediaTime, VideoPixelFormat},
        decoder::{VideoPlane, VideoPlanes},
    };

    use super::{
        HDR_SOURCE_PEAK_NITS, RgbaConfig, RgbaConverter, ScalingMode, ToneMappingMode,
        bilinear_row_positions, bt2390_luma_scale, convert_frame_to_rgba, fit_dimensions,
        hdr_yuv_to_sdr_rgb, hlg_inverse_oetf, interp2, interp2d, pq_eotf, pq_oetf,
        validate_plane_layout, yuv_to_rgb,
    };
    use crate::renderer::RenderFrame;

    fn solid_frame(width: u32, height: u32, y: u8) -> RenderFrame {
        solid_frame_with_transfer(width, height, y, ColorTransfer::Sdr)
    }

    fn solid_frame_with_transfer(
        width: u32,
        height: u32,
        y: u8,
        transfer: ColorTransfer,
    ) -> RenderFrame {
        let y_len = width as usize * height as usize;
        let c_len = (width as usize / 2).max(1) * (height as usize / 2).max(1);
        RenderFrame {
            base: Base::new(),
            pts: MediaTime::ZERO,
            duration: None,
            width,
            height,
            pixel_format: VideoPixelFormat::Yuv420p,
            color_space: if transfer == ColorTransfer::Sdr {
                ColorSpace::Bt709
            } else {
                ColorSpace::Bt2020
            },
            color_range: ColorRange::Limited,
            color_transfer: transfer,
            hdr_metadata: None,
            sample_aspect_ratio: (1, 1),
            planes: VideoPlanes::Yuv420p {
                y: VideoPlane::from_bytes(vec![y; y_len], width as usize),
                u: VideoPlane::from_bytes(vec![128; c_len], (width as usize / 2).max(1)),
                v: VideoPlane::from_bytes(vec![128; c_len], (width as usize / 2).max(1)),
            },
        }
    }

    #[test]
    fn fit_dimensions_preserves_aspect_ratio() {
        assert_eq!(fit_dimensions(1920, 1080, 1280, 720), (1280, 720, 0, 0));
        assert_eq!(fit_dimensions(1080, 1920, 1280, 720), (405, 720, 437, 0));
        assert_eq!(fit_dimensions(0, 10, 100, 100), (0, 0, 0, 0));
    }

    #[test]
    fn yuv_to_rgb_converts_black_and_white() {
        assert_eq!(
            yuv_to_rgb(16, 128, 128, ColorSpace::Bt709, ColorRange::Limited),
            (0, 0, 0)
        );
        assert_eq!(
            yuv_to_rgb(235, 128, 128, ColorSpace::Bt709, ColorRange::Limited),
            (255, 255, 255)
        );
        assert_eq!(
            yuv_to_rgb(128, 128, 128, ColorSpace::Bt709, ColorRange::Limited),
            (130, 130, 130)
        );
    }

    #[test]
    fn yuv_to_rgb_maps_saturated_primaries() {
        assert_eq!(
            yuv_to_rgb(81, 90, 240, ColorSpace::Bt709, ColorRange::Limited),
            (255, 24, 0)
        );
        assert_eq!(
            yuv_to_rgb(145, 54, 34, ColorSpace::Bt709, ColorRange::Limited),
            (0, 216, 0)
        );
        assert_eq!(
            yuv_to_rgb(41, 240, 110, ColorSpace::Bt709, ColorRange::Limited),
            (0, 15, 255)
        );
    }

    #[test]
    fn yuv_to_rgb_handles_bt601_limited() {
        assert_eq!(
            yuv_to_rgb(16, 128, 128, ColorSpace::Bt601, ColorRange::Limited),
            (0, 0, 0)
        );
        assert_eq!(
            yuv_to_rgb(235, 128, 128, ColorSpace::Bt601, ColorRange::Limited),
            (255, 255, 255)
        );
        // BT.601 limited-range red lands at full saturation with negligible
        // spill into the other channels.
        let (r, g, b) = yuv_to_rgb(82, 90, 240, ColorSpace::Bt601, ColorRange::Limited);
        assert!(
            matches!((r, g, b), (255, 0..=2, 0..=2)),
            "unexpected BT.601 red: {r} {g} {b}"
        );
    }

    #[test]
    fn yuv_to_rgb_handles_full_range() {
        assert_eq!(
            yuv_to_rgb(0, 128, 128, ColorSpace::Bt709, ColorRange::Full),
            (0, 0, 0)
        );
        assert_eq!(
            yuv_to_rgb(255, 128, 128, ColorSpace::Bt709, ColorRange::Full),
            (255, 255, 255)
        );
        assert_eq!(
            yuv_to_rgb(128, 128, 128, ColorSpace::Bt709, ColorRange::Full),
            (128, 128, 128)
        );
    }

    #[test]
    fn plane_layout_validation_accepts_ffmpeg_like_frames() {
        let planes = VideoPlanes::Yuv420p {
            y: VideoPlane::from_bytes(vec![0; 1920 * 1080], 1920),
            u: VideoPlane::from_bytes(vec![0; 960 * 540], 960),
            v: VideoPlane::from_bytes(vec![0; 960 * 540], 960),
        };
        assert!(validate_plane_layout(1920, 1080, &planes).is_ok());

        let planes = VideoPlanes::Nv12 {
            y: VideoPlane::from_bytes(vec![0; 1920 * 1080], 1920),
            uv: VideoPlane::from_bytes(vec![0; 1920 * 540], 1920),
        };
        assert!(validate_plane_layout(1920, 1080, &planes).is_ok());
    }

    #[test]
    fn plane_layout_validation_rejects_short_uv_stride() {
        let planes = VideoPlanes::Nv12 {
            y: VideoPlane::from_bytes(vec![0; 64], 8),
            uv: VideoPlane::from_bytes(vec![0; 32], 4),
        };
        let err = validate_plane_layout(8, 8, &planes)
            .expect_err("UV stride below chroma row width must be rejected");
        assert!(err.to_string().contains("UV"));
    }

    #[test]
    fn bilinear_interpolation_blends_uniform_and_midpoint() {
        assert_eq!(interp2(100, 100, 0), 100);
        assert_eq!(interp2(0, 255, 128), 127);
        assert_eq!(interp2(0, 255, 256), 255);

        // Uniform neighborhood stays exact at any weights.
        assert_eq!(interp2d(90, 90, 90, 90, 0, 0), 90);
        assert_eq!(interp2d(90, 90, 90, 90, 255, 255), 90);

        // 50/50 blend of a 0/255 checkerboard lands on the midpoint.
        assert_eq!(interp2d(0, 255, 255, 0, 128, 128), 127);
    }

    #[test]
    fn bilinear_row_positions_track_source_grid() {
        // 1:1 mapping.
        let (y0, wy, cy0, cwy) = bilinear_row_positions(8, 16, 16);
        assert_eq!((y0, wy, cy0, cwy), (8, 0, 4, 0));

        // Downscale 15 -> 8: destination row 7 maps to source 13.125
        // (y0=13, weight 32/256) and chroma row 6.5625 (cy0=6, weight 144/256).
        let (y0, wy, cy0, cwy) = bilinear_row_positions(7, 15, 8);
        assert_eq!((y0, wy, cy0, cwy), (13, 32, 6, 144));
    }

    #[test]
    fn converter_renders_solid_frame_end_to_end() {
        // Limited-range gray Y=128 converts to (130, 130, 130) in BT.709.
        let frame = solid_frame(4, 4, 128);
        let out = convert_frame_to_rgba(&frame, 4, 4, ScalingMode::Nearest)
            .expect("conversion should succeed");
        assert_eq!(out.len(), 4 * 4 * 4);

        for pixel in out.chunks_exact(4) {
            assert_eq!(pixel[0], 130);
            assert_eq!(pixel[1], 130);
            assert_eq!(pixel[2], 130);
            assert_eq!(pixel[3], 255);
        }
    }

    #[test]
    fn converter_letterboxes_and_preserves_center() {
        // 4x4 frame into 8x16: scale is height-limited to 2x, producing an
        // 8x8 video band centered vertically (rows 4..12).
        let frame = solid_frame(4, 4, 235);
        let out = convert_frame_to_rgba(&frame, 8, 16, ScalingMode::Nearest)
            .expect("conversion should succeed");
        let stride = 8 * 4;

        let pixel = |x: usize, y: usize| -> [u8; 4] {
            out[y * stride + x * 4..y * stride + x * 4 + 4]
                .try_into()
                .unwrap()
        };

        // Rows outside the video band are the clear color.
        for (x, y) in [(0, 0), (7, 0), (0, 2), (7, 2), (0, 14), (7, 15)] {
            assert_eq!(pixel(x, y), [0, 0, 0, 255], "pixel ({x},{y})");
        }

        // Video band center carries converted white.
        let center = pixel(4, 8);
        assert_eq!(center, [255, 255, 255, 255]);
    }

    #[test]
    fn converter_bilinear_upscales_gradient() {
        // 2x2 frame: Y ramp 16 (x=0) -> 235 (x=1), chroma neutral.
        // Output 4x4 (2x upscale in both axes) so the scaler actually runs.
        let frame = RenderFrame {
            base: Base::new(),
            pts: MediaTime::ZERO,
            duration: None,
            width: 2,
            height: 2,
            pixel_format: VideoPixelFormat::Yuv420p,
            color_space: ColorSpace::Bt709,
            color_range: ColorRange::Limited,
            color_transfer: ColorTransfer::Sdr,
            hdr_metadata: None,
            sample_aspect_ratio: (1, 1),
            planes: VideoPlanes::Yuv420p {
                y: VideoPlane::from_bytes(vec![16, 235, 16, 235], 2),
                u: VideoPlane::from_bytes(vec![128], 1),
                v: VideoPlane::from_bytes(vec![128], 1),
            },
        };

        let out = convert_frame_to_rgba(&frame, 4, 4, ScalingMode::Bilinear)
            .expect("conversion should succeed");
        let gray = |x: usize, y: usize| out[y * 4 * 4 + x * 4];

        // Column mapping at 2x: 0 -> Y[0], 0.5 -> midpoint blend,
        // 1.0 -> Y[1], 1.5 -> edge-clamped Y[1].
        for y in 0..4 {
            assert_eq!(gray(0, y), 0, "col0 row{y}"); // Y=16 -> black
            assert!(
                (125..=129).contains(&gray(1, y)),
                "midpoint gray {} row{y}",
                gray(1, y)
            );
            assert_eq!(gray(2, y), 255, "col2 row{y}"); // Y=235 -> white
            assert_eq!(gray(3, y), 255, "col3 row{y}"); // clamped edge
        }
    }

    #[test]
    fn converter_rejects_zero_output_size() {
        let frame = solid_frame(4, 4, 128);
        assert!(convert_frame_to_rgba(&frame, 0, 4, ScalingMode::Nearest).is_err());
    }

    #[test]
    fn pq_round_trips_luminance() {
        for nits in [0.005, 0.1, 1.0, 100.0, 203.0, 1000.0, 10_000.0] {
            let signal = pq_oetf(nits);
            assert!(
                (0.0..=1.0).contains(&signal),
                "pq({nits}) = {signal} out of range"
            );
            let back = pq_eotf(signal);
            assert!(
                (back - nits).abs() <= nits * 1e-6 + 1e-6,
                "pq roundtrip {nits}: got {back}"
            );
        }
    }

    #[test]
    fn pq_matches_known_reference_points() {
        // 100 nits ≈ 0.508 and 1000 nits ≈ 0.752 in the PQ curve.
        assert!((pq_oetf(100.0) - 0.508_1).abs() < 1e-3);
        assert!((pq_oetf(1000.0) - 0.751_8).abs() < 1e-3);
    }

    #[test]
    fn hlg_inverse_oetf_matches_reference_points() {
        assert_eq!(hlg_inverse_oetf(0.0), 0.0);
        assert!((hlg_inverse_oetf(0.5) - 1.0 / 12.0).abs() < 1e-9);
        // 75% signal ≈ 0.265 scene-linear (HLG reference white region).
        assert!((hlg_inverse_oetf(0.75) - 0.265).abs() < 5e-3);
    }

    #[test]
    fn bt2390_scale_is_unity_below_knee_and_rolls_off_above() {
        // Far below the knee: untouched.
        assert!((bt2390_luma_scale(20.0, HDR_SOURCE_PEAK_NITS) - 1.0).abs() < 1e-9);
        assert!((bt2390_luma_scale(0.0, HDR_SOURCE_PEAK_NITS) - 1.0).abs() < 1e-9);

        let five_hundred = bt2390_luma_scale(500.0, HDR_SOURCE_PEAK_NITS);
        let thousand = bt2390_luma_scale(1000.0, HDR_SOURCE_PEAK_NITS);
        assert!(five_hundred < 1.0, "500 nits should compress");
        assert!(
            thousand < five_hundred,
            "deeper highlights compress more: {thousand} vs {five_hundred}"
        );
    }

    #[test]
    fn bt2390_scale_depends_on_source_peak() {
        // A brighter declared peak compresses the same absolute luma harder.
        let at_1000 = bt2390_luma_scale(1000.0, 1000.0);
        let at_4000 = bt2390_luma_scale(1000.0, 4000.0);
        assert!(at_1000 < 1.0);
        assert!(
            at_4000 < at_1000,
            "a 4000-nit peak should compress 1000-nit luma more: {at_4000} vs {at_1000}"
        );
        // A source whose peak matches the SDR target needs no compression.
        assert!((bt2390_luma_scale(203.0, 203.0) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn hdr_output_follows_declared_source_peak() {
        // PQ decoding is peak-independent, so the same Y sample yields the
        // same absolute luma against both peaks; the brighter declared peak
        // must compress it darker.
        let sample = |peak: f64| {
            let (r, _, _) = hdr_yuv_to_sdr_rgb(
                128,
                128,
                128,
                ColorRange::Limited,
                ColorTransfer::Hdr10,
                ColorSpace::Bt2020,
                peak,
            );
            i32::from(r)
        };
        assert!(
            sample(4000.0) < sample(1000.0),
            "brighter source peak should map the same luma darker"
        );
        // With the fallback peak the output matches the legacy fixed path.
        assert_eq!(sample(HDR_SOURCE_PEAK_NITS), sample(1000.0));
    }

    #[test]
    fn hdr_gray_stays_neutral() {
        for (transfer, y) in [
            (ColorTransfer::Hdr10, 128_u8),
            (ColorTransfer::Hdr10, 235),
            (ColorTransfer::Hlg, 128),
            (ColorTransfer::Hlg, 180),
            (ColorTransfer::Hlg, 235),
        ] {
            let (r, g, b) = hdr_yuv_to_sdr_rgb(
                y,
                128,
                128,
                ColorRange::Limited,
                transfer,
                ColorSpace::Bt2020,
                HDR_SOURCE_PEAK_NITS,
            );
            let max = r.max(g).max(b);
            let min = r.min(g).min(b);
            assert!(
                max - min <= 1,
                "gray {y} ({transfer:?}) went chromatic: ({r}, {g}, {b})"
            );
        }
    }

    #[test]
    fn hdr_tone_mapping_is_monotonic_in_brightness() {
        // HLG gray ramp through inverse OETF breakpoints.
        let mut previous = -1_i32;
        for y in [81_u8, 128, 180, 206, 235] {
            let (r, _, _) = hdr_yuv_to_sdr_rgb(
                y,
                128,
                128,
                ColorRange::Limited,
                ColorTransfer::Hlg,
                ColorSpace::Bt2020,
                HDR_SOURCE_PEAK_NITS,
            );
            assert!(
                i32::from(r) >= previous,
                "HLG gray ramp not monotonic at {y}"
            );
            previous = i32::from(r);
        }
    }

    #[test]
    fn hlg_diffuse_white_lands_near_sdr_top() {
        // HLG 75% signal is the BT.2408 reference diffuse white; after
        // tone mapping toward the 203-nit SDR target it should land in the
        // upper SDR range without hard clipping.
        let (r, g, b) = hdr_yuv_to_sdr_rgb(
            180,
            128,
            128,
            ColorRange::Limited,
            ColorTransfer::Hlg,
            ColorSpace::Bt2020,
            HDR_SOURCE_PEAK_NITS,
        );
        assert!((210..=250).contains(&r), "HLG diffuse white landed at {r}");
        assert_eq!(r, g);
        assert_eq!(g, b);
    }

    #[test]
    fn hdr10_highlights_clip_into_the_sdr_headroom() {
        // PQ 100% signal (10000 nits) must saturate at white.
        let (r, _, _) = hdr_yuv_to_sdr_rgb(
            235,
            128,
            128,
            ColorRange::Limited,
            ColorTransfer::Hdr10,
            ColorSpace::Bt2020,
            HDR_SOURCE_PEAK_NITS,
        );
        assert_eq!(r, 255);
    }

    #[test]
    fn hdr10_mid_gray_does_not_clip() {
        // PQ signal for ~100 cd/m² (limited-range Y=128) must land below
        // white; the EOTF already returns nits, so applying a second
        // 10_000 scale would saturate every HDR10 frame.
        let (r, g, b) = hdr_yuv_to_sdr_rgb(
            128,
            128,
            128,
            ColorRange::Limited,
            ColorTransfer::Hdr10,
            ColorSpace::Bt2020,
            HDR_SOURCE_PEAK_NITS,
        );
        assert!((150..=250).contains(&r), "HDR10 mid-gray landed at {r}");
        assert_eq!(r, g);
        assert_eq!(g, b);
    }

    #[test]
    fn tone_mapping_changes_hdr_output_but_clip_preserves_legacy_behavior() {
        // Y=180 (HLG diffuse white) tone maps below white; Y=235 saturates
        // in both paths and could not tell them apart.
        let hdr = solid_frame_with_transfer(4, 4, 180, ColorTransfer::Hdr10);
        let sdr = solid_frame(4, 4, 180);

        let convert_with = |frame: &RenderFrame, mode: ToneMappingMode| {
            let mut converter = RgbaConverter::new(RgbaConfig {
                width: 4,
                height: 4,
                tone_mapping: mode,
                ..RgbaConfig::default()
            })
            .expect("converter");
            converter.convert(frame).expect("convert").to_vec()
        };

        let clip = convert_with(&hdr, ToneMappingMode::Clip);
        let sdr_out = convert_with(&sdr, ToneMappingMode::Clip);
        assert_eq!(clip, sdr_out, "Clip mode must decode HDR samples like SDR");

        let mapped = convert_with(&hdr, ToneMappingMode::Bt2390);
        assert_ne!(mapped, clip, "Bt2390 should change HDR output");
    }

    #[test]
    fn tone_mapping_setting_is_ignored_for_sdr_frames() {
        let frame = solid_frame(4, 4, 128);
        let default_out =
            convert_frame_to_rgba(&frame, 4, 4, ScalingMode::Nearest).expect("default");
        let clip_out = {
            let mut converter = RgbaConverter::new(RgbaConfig {
                width: 4,
                height: 4,
                tone_mapping: ToneMappingMode::Clip,
                ..RgbaConfig::default()
            })
            .expect("converter");
            converter.convert(&frame).expect("convert").to_vec()
        };
        assert_eq!(default_out, clip_out);
    }
}
