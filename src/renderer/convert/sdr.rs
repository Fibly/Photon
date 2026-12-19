//! Exact specializations of Photon's bilinear converter for the two common
//! sampling grids. Write the UI's owned RGBA buffer directly, in parallel.

use crate::{
    core::{ColorRange, ColorTransfer},
    decoder::{VideoPlane, VideoPlanes},
    renderer::RenderFrame,
};
use rayon::prelude::*;
use std::sync::LazyLock;

#[cfg(target_arch = "x86_64")]
mod avx2;

// Match Photon's worker cap, but keep the workers across frames.
static WORKERS: LazyLock<Option<rayon::ThreadPool>> = LazyLock::new(|| {
    let threads = std::thread::available_parallelism().ok()?.get().min(8);
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .ok()
});

fn fits(plane: &VideoPlane, width: usize, height: usize) -> bool {
    plane.stride >= width
        && (height - 1)
            .checked_mul(plane.stride)
            .and_then(|offset| offset.checked_add(width))
            .is_some_and(|end| end <= plane.bytes.len())
}

fn row(plane: &VideoPlane, index: usize, width: usize) -> &[u8] {
    let start = index * plane.stride;
    &plane.bytes[start..start + width]
}

/// A half step in Photon's Q8 interpolation truncates *before* the
/// vertical pass. A rounded average or a single four-tap sum differs.
#[inline]
fn half(a: u8, b: u8) -> u8 {
    ((u16::from(a) + u16::from(b)) >> 1) as u8
}

// Resolve Photon's Q16 coefficients once per frame, outside the pixel loop.
// Coefficient names give the output channel and its input, e.g. rv = red from V.
struct Matrix {
    bias: i32,
    gain: i32,
    rv: i32,
    gu: i32,
    gv: i32,
    bu: i32,
}

impl Matrix {
    fn for_frame(frame: &RenderFrame) -> Self {
        let (bias, gain) = match frame.color_range {
            ColorRange::Limited => (16, 76_310),
            ColorRange::Full => (0, 65_536),
        };
        let (rv, gu, gv, bu) = super::coefficients(frame.color_space, frame.color_range);
        Self {
            bias,
            gain,
            rv,
            gu,
            gv,
            bu,
        }
    }

    #[inline]
    fn pixel(&self, y: u8, u: u8, v: u8) -> [u8; 4] {
        let Self {
            bias,
            gain,
            rv,
            gu,
            gv,
            bu,
        } = *self;
        let luma = (i32::from(y) - bias) * gain + 32_768;
        let u = i32::from(u) - 128;
        let v = i32::from(v) - 128;
        let channel = |value: i32| (value >> 16).clamp(0, 255) as u8;
        [
            channel(luma + rv * v),
            channel(luma - gu * u - gv * v),
            channel(luma + bu * u),
            255,
        ]
    }
}

/// Interpolate one chroma channel for two adjacent output pixels.
#[inline]
fn chroma_pair(top: &[u8], bottom: &[u8], column: usize, odd_row: bool) -> (u8, u8) {
    let next = (column + 1).min(top.len() - 1);
    let right = half(top[column], top[next]);
    if odd_row {
        (
            half(top[column], bottom[column]),
            half(right, half(bottom[column], bottom[next])),
        )
    } else {
        (top[column], right)
    }
}

pub(super) fn convert(frame: &RenderFrame, width: u32, height: u32, rgba: &mut [u8]) -> Option<()> {
    let VideoPlanes::Yuv420p { y, u, v } = &frame.planes else {
        return None;
    };
    let (num, den) = frame.sample_aspect_ratio;
    if frame.color_transfer != ColorTransfer::Sdr
        || (num != den && num != 0 && den != 0)
        || width == 0
        || height == 0
        || frame.width % 2 != 0
        || frame.height % 2 != 0
    {
        return None;
    }
    let (source_width, source_height) = (frame.width as usize, frame.height as usize);
    let (chroma_width, chroma_height) = (source_width / 2, source_height / 2);
    let output = (width as usize, height as usize);
    let half_size = output == (chroma_width, chroma_height);
    if (!half_size && output != (source_width, source_height))
        || !fits(y, source_width, source_height)
        || !fits(u, chroma_width, chroma_height)
        || !fits(v, chroma_width, chroma_height)
    {
        return None;
    }

    let matrix = Matrix::for_frame(frame);
    #[cfg(target_arch = "x86_64")]
    let vectorized = std::is_x86_feature_detected!("avx2");
    let workers = WORKERS.as_ref()?;
    let pitch = output.0.checked_mul(4)?;
    debug_assert_eq!(rgba.len(), pitch * output.1);
    workers.install(|| {
        rgba.par_chunks_mut(pitch).enumerate().for_each(|(r, dst)| {
            if half_size {
                // At 2:1 all luma and chroma samples land on integer coordinates.
                let luma = row(y, 2 * r, source_width);
                let u_row = row(u, r, chroma_width);
                let v_row = row(v, r, chroma_width);
                #[cfg(target_arch = "x86_64")]
                let start = if vectorized {
                    // SAFETY: checked once per frame before dispatching the rows.
                    unsafe { avx2::half_size(&matrix, dst, luma, u_row, v_row) }
                } else {
                    0
                };
                #[cfg(not(target_arch = "x86_64"))]
                let start = 0;
                for (x, out) in dst.chunks_exact_mut(4).enumerate().skip(start) {
                    out.copy_from_slice(&matrix.pixel(luma[2 * x], u_row[x], v_row[x]));
                }
                return;
            }

            let luma = row(y, r, source_width);
            let top = r / 2;
            let bottom = (top + 1).min(chroma_height - 1);
            let u_top = row(u, top, chroma_width);
            let v_top = row(v, top, chroma_width);
            let u_bottom = row(u, bottom, chroma_width);
            let v_bottom = row(v, bottom, chroma_width);
            #[cfg(target_arch = "x86_64")]
            let start = if vectorized {
                // SAFETY: checked once per frame before dispatching the rows.
                unsafe {
                    avx2::native(
                        &matrix,
                        dst,
                        luma,
                        (u_top, v_top),
                        (u_bottom, v_bottom),
                        r % 2 == 1,
                    )
                }
            } else {
                0
            };
            #[cfg(not(target_arch = "x86_64"))]
            let start = 0;
            for (x, pair) in dst.chunks_exact_mut(8).enumerate().skip(start) {
                let (u0, u1) = chroma_pair(u_top, u_bottom, x, r % 2 == 1);
                let (v0, v1) = chroma_pair(v_top, v_bottom, x, r % 2 == 1);
                pair[..4].copy_from_slice(&matrix.pixel(luma[2 * x], u0, v0));
                pair[4..].copy_from_slice(&matrix.pixel(luma[2 * x + 1], u1, v1));
            }
        });
    });
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        core::{Base, ColorSpace, MediaTime, VideoPixelFormat},
        renderer::{ChannelOrder, RgbaConfig, RgbaConverter},
    };

    fn sample(width: u32, height: u32, pad: usize) -> RenderFrame {
        let mut seed = 73u32;
        let mut plane = |w: u32, h: u32| {
            let stride = w as usize + pad;
            let bytes = (0..stride * h as usize - pad)
                .map(|_| {
                    seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                    (seed >> 24) as u8
                })
                .collect();
            VideoPlane::from_bytes(bytes, stride)
        };
        RenderFrame {
            base: Base::new(),
            pts: MediaTime::ZERO,
            duration: None,
            width,
            height,
            pixel_format: VideoPixelFormat::Yuv420p,
            color_space: ColorSpace::Bt709,
            color_range: ColorRange::Limited,
            color_transfer: ColorTransfer::Sdr,
            hdr_metadata: None,
            sample_aspect_ratio: (1, 1),
            planes: VideoPlanes::Yuv420p {
                y: plane(width, height),
                u: plane(width / 2, height / 2),
                v: plane(width / 2, height / 2),
            },
        }
    }

    fn fast(frame: &RenderFrame, width: u32, height: u32) -> Option<Vec<u8>> {
        let mut rgba = vec![0; width as usize * height as usize * 4];
        convert(frame, width, height, &mut rgba)?;
        Some(rgba)
    }

    fn reference(width: u32, height: u32) -> RgbaConverter {
        RgbaConverter::new(RgbaConfig {
            width,
            height,
            channel_order: ChannelOrder::Rgba,
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn matches_photon_including_edges_padding_and_clipping() {
        for (w, h, pad) in [
            (2, 2, 0),
            (16, 8, 7),
            (18, 6, 0),
            (30, 12, 1),
            (38, 26, 7),
            (128, 64, 0),
        ] {
            let mut f = sample(w, h, pad);
            for space in [ColorSpace::Bt601, ColorSpace::Bt709, ColorSpace::Bt2020] {
                f.color_space = space;
                for range in [ColorRange::Full, ColorRange::Limited] {
                    f.color_range = range;
                    for (x, y) in [(w, h), (w / 2, h / 2)] {
                        assert_eq!(
                            fast(&f, x, y).unwrap(),
                            reference(x, y).convert_scaled(&f).unwrap()
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn owned_and_borrowed_outputs_can_alternate() {
        let mut renderer = reference(64, 32);
        let mut f = sample(64, 32, 0);
        let first = renderer.convert_owned(&f).unwrap();
        assert_eq!(renderer.convert(&f).unwrap(), first);
        f.sample_aspect_ratio = (4, 3);
        assert_eq!(
            renderer.convert_owned(&f).unwrap(),
            reference(64, 32).convert_scaled(&f).unwrap()
        );
        assert_eq!(
            renderer.convert(&f).unwrap(),
            reference(64, 32).convert_scaled(&f).unwrap()
        );
    }

    #[test]
    fn recycled_buffer_is_overwritten_and_wrong_sizes_are_ignored() {
        let mut converter = reference(128, 64);
        let mut f = sample(128, 64, 3);
        let mut pixels = converter.convert_owned(&f).unwrap();
        let ptr = pixels.as_ptr();
        pixels.fill(42);
        converter.recycle_buffer(pixels);
        f.color_range = ColorRange::Full;
        let second = converter.convert_owned(&f).unwrap();
        assert_eq!(ptr, second.as_ptr());
        assert_eq!(second, reference(128, 64).convert_scaled(&f).unwrap());

        converter.recycle_buffer(vec![0; 4]);
        assert_eq!(converter.convert_owned(&f).unwrap(), second);
    }

    #[test]
    fn delegates_other_grids_hdr_and_invalid_planes() {
        let mut f = sample(64, 32, 0);
        assert!(fast(&f, 48, 24).is_none());
        f.sample_aspect_ratio = (4, 3);
        assert!(fast(&f, 64, 32).is_none());
        f.sample_aspect_ratio = (1, 1);
        for transfer in [ColorTransfer::Hdr10, ColorTransfer::Hlg] {
            f.color_transfer = transfer;
            assert!(fast(&f, 64, 32).is_none());
        }
        f.color_transfer = ColorTransfer::Sdr;
        f.width = 63;
        assert!(fast(&f, 63, 32).is_none());
        f.width = 64;
        if let VideoPlanes::Yuv420p { u, .. } = &mut f.planes {
            *u = VideoPlane::from_bytes(vec![0; 511], 32);
        }
        assert!(fast(&f, 64, 32).is_none());
    }

    #[test]
    #[ignore = "timing probe: run optimized with --ignored --nocapture"]
    fn benchmark_owned_rgba() {
        for (w, h) in [(1280, 720), (1920, 1080), (3840, 2160)] {
            let f = sample(w, h, 0);
            let (x, y) = if w > 1920 { (w / 2, h / 2) } else { (w, h) };
            let mut photon = reference(x, y);
            let mut optimized = reference(x, y);
            assert!(optimized.convert_owned(&f).unwrap() == photon.convert_scaled(&f).unwrap());
            let mut reused = reference(x, y);
            let mut times = [Vec::new(), Vec::new(), Vec::new()];
            for round in 0..110 {
                for offset in 0..3 {
                    let which = (round + offset) % 3;
                    let start = std::time::Instant::now();
                    let pixels = match which {
                        0 => photon.convert_scaled(&f).unwrap().to_vec(),
                        1 => optimized.convert_owned(&f).unwrap(),
                        _ => reused.convert_owned(&f).unwrap(),
                    };
                    std::hint::black_box(&pixels);
                    if which == 2 {
                        reused.recycle_buffer(pixels);
                    }
                    if round >= 10 {
                        times[which].push(start.elapsed());
                    }
                }
            }
            for (name, mut samples) in ["Generic + copy", "Owned", "Recycled"]
                .into_iter()
                .zip(times)
            {
                samples.sort_unstable();
                eprintln!(
                    "{w}x{h} {name} median {:?} p95 {:?}",
                    samples[49], samples[94]
                );
            }
        }
    }
}
