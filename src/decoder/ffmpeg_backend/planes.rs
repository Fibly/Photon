use super::*;
use ffmpeg::format::Pixel;

fn filled(format: Pixel, width: u32, height: u32) -> ffmpeg::frame::Video {
    let mut frame = ffmpeg::frame::Video::new(format, width, height);
    for i in 0..frame.planes() {
        frame.data_mut(i).fill(50 + i as u8);
    }
    frame
}

#[test]
fn padded_planes_stay_valid_across_threads_and_frame_replacement() {
    for (pixel, format) in [
        (Pixel::YUV420P, VideoPixelFormat::Yuv420p),
        (Pixel::NV12, VideoPixelFormat::Nv12),
    ] {
        let frame = filled(pixel, 641, 359);
        let expected: Vec<_> = (0..frame.planes())
            .map(|i| {
                (
                    frame.stride(i),
                    frame.data(i).len(),
                    frame.data(i).as_ptr() as usize,
                )
            })
            .collect();
        let planes = video_planes(frame, format).unwrap();
        let retained = planes.clone();
        drop(planes);
        let mut next = filled(pixel, 641, 359);
        next.data_mut(0).fill(0);
        thread::spawn(move || {
            let check = |i: usize, plane: VideoPlane| {
                assert_eq!(plane.stride, expected[i].0);
                assert_eq!(plane.bytes.len(), expected[i].1);
                assert!(plane.bytes.iter().all(|&b| b == 50 + i as u8));
                #[cfg(feature = "shared-frames")]
                assert_eq!(plane.bytes.as_ptr() as usize, expected[i].2);
            };
            match retained {
                VideoPlanes::Yuv420p { y, u, v } => {
                    check(0, y);
                    check(1, u);
                    check(2, v);
                }
                VideoPlanes::Nv12 { y, uv } => {
                    check(0, y);
                    check(1, uv);
                }
            }
        })
        .join()
        .unwrap();
    }
}

#[test]
fn missing_video_planes_return_an_error() {
    assert!(video_planes(ffmpeg::frame::Video::empty(), VideoPixelFormat::Yuv420p).is_err());
}

/// Measure handoff of a completed AVFrame. Pixel production, conversion
/// and eventual deallocation are outside the timed region.
#[test]
#[ignore = "Run with --release and --nocapture"]
fn benchmark_plane_handoff() {
    for (width, height) in [(1920, 1080), (3840, 2160)] {
        let mut times = Vec::new();
        for i in 0..110 {
            let frame = filled(Pixel::YUV420P, width, height);
            let start = Instant::now();
            let planes = video_planes(frame, VideoPixelFormat::Yuv420p).unwrap();
            std::hint::black_box(&planes);
            let elapsed = start.elapsed();
            if i >= 10 {
                times.push(elapsed);
            }
        }
        times.sort_unstable();
        eprintln!(
            "{width}x{height} plane handoff median {:?}, p95 {:?}",
            times[49], times[94]
        );
    }
}
