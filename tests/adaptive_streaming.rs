//! Adaptive streaming (HLS) end-to-end tests.
//!
//! Each test synthesizes its own two-variant local HLS tree (MPEG-2 video in
//! MPEG-TS segments, master playlist with `BANDWIDTH`/`RESOLUTION`), so the
//! suite needs no network and no external media files: the current FFmpeg
//! build ships the HLS demuxer even with network protocols disabled.

#![cfg(feature = "ffmpeg")]

use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, Sender, unbounded};
use media_playback_engine::{
    Result,
    demuxer::MediaSource,
    engine::{AdaptiveBitrateConfig, EngineBuilder, EngineRuntime, PipelineBackends, RuntimeConfig},
    events::{MediaInfo, PlaybackEvent},
    renderer::{RenderFrame, VideoRenderer},
};

const FPS: u32 = 10;
const FRAMES_PER_SEGMENT: u32 = 10;
const SEGMENTS: u32 = 3;

/// Variant ladder used by the fixture, ascending bandwidth. Resolutions are
/// MPEG-2 friendly (multiples of 16): (width, height, BANDWIDTH).
const VARIANTS: [(u32, u32, u64); 2] = [(128, 96, 200_000), (256, 192, 600_000)];

#[derive(Debug)]
struct ProbeRenderer {
    frame_tx: Sender<RenderFrame>,
}

impl VideoRenderer for ProbeRenderer {
    fn upload_frame(&mut self, frame: RenderFrame) -> Result<()> {
        let _ = self.frame_tx.send(frame);
        Ok(())
    }

    fn draw(&mut self) -> Result<()> {
        Ok(())
    }
}

/// A generated two-variant HLS tree:
///
/// ```text
/// <root>/master.m3u8
/// <root>/low/index.m3u8  + seg_N.ts (128x96,  BANDWIDTH=200000)
/// <root>/high/index.m3u8 + seg_N.ts (256x192, BANDWIDTH=600000)
/// ```
struct HlsFixture {
    root: PathBuf,
}

impl HlsFixture {
    fn generate() -> Self {
        media_playback_engine::init_ffmpeg().expect("ffmpeg should initialize");

        let root = std::env::temp_dir().join(format!(
            "mpe-hls-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock should be set")
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).expect("fixture root should be creatable");

        let mut master = String::from("#EXTM3U\n#EXT-X-VERSION:3\n");
        for (quality, &(width, height, bandwidth)) in ["low", "high"].iter().zip(VARIANTS.iter()) {
            let dir = root.join(quality);
            std::fs::create_dir_all(&dir).expect("variant dir should be creatable");

            let mut playlist = String::from(
                "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:0\n",
            );
            for segment in 0..SEGMENTS {
                let segment_name = format!("seg_{segment}.ts");
                Self::write_segment(
                    &dir.join(&segment_name),
                    width,
                    height,
                    segment * FRAMES_PER_SEGMENT,
                );
                playlist.push_str(&format!("#EXTINF:1.000,\n{segment_name}\n"));
            }
            playlist.push_str("#EXT-X-ENDLIST\n");
            std::fs::write(dir.join("index.m3u8"), playlist).expect("playlist should be writable");

            master.push_str(&format!(
                "#EXT-X-STREAM-INF:BANDWIDTH={bandwidth},RESOLUTION={width}x{height}\n{quality}/index.m3u8\n"
            ));
        }
        std::fs::write(root.join("master.m3u8"), master).expect("master should be writable");

        Self { root }
    }

    fn master_uri(&self) -> String {
        self.root.join("master.m3u8").to_string_lossy().into_owned()
    }

    /// Encodes one MPEG-2/MPEG-TS segment of [`FRAMES_PER_SEGMENT`] frames
    /// with a per-frame brightness ramp, so every segment carries real
    /// (decodable, moving) video content.
    fn write_segment(path: &Path, width: u32, height: u32, start_frame: u32) {
        use ffmpeg_next::{Rational, codec, format, frame};

        let mut output = format::output(path).expect("segment output should open");
        let codec = codec::encoder::find(codec::Id::MPEG2VIDEO).expect("mpeg2 encoder should exist");
        let mut stream = output.add_stream(Some(codec)).expect("stream should add");
        let stream_index = stream.index();

        let encoder_context = codec::context::Context::new_with_codec(codec);
        let mut encoder = encoder_context.encoder().video().expect("video encoder");
        encoder.set_width(width);
        encoder.set_height(height);
        encoder.set_format(format::Pixel::YUV420P);
        encoder.set_frame_rate(Some(Rational(FPS as i32, 1)));
        encoder.set_time_base(Rational(1, FPS as i32));
        // No B-frames: a negative first DTS is written as a negative MPEG-TS
        // timestamp, which the demuxer then reports as a corrupt packet.
        encoder.set_max_b_frames(0);
        encoder.set_gop(FRAMES_PER_SEGMENT);
        let mut encoder = encoder.open().expect("encoder should open");
        stream.set_parameters(&encoder);

        output.write_header().expect("segment header should write");
        let stream_time_base = output
            .stream(stream_index)
            .expect("stream should exist")
            .time_base();

        for offset in 0..FRAMES_PER_SEGMENT {
            let number = start_frame + offset;
            let mut video = frame::Video::new(format::Pixel::YUV420P, width, height);
            fill_gradient(&mut video, number);
            video.set_pts(Some(i64::from(number)));

            encoder.send_frame(&video).expect("frame should encode");
            drain_encoder(&mut output, &mut encoder, stream_index, stream_time_base);
        }

        encoder.send_eof().expect("encoder eof");
        drain_encoder(&mut output, &mut encoder, stream_index, stream_time_base);
        output.write_trailer().expect("segment trailer");
    }
}

impl Drop for HlsFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn drain_encoder(
    output: &mut ffmpeg_next::format::context::Output,
    encoder: &mut ffmpeg_next::codec::encoder::video::Video,
    stream_index: usize,
    stream_time_base: ffmpeg_next::Rational,
) {
    use ffmpeg_next::{Rational, packet};

    let mut encoded = packet::Packet::empty();
    while encoder.receive_packet(&mut encoded).is_ok() {
        encoded.set_stream(stream_index);
        encoded.rescale_ts(Rational(1, FPS as i32), stream_time_base);
        encoded.write_interleaved(output).expect("packet should mux");
    }
}

fn fill_gradient(video: &mut ffmpeg_next::frame::Video, number: u32) {
    let width = video.plane_width(0);
    let height = video.plane_height(0);
    let stride = video.stride(0);
    let shift = (number % 32) as usize * 4;

    {
        let y = video.data_mut(0);
        for row in 0..height as usize {
            for col in 0..width as usize {
                let value = (row * 255 / height as usize) + shift;
                y[row * stride + col] = value.min(255) as u8;
            }
        }
    }

    for plane in 1..video.planes() {
        video.data_mut(plane).fill(128);
    }
}

fn spawn_runtime(frame_tx: Sender<RenderFrame>) -> EngineRuntime {
    EngineBuilder::new()
        .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
        .with_renderer(Box::new(ProbeRenderer { frame_tx }))
        .with_runtime_config(RuntimeConfig {
            engine_tick_wait: Duration::from_millis(2),
            renderer_idle_wait: Duration::from_millis(2),
            audio_sink_idle_wait: Duration::from_millis(2),
            ..RuntimeConfig::default()
        })
        .build()
        .expect("engine runtime should spawn")
}

fn spawn_abr_runtime(frame_tx: Sender<RenderFrame>) -> EngineRuntime {
    EngineBuilder::new()
        .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
        .with_renderer(Box::new(ProbeRenderer { frame_tx }))
        .with_runtime_config(RuntimeConfig {
            engine_tick_wait: Duration::from_millis(2),
            renderer_idle_wait: Duration::from_millis(2),
            audio_sink_idle_wait: Duration::from_millis(2),
            // Fast policy for the fixture: local-disk throughput dwarfs the
            // ladder, so the supervisor should climb to the top rung within
            // the upscale hold window.
            adaptive_bitrate: AdaptiveBitrateConfig {
                enabled: true,
                sample_interval: Duration::from_millis(100),
                switch_cooldown: Duration::from_millis(200),
                upscale_hold: Duration::from_millis(300),
                ..AdaptiveBitrateConfig::default()
            },
            ..RuntimeConfig::default()
        })
        .build()
        .expect("engine runtime should spawn")
}

/// Collects events until a `SourceInfo` satisfying `predicate` arrives.
fn wait_for_source_info(
    events: &Receiver<PlaybackEvent>,
    timeout: Duration,
    mut predicate: impl FnMut(&MediaInfo) -> bool,
) -> MediaInfo {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let event = events.recv_timeout(remaining.max(Duration::from_millis(1))).expect(
            "SourceInfo should arrive before the deadline",
        );
        if let PlaybackEvent::WorkerError { worker, message } = &event {
            eprintln!("[worker-error] {worker}: {message}");
        }
        if let PlaybackEvent::SourceInfo(info) = &event {
            if predicate(info) {
                return info.clone();
            }
        }
    }
}

fn wait_for_event(
    events: &Receiver<PlaybackEvent>,
    timeout: Duration,
    mut predicate: impl FnMut(&PlaybackEvent) -> bool,
) -> PlaybackEvent {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let event = events
            .recv_timeout(remaining.max(Duration::from_millis(1)))
            .expect("event should arrive before the deadline");
        if predicate(&event) {
            return event;
        }
    }
}

/// Waits for a decoded frame with the expected width, skipping any stale
/// frames still in flight from the previous variant.
fn wait_for_frame(frames: &Receiver<RenderFrame>, width: u32) -> RenderFrame {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let frame = frames
            .recv_timeout(remaining.max(Duration::from_millis(1)))
            .expect("a decoded frame should arrive before the deadline");
        if frame.width == width {
            return frame;
        }
    }
}

#[test]
fn hls_master_exposes_variants_and_switches_quality() {
    let fixture = HlsFixture::generate();
    let (frame_tx, frame_rx) = unbounded();
    let mut runtime = spawn_runtime(frame_tx);
    let events = runtime.subscribe();

    runtime
        .load(MediaSource::new(fixture.master_uri()))
        .expect("master playlist should load");

    let info = wait_for_source_info(&events, Duration::from_secs(10), |info| {
        !info.variants.is_empty()
    });
    assert_eq!(
        info.variants.len(),
        2,
        "master should expose both variants: {:?}",
        info.variants
    );
    assert_eq!(info.variants[0].width, 128);
    assert_eq!(info.variants[0].height, 96);
    assert_eq!(info.variants[1].width, 256);
    assert_eq!(info.variants[1].height, 192);
    if let (Some(low), Some(high)) = (
        info.variants[0].bandwidth_bps,
        info.variants[1].bandwidth_bps,
    ) {
        assert!(low < high, "bandwidth should follow the playlist ladder");
    } else {
        eprintln!("note: this FFmpeg build does not surface variant BANDWIDTH as bit_rate");
    }
    assert_eq!(
        info.active_variant,
        Some(0),
        "startup should select the first variant"
    );
    assert_eq!(
        info.video.expect("selected video").width,
        128,
        "primary video info should reflect the selected variant"
    );

    // Switching to the active variant is a no-op.
    runtime
        .switch_variant(0)
        .expect("switching to the active variant should succeed");

    // Out-of-range switches fail without touching the pipeline.
    assert!(
        runtime.switch_variant(7).is_err(),
        "out-of-range variant index should be rejected"
    );

    // Switch to the high variant while parked at position 0.
    runtime
        .switch_variant(1)
        .expect("switch to the high variant should succeed");
    let switch = wait_for_event(
        &events,
        Duration::from_secs(5),
        |event| matches!(event, PlaybackEvent::VariantSwitched { to: 1, .. }),
    );
    assert!(
        matches!(switch, PlaybackEvent::VariantSwitched { from: Some(0), to: 1 }),
        "unexpected switch event: {switch:?}"
    );
    let reloaded = wait_for_source_info(&events, Duration::from_secs(10), |info| {
        info.active_variant == Some(1)
    });
    assert_eq!(reloaded.video.expect("selected video").width, 256);

    runtime.play().expect("playback should start");
    let frame = wait_for_frame(&frame_rx, 256);
    assert!(
        frame.height == 192,
        "decoded frames should come from the high variant"
    );

    // Switch back down mid-playback; the seek preserves the position.
    let position_before = runtime.position().as_micros();
    runtime
        .switch_variant(0)
        .expect("switch back to the low variant should succeed");
    wait_for_event(
        &events,
        Duration::from_secs(5),
        |event| matches!(event, PlaybackEvent::VariantSwitched { to: 0, .. }),
    );
    // The demuxer probes asynchronously. A fast flush can finish the seek
    // before SourceInfo arrives. Require both events for this switch.
    let mut width = None;
    let mut seeked = false;
    wait_for_event(&events, Duration::from_secs(10), |event| {
        match event {
            PlaybackEvent::SourceInfo(info) if info.active_variant == Some(0) => {
                width = Some(info.video.as_ref().expect("selected video").width);
            }
            PlaybackEvent::Seeked { .. } => seeked = true,
            _ => {}
        }
        width.is_some() && seeked
    });
    assert_eq!(width, Some(128));

    let frame = wait_for_frame(&frame_rx, 128);
    assert!(
        frame.height == 96,
        "decoded frames should come from the low variant after switching back"
    );

    // The position must not reset to zero across the switch: variant
    // playlists share a timeline, so the seek lands near where playback was.
    // Allow a small tolerance for timestamp-floor clamping on MPEG-TS.
    let position_after = runtime.position().as_micros();
    assert!(
        position_after + 2_000_000 >= position_before,
        "position should survive the switch (before {position_before}us, after {position_after}us)"
    );

    runtime
        .shutdown()
        .expect("runtime should shut down cleanly");
}

#[test]
fn switch_variant_requires_a_loaded_adaptive_source() {
    let (frame_tx, _frame_rx) = unbounded();
    let mut runtime = spawn_runtime(frame_tx);

    assert!(
        runtime.switch_variant(0).is_err(),
        "switching without a loaded source should fail"
    );

    runtime
        .shutdown()
        .expect("runtime should shut down cleanly");
}

/// The automatic bitrate supervisor climbs to the top variant when measured
/// throughput covers it (local-disk reads dwarf the fixture ladder), using
/// the same position-preserving switch as the manual API.
#[test]
fn adaptive_bitrate_supervisor_climbs_to_the_top_variant() {
    let fixture = HlsFixture::generate();
    let (frame_tx, frame_rx) = unbounded();
    let mut runtime = spawn_abr_runtime(frame_tx);
    let events = runtime.subscribe();

    runtime
        .load(MediaSource::new(fixture.master_uri()))
        .expect("master playlist should load");

    let info = wait_for_source_info(&events, Duration::from_secs(10), |info| {
        !info.variants.is_empty()
    });
    if info.variants.iter().all(|variant| variant.bandwidth_bps.is_none()) {
        // This FFmpeg build does not surface `BANDWIDTH` as the stream bit
        // rate, so the supervisor has no ladder to reason about. The manual
        // switching test above covers the switching machinery itself.
        eprintln!("skipping ABR test: this FFmpeg build exposes no variant bandwidth");
        runtime
            .shutdown()
            .expect("runtime should shut down cleanly");
        return;
    }
    assert_eq!(info.active_variant, Some(0), "startup selects the first variant");

    runtime.play().expect("playback should start");

    let switch = wait_for_event(
        &events,
        Duration::from_secs(15),
        |event| matches!(event, PlaybackEvent::VariantSwitched { to: 1, .. }),
    );
    assert!(
        matches!(switch, PlaybackEvent::VariantSwitched { from: Some(0), to: 1 }),
        "unexpected switch event: {switch:?}"
    );

    let reloaded = wait_for_source_info(&events, Duration::from_secs(10), |info| {
        info.active_variant == Some(1)
    });
    assert_eq!(
        reloaded.video.expect("selected video").width,
        256,
        "the supervisor should have moved to the high variant"
    );

    // Decoded frames must reflect the new variant.
    let frame = wait_for_frame(&frame_rx, 256);
    assert_eq!(frame.height, 192);

    runtime
        .shutdown()
        .expect("runtime should shut down cleanly");
}
