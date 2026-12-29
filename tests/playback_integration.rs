#![cfg(feature = "ffmpeg")]

use std::time::Duration;

use crossbeam_channel::{Sender, unbounded};
use media_playback_engine::{
    Result,
    decoder::VideoPlanes,
    demuxer::MediaSource,
    engine::{EngineBuilder, PipelineBackends, RuntimeConfig},
    events::PlaybackEvent,
    renderer::{NullRenderer, RenderFrame, VideoRenderer},
};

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

#[test]
fn ffmpeg_playback_delivers_decoded_frames() {
    let Ok(media_path) = std::env::var("MEDIA_PLAYBACK_TEST_MEDIA") else {
        eprintln!(
            "skipping ffmpeg_playback_delivers_decoded_frames: \
             set MEDIA_PLAYBACK_TEST_MEDIA to a real media file to run it"
        );
        return;
    };

    let (frame_tx, frame_rx) = unbounded();

    let mut runtime = EngineBuilder::new()
        .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
        .with_renderer(Box::new(ProbeRenderer { frame_tx }))
        .with_runtime_config(RuntimeConfig {
            engine_tick_wait: Duration::from_millis(2),
            renderer_idle_wait: Duration::from_millis(2),
            audio_sink_idle_wait: Duration::from_millis(2),
            ..RuntimeConfig::default()
        })
        .build()
        .expect("engine runtime should spawn");

    runtime
        .load(MediaSource::new(media_path))
        .expect("media should load");
    runtime.play().expect("playback should start");

    let frame = frame_rx
        .recv_timeout(Duration::from_secs(10))
        .expect("a decoded video frame should reach the renderer");

    assert!(frame.width > 0, "frame width should be non-zero");
    assert!(frame.height > 0, "frame height should be non-zero");

    match &frame.planes {
        VideoPlanes::Yuv420p { y, u, v } => {
            assert!(!y.bytes.is_empty(), "Y plane should not be empty");
            assert!(!u.bytes.is_empty(), "U plane should not be empty");
            assert!(!v.bytes.is_empty(), "V plane should not be empty");
        }
        VideoPlanes::Nv12 { y, uv } => {
            assert!(!y.bytes.is_empty(), "Y plane should not be empty");
            assert!(!uv.bytes.is_empty(), "UV plane should not be empty");
        }
    }

    runtime
        .shutdown()
        .expect("runtime should shut down cleanly");
}

#[test]
fn ffmpeg_reports_source_stream_rates() {
    let Ok(media_path) = std::env::var("MEDIA_PLAYBACK_TEST_MEDIA") else {
        eprintln!(
            "skipping ffmpeg_reports_source_stream_rates: \
             set MEDIA_PLAYBACK_TEST_MEDIA to a real media file to run it"
        );
        return;
    };

    media_playback_engine::init_ffmpeg().expect("ffmpeg should initialize");

    let input = ffmpeg_next::format::input(&media_path).expect("media should open");
    let duration_secs = input.duration() as f64 / 1_000_000.0;
    println!("duration: {duration_secs:.3}s");
    for (index, stream) in input.streams().enumerate() {
        let rate = stream.rate();
        let avg = stream.avg_frame_rate();
        println!(
            "stream {index}: medium={:?} r_frame_rate={}/{} avg_frame_rate={}/{}",
            stream.parameters().medium(),
            rate.numerator(),
            rate.denominator(),
            avg.numerator(),
            avg.denominator(),
        );
    }
}

#[test]
fn ffmpeg_playback_emits_lifecycle_events() {
    let Ok(media_path) = std::env::var("MEDIA_PLAYBACK_TEST_MEDIA") else {
        eprintln!(
            "skipping ffmpeg_playback_emits_lifecycle_events: \
             set MEDIA_PLAYBACK_TEST_MEDIA to a real media file to run it"
        );
        return;
    };

    let (frame_tx, _frame_rx) = unbounded();
    let mut runtime = EngineBuilder::new()
        .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
        .with_renderer(Box::new(ProbeRenderer { frame_tx }))
        .build()
        .expect("engine runtime should spawn");

    let events = runtime.subscribe();

    runtime
        .load(MediaSource::new(media_path))
        .expect("load should succeed");
    runtime.play().expect("play should succeed");

    // Skip ahead so the source finishes quickly on the wall clock.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let (mut got_source_info, mut got_ended, mut got_state_change) = (false, false, false);

    while std::time::Instant::now() < deadline && !(got_source_info && got_ended) {
        match events.recv_timeout(Duration::from_secs(1)) {
            Ok(PlaybackEvent::SourceInfo(info)) => {
                got_source_info = true;
                let video = info.video.expect("sample media should have a video stream");
                assert!(video.width > 0 && video.height > 0);
            }
            Ok(PlaybackEvent::StateChanged { .. }) => got_state_change = true,
            Ok(PlaybackEvent::Ended) => got_ended = true,
            Ok(_) => {}
            Err(_) => {}
        }
    }

    assert!(got_source_info, "SourceInfo should arrive after load");
    assert!(got_state_change, "StateChanged should arrive on play");
    assert!(got_ended, "Ended should arrive when the demuxer hits EOF");

    // Metadata getter mirrors the probed info.
    assert!(runtime.media_info().is_some());
    assert!(runtime.position().as_micros() >= 0);

    runtime.shutdown().expect("shutdown should be clean");
}

#[test]
fn ffmpeg_load_failure_emits_load_failed_event() {
    let mut runtime = EngineBuilder::new()
        .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
        .with_renderer(Box::new(NullRenderer))
        .build()
        .expect("engine runtime should spawn");

    let events = runtime.subscribe();
    runtime
        .load(MediaSource::new("this-file-does-not-exist-abcxyz.mp4"))
        .expect("load dispatch should succeed even for bad sources");

    let mut got_load_failed = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline && !got_load_failed {
        match events.recv_timeout(Duration::from_millis(500)) {
            Ok(PlaybackEvent::LoadFailed { source, message }) => {
                got_load_failed = true;
                assert!(message.contains("failed to open media source"), "{message}");
                assert!(source.contains("this-file-does-not-exist-abcxyz.mp4"));
            }
            Ok(_) => {}
            Err(_) => {}
        }
    }

    assert!(
        got_load_failed,
        "LoadFailed should be emitted for bad sources"
    );

    // The runtime must survive the failure.
    runtime
        .shutdown()
        .expect("shutdown after load failure should be clean");
}

#[test]
fn subtitle_cues_decode_from_srt() {
    let dir = std::env::temp_dir().join("mpe_srt_test");
    std::fs::create_dir_all(&dir).expect("temp dir should be creatable");
    let path = dir.join("sample.srt");
    std::fs::write(
        &path,
        "1\n00:00:00,000 --> 00:00:01,000\nHello cue one\n\n\
         2\n00:00:01,500 --> 00:00:02,500\nSecond cue line\n",
    )
    .expect("srt fixture should write");

    let mut runtime = EngineBuilder::new()
        .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
        .with_renderer(Box::new(NullRenderer))
        .build()
        .expect("engine runtime should spawn");

    let events = runtime.subscribe();
    runtime
        .load(MediaSource::new(path.to_string_lossy().into_owned()))
        .expect("srt source should load");
    runtime.play().expect("play should succeed");

    let mut cues = Vec::new();
    let mut got_ended = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline && !(cues.len() >= 2 && got_ended) {
        match events.recv_timeout(Duration::from_millis(500)) {
            Ok(PlaybackEvent::SubtitleCue(cue)) => cues.push(cue),
            Ok(PlaybackEvent::Ended) => got_ended = true,
            Ok(_) => {}
            Err(_) => {}
        }
    }

    assert!(
        cues.len() >= 2,
        "expected at least 2 subtitle cues, got {cues:?}"
    );
    assert!(cues[0].text.contains("Hello cue one"), "{:?}", cues[0].text);
    assert!(
        cues.iter().any(|cue| cue.text.contains("Second cue line")),
        "second cue missing: {cues:?}"
    );

    // Exact cue windows in microseconds (SRT fixture is in milliseconds).
    let first = cues
        .iter()
        .find(|cue| cue.text.contains("Hello cue one"))
        .expect("first cue");
    assert_eq!(first.start_micros, 0, "{first:?}");
    assert_eq!(first.end_micros, 1_000_000, "{first:?}");
    let second = cues
        .iter()
        .find(|cue| cue.text.contains("Second cue line"))
        .expect("second cue");
    assert_eq!(second.start_micros, 1_500_000, "{second:?}");
    assert_eq!(second.end_micros, 2_500_000, "{second:?}");

    assert!(
        cues.iter().all(|cue| cue.end_micros >= cue.start_micros),
        "cue windows must be ordered: {cues:?}"
    );
    assert!(got_ended, "subtitle-only source should reach EOF");

    runtime.shutdown().expect("shutdown should be clean");
}

#[test]
fn audio_only_playback_reaches_end() {
    // Synthesize a 1s PCM16 mono WAV (48kHz) - no fixture needed.
    let dir = std::env::temp_dir().join("mpe_wav_test");
    std::fs::create_dir_all(&dir).expect("temp dir should be creatable");
    let path = dir.join("tone.wav");

    let (sample_rate, seconds, channels, bits) = (48_000_u32, 1_u32, 1_u16, 16_u16);
    let data_len = sample_rate * seconds * u32::from(channels) * 2;
    let mut wav = Vec::new();
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&(36 + data_len).to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16_u32.to_le_bytes());
    wav.extend_from_slice(&1_u16.to_le_bytes());
    wav.extend_from_slice(&channels.to_le_bytes());
    wav.extend_from_slice(&sample_rate.to_le_bytes());
    wav.extend_from_slice(&(sample_rate * u32::from(channels) * 2).to_le_bytes());
    wav.extend_from_slice(&(channels * bits / 8).to_le_bytes());
    wav.extend_from_slice(&bits.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_len.to_le_bytes());
    for _ in 0..(data_len / 2) {
        wav.extend_from_slice(&[0_u8, 0_u8]);
    }
    std::fs::write(&path, &wav).expect("wav fixture should write");

    let mut runtime = EngineBuilder::new()
        .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
        .with_renderer(Box::new(NullRenderer))
        .build()
        .expect("engine runtime should spawn");

    let events = runtime.subscribe();
    runtime
        .load(MediaSource::new(path.to_string_lossy().into_owned()))
        .expect("wav source should load");
    runtime.play().expect("play should succeed");

    let (mut got_source_info, mut got_ended) = (false, false);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while std::time::Instant::now() < deadline && !(got_source_info && got_ended) {
        match events.recv_timeout(std::time::Duration::from_millis(200)) {
            Ok(PlaybackEvent::SourceInfo(info)) => {
                got_source_info = true;
                assert!(
                    info.video.is_none(),
                    "audio-only source should have no video stream"
                );
                let audio = info.audio.expect("audio stream should be probed");
                assert_eq!(audio.sample_rate, 48_000);
                assert_eq!(audio.channels, 1);
                assert_eq!(info.duration_micros, Some(1_000_000));
            }
            Ok(PlaybackEvent::Ended) => got_ended = true,
            Ok(_) => {}
            Err(_) => {}
        }
    }

    assert!(got_source_info, "SourceInfo should arrive after load");
    assert!(got_ended, "audio-only source should reach EOF");
    assert!(
        runtime.position().as_micros() > 0,
        "position should advance past load"
    );

    runtime.shutdown().expect("shutdown should be clean");
}
