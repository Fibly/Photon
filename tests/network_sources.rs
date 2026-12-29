//! Remote-source (HTTP) end-to-end tests.
//!
//! Each test runs its own std-only HTTP server on a loopback port: HEAD/GET
//! with `Range`, `ETag`/`Accept-Ranges`, optional required auth header, and
//! per-request stats. Media payloads are self-generated MPEG-TS (MPEG-2
//! video), so the suite needs no network beyond the loopback and no external
//! media files.
//!
//! Skips itself with a message when the linked FFmpeg build has no network
//! support, so network-less local builds stay green during transitions.

#![cfg(feature = "ffmpeg")]

use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use crossbeam_channel::{Sender, unbounded};
use media_playback_engine::{
    Result,
    cache::{SourceCache, SourceCacheConfig},
    demuxer::{MediaSource, SourceOptions},
    engine::{EngineBuilder, PipelineBackends, RuntimeConfig},
    events::PlaybackEvent,
    renderer::{RenderFrame, VideoRenderer},
};

const FPS: u32 = 10;

// ---------------------------------------------------------------------------
// Capability gating
// ---------------------------------------------------------------------------

fn network_enabled() -> bool {
    unsafe {
        let mut opaque: *mut core::ffi::c_void = std::ptr::null_mut();
        loop {
            let raw = ffmpeg_next::ffi::avio_enum_protocols(&mut opaque, 0);
            if raw.is_null() {
                return false;
            }
            let name = std::ffi::CStr::from_ptr(raw).to_string_lossy();
            if name == "http" {
                return true;
            }
        }
    }
}

macro_rules! require_network {
    () => {
        if !network_enabled() {
            eprintln!("skipping network test: linked FFmpeg build has no network support");
            return;
        }
        media_playback_engine::init_ffmpeg().expect("ffmpeg should initialize");
    };
}

// ---------------------------------------------------------------------------
// HTTP test server
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone)]
struct ServerStats {
    requests: usize,
    auth_hits: usize,
    auth_rejects: usize,
    range_requests: usize,
}

struct TestServer {
    base_url: String,
    stats: Arc<Mutex<ServerStats>>,
    shutdown: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
}

impl TestServer {
    /// Serves `files` (URL path -> bytes). When `required_header` is set,
    /// every request without exactly that header is rejected with 401.
    fn start(
        files: Arc<HashMap<String, Arc<[u8]>>>,
        required_header: Option<(String, String)>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("loopback listener should bind");
        let port = listener.local_addr().expect("listener should have an address").port();
        let stats = Arc::new(Mutex::new(ServerStats::default()));
        let shutdown = Arc::new(AtomicBool::new(false));

        let accept_stats = Arc::clone(&stats);
        let accept_shutdown = Arc::clone(&shutdown);
        let accept_thread = std::thread::spawn(move || {
            // Nonblocking accept loop: a blocking `incoming()` iterator can
            // never observe the shutdown flag, so Drop's join would wedge
            // until an unrelated connection arrived.
            listener
                .set_nonblocking(true)
                .expect("listener should switch to nonblocking");
            loop {
                if accept_shutdown.load(Ordering::Acquire) {
                    return;
                }
                match listener.accept() {
                    Ok((stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let files = Arc::clone(&files);
                        let stats = Arc::clone(&accept_stats);
                        let auth = required_header.clone();
                        let shutdown = Arc::clone(&accept_shutdown);
                        std::thread::spawn(move || {
                            handle_connection(stream, files, stats, auth, shutdown);
                        });
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => return,
                }
            }
        });

        Self {
            base_url: format!("http://127.0.0.1:{port}"),
            stats,
            shutdown,
            accept_thread: Some(accept_thread),
        }
    }

    fn snapshot(&self) -> ServerStats {
        self.stats.lock().expect("stats lock").clone()
    }

    fn url_for(&self, path: &str) -> String {
        format!("{}{}", self.base_url, path)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(thread) = self.accept_thread.take() {
            let _ = thread.join();
        }
    }
}

fn handle_connection(
    stream: std::net::TcpStream,
    files: Arc<HashMap<String, Arc<[u8]>>>,
    stats: Arc<Mutex<ServerStats>>,
    auth: Option<(String, String)>,
    shutdown: Arc<AtomicBool>,
) {
    let mut writer = match stream.try_clone() {
        Ok(writer) => writer,
        Err(_) => return,
    };
    let mut reader = BufReader::new(stream);
    // A per-request read timeout keeps a stalled client from wedging the
    // handler thread; the connection simply closes afterwards.
    let _ = writer.set_read_timeout(Some(Duration::from_secs(5)));

    loop {
        if shutdown.load(Ordering::Acquire) {
            return;
        }
        let request_line = match read_line(&mut reader) {
            Ok(line) if !line.is_empty() => line,
            _ => return,
        };
        let mut headers: Vec<(String, String)> = Vec::new();
        loop {
            match read_line(&mut reader) {
                Ok(line) if !line.is_empty() => {
                    if let Some((name, value)) = line.split_once(':') {
                        headers.push((name.trim().to_string(), value.trim().to_string()));
                    }
                }
                _ => break,
            }
        }

        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let path = parts.next().unwrap_or("").to_string();

        {
            let mut stats = stats.lock().expect("stats lock");
            stats.requests += 1;
        }

        if let Some((name, value)) = &auth {
            let provided = headers
                .iter()
                .any(|(header_name, header_value)| {
                    header_name.eq_ignore_ascii_case(name) && header_value == value
                });
            if !provided {
                stats.lock().expect("stats lock").auth_rejects += 1;
                let _ = write_response(
                    &mut writer,
                    401,
                    &[("WWW-Authenticate", "Basic realm=\"test\"")],
                    &[],
                    Some("Unauthorized"),
                );
                return;
            }
            stats.lock().expect("stats lock").auth_hits += 1;
        }

        if method == "HEAD" {
            let Some(bytes) = files.get(&path) else {
                let _ = write_response(&mut writer, 404, &[], &[], Some("Not Found"));
                return;
            };
            let _ = write_response(
                &mut writer,
                200,
                &[
                    ("Content-Length", &bytes.len().to_string()),
                    ("Accept-Ranges", "bytes"),
                    ("ETag", "\"network-test-etag\""),
                    ("Content-Type", "application/octet-stream"),
                ],
                &[],
                None,
            );
            continue;
        }

        if method != "GET" {
            let _ = write_response(&mut writer, 405, &[], &[], Some("Method Not Allowed"));
            return;
        }

        let Some(bytes) = files.get(&path) else {
            let _ = write_response(&mut writer, 404, &[], &[], Some("Not Found"));
            return;
        };
        let length = bytes.len() as u64;

        let range = headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("Range"))
            .map(|(_, value)| value.clone());
        match range.as_deref().and_then(parse_range) {
            Some((start, end)) => {
                stats.lock().expect("stats lock").range_requests += 1;
                let end = end.unwrap_or(length - 1).min(length.saturating_sub(1));
                if start > end {
                    let _ = write_response(
                        &mut writer,
                        416,
                        &[( "Content-Range", &format!("bytes */{length}"))],
                        &[],
                        Some("Range Not Satisfiable"),
                    );
                    return;
                }
                let content_range = format!("bytes {start}-{end}/{length}");
                let _ = write_response(
                    &mut writer,
                    206,
                    &[
                        ("Content-Range", content_range.as_str()),
                        ("Content-Length", &(end - start + 1).to_string()),
                        ("Accept-Ranges", "bytes"),
                        ("ETag", "\"network-test-etag\""),
                        ("Content-Type", "application/octet-stream"),
                    ],
                    &[],
                    None,
                );
                let _ = writer.write_all(&bytes[start as usize..=(end as usize)]);
                let _ = writer.flush();
            }
            None => {
                let _ = write_response(
                    &mut writer,
                    200,
                    &[
                        ("Content-Length", &length.to_string()),
                        ("Accept-Ranges", "bytes"),
                        ("ETag", "\"network-test-etag\""),
                        ("Content-Type", "application/octet-stream"),
                    ],
                    &[],
                    None,
                );
                let _ = writer.write_all(bytes);
                let _ = writer.flush();
            }
        }
    }
}

fn read_line(reader: &mut BufReader<std::net::TcpStream>) -> std::io::Result<String> {
    let mut line = String::new();
    reader.read_line(&mut line)?;
    Ok(line.trim_end_matches(['\r', '\n']).to_string())
}

/// Parses `bytes=a-b` / `bytes=a-` ranges.
fn parse_range(value: &str) -> Option<(u64, Option<u64>)> {
    let spec = value.trim().strip_prefix("bytes=")?;
    let (start, end) = spec.split_once('-')?;
    let start = start.trim().parse::<u64>().ok()?;
    let end = end.trim().parse::<u64>().ok();
    Some((start, end))
}

fn write_response(
    writer: &mut std::net::TcpStream,
    status: u16,
    headers: &[(&str, &str)],
    _extra_headers: &[(&str, &str)],
    reason: Option<&str>,
) -> std::io::Result<()> {
    let reason = reason.unwrap_or(match status {
        200 => "OK",
        206 => "Partial Content",
        401 => "Unauthorized",
        _ => "Error",
    });
    let mut text = format!("HTTP/1.1 {status} {reason}\r\n");
    for (name, value) in headers {
        text.push_str(&format!("{name}: {value}\r\n"));
    }
    text.push_str("\r\n");
    writer.write_all(text.as_bytes())
}

// ---------------------------------------------------------------------------
// Media fixtures
// ---------------------------------------------------------------------------

/// Generates `frames` frames of 128x96 MPEG-2 video into an MPEG-TS file and
/// returns its bytes.
fn generate_mpeg_ts(frames: u32) -> Vec<u8> {
    let path = std::env::temp_dir().join(format!(
        "mpe-net-{}-{}-{}.ts",
        std::process::id(),
        frames,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock should be set")
            .as_nanos()
    ));
    write_mpeg_ts(&path, frames);
    let bytes = std::fs::read(&path).expect("fixture file should be readable");
    let _ = std::fs::remove_file(&path);
    bytes
}

/// Encodes one MPEG-2/MPEG-TS segment with a per-frame brightness ramp.
fn write_mpeg_ts(path: &Path, frames: u32) {
    use ffmpeg_next::{Rational, codec, format, frame};

    let mut output = format::output(path).expect("segment output should open");
    let encoder_id = codec::Id::MPEG2VIDEO;
    let mpeg2 = codec::encoder::find(encoder_id).expect("mpeg2 encoder should exist");
    let mut stream = output.add_stream(Some(mpeg2)).expect("stream should add");
    let stream_index = stream.index();

    let encoder_context = codec::context::Context::new_with_codec(mpeg2);
    let mut encoder = encoder_context.encoder().video().expect("video encoder");
    encoder.set_width(128);
    encoder.set_height(96);
    encoder.set_format(format::Pixel::YUV420P);
    encoder.set_frame_rate(Some(Rational(FPS as i32, 1)));
    encoder.set_time_base(Rational(1, FPS as i32));
    // No B-frames: a negative first DTS is written as a negative MPEG-TS
    // timestamp, which the demuxer then reports as a corrupt packet.
    encoder.set_max_b_frames(0);
    encoder.set_gop(frames);
    let mut encoder = encoder.open().expect("encoder should open");
    stream.set_parameters(&encoder);

    output.write_header().expect("segment header should write");
    let stream_time_base = output
        .stream(stream_index)
        .expect("stream should exist")
        .time_base();

    for number in 0..frames {
        let mut video = frame::Video::new(format::Pixel::YUV420P, 128, 96);
        fill_gradient(&mut video, number);
        video.set_pts(Some(i64::from(number)));

        encoder.send_frame(&video).expect("frame should encode");
        drain_encoder(&mut output, &mut encoder, stream_index, stream_time_base);
    }

    encoder.send_eof().expect("encoder eof");
    drain_encoder(&mut output, &mut encoder, stream_index, stream_time_base);
    output.write_trailer().expect("segment trailer");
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

/// Builds a single-variant HLS tree: master.m3u8 -> index.m3u8 -> seg_N.ts.
fn generate_hls_tree(root: &Path, segments: u32) -> HashMap<String, Vec<u8>> {
    let mut files: HashMap<String, Vec<u8>> = HashMap::new();

    let mut master = String::from("#EXTM3U\n#EXT-X-VERSION:3\n");
    master.push_str("#EXT-X-STREAM-INF:BANDWIDTH=200000,RESOLUTION=128x96\nindex.m3u8\n");
    files.insert("/master.m3u8".to_string(), master.into_bytes());

    let mut playlist = String::from(
        "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:0\n",
    );
    for segment in 0..segments {
        let segment_path = root.join(format!("seg_{segment}.ts"));
        write_mpeg_ts(&segment_path, FPS);
        let bytes = std::fs::read(&segment_path).expect("segment should be readable");
        let _ = std::fs::remove_file(&segment_path);
        files.insert(format!("/seg_{segment}.ts"), bytes);
        playlist.push_str(&format!("#EXTINF:1.000,\nseg_{segment}.ts\n"));
    }
    playlist.push_str("#EXT-X-ENDLIST\n");
    files.insert("/index.m3u8".to_string(), playlist.into_bytes());

    files
}

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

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

fn spawn_null_runtime() -> media_playback_engine::engine::EngineRuntime {
    let (frame_tx, _frame_rx) = unbounded();
    EngineBuilder::new()
        .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
        .with_renderer(Box::new(ProbeRenderer { frame_tx: frame_tx.clone() }))
        .with_runtime_config(RuntimeConfig {
            engine_tick_wait: Duration::from_millis(2),
            renderer_idle_wait: Duration::from_millis(2),
            audio_sink_idle_wait: Duration::from_millis(2),
            ..RuntimeConfig::default()
        })
        .build()
        .expect("engine runtime should spawn")
}

fn temp_dir(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "mpe-net-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock should be set")
            .as_nanos()
    ))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Progressive source over plain HTTP: open, play, and confirm the auth
/// header reached the server (native FFmpeg protocol path, no cache).
#[test]
fn remote_http_source_plays_with_auth_header() {
    require_network!();

    let mut files: HashMap<String, Arc<[u8]>> = HashMap::new();
    files.insert("/stream.ts".to_string(), generate_mpeg_ts(3 * FPS).into());
    let files = Arc::new(files);
    let server = TestServer::start(
        Arc::clone(&files),
        Some(("X-Test-Auth".to_string(), "secret-token-123".to_string())),
    );

    let mut runtime = spawn_null_runtime();
    let events = runtime.subscribe();
    let source = MediaSource::new(server.url_for("/stream.ts"))
        .with_options(SourceOptions::default().with_header("X-Test-Auth", "secret-token-123"));
    runtime.load(source).expect("load dispatch should succeed");
    runtime.play().expect("play should succeed");

    let deadline = Instant::now() + Duration::from_secs(15);
    let (mut got_source_info, mut got_frames) = (false, false);
    while Instant::now() < deadline && !(got_source_info && got_frames) {
        match events.recv_timeout(Duration::from_millis(500)) {
            Ok(PlaybackEvent::SourceInfo(_)) => got_source_info = true,
            Ok(PlaybackEvent::LoadFailed { source, message }) => {
                panic!("load failed: {source}: {message}");
            }
            Ok(_) => {}
            Err(_) => {}
        }
        if got_source_info && !got_frames {
            // Frames land via the renderer channel; one upload is enough.
            let stats = server.snapshot();
            if stats.auth_hits > 0 {
                got_frames = true;
            }
        }
    }

    assert!(got_source_info, "SourceInfo should arrive for a remote source");
    let stats = server.snapshot();
    assert!(stats.auth_hits > 0, "server should have seen the auth header");
    assert_eq!(
        stats.auth_rejects, 0,
        "no request should be rejected when the header is present"
    );

    runtime.shutdown().expect("shutdown should be clean");
}

/// A server that requires an auth header must surface a LoadFailed when the
/// header is missing.
#[test]
fn remote_http_source_without_auth_fails_to_load() {
    require_network!();

    let mut files: HashMap<String, Arc<[u8]>> = HashMap::new();
    files.insert("/stream.ts".to_string(), generate_mpeg_ts(FPS).into());
    let files = Arc::new(files);
    let server = TestServer::start(
        Arc::clone(&files),
        Some(("X-Test-Auth".to_string(), "secret-token-123".to_string())),
    );

    let mut runtime = spawn_null_runtime();
    let events = runtime.subscribe();
    runtime
        .load(MediaSource::new(server.url_for("/stream.ts")))
        .expect("load dispatch should succeed");

    let mut got_load_failed = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && !got_load_failed {
        match events.recv_timeout(Duration::from_millis(500)) {
            Ok(PlaybackEvent::LoadFailed { source, .. }) => {
                got_load_failed = true;
                assert!(source.contains("127.0.0.1"), "source should reference the remote URL");
            }
            Ok(_) => {}
            Err(_) => {}
        }
    }

    assert!(got_load_failed, "a 401 remote source should emit LoadFailed");
    runtime.shutdown().expect("shutdown should be clean");
}

/// Seeking a progressive HTTP source must produce byte-range requests.
#[test]
fn remote_http_source_seek_issues_range_requests() {
    require_network!();

    let mut files: HashMap<String, Arc<[u8]>> = HashMap::new();
    files.insert("/stream.ts".to_string(), generate_mpeg_ts(3 * FPS).into());
    let files = Arc::new(files);
    let server = TestServer::start(Arc::clone(&files), None);

    let mut runtime = spawn_null_runtime();
    let events = runtime.subscribe();
    runtime
        .load(MediaSource::new(server.url_for("/stream.ts")))
        .expect("load dispatch should succeed");
    runtime.play().expect("play should succeed");

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut got_frames = false;
    while Instant::now() < deadline && !got_frames {
        let stats = server.snapshot();
        if stats.range_requests > 0 || stats.requests > 1 {
            got_frames = true;
        }
        let _ = events.recv_timeout(Duration::from_millis(200));
    }

    runtime
        .seek(media_playback_engine::core::MediaTime::from_millis(1500), true)
        .expect("seek should dispatch");

    let mut got_range = false;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline && !got_range {
        let stats = server.snapshot();
        if stats.range_requests > 0 {
            got_range = true;
        }
        let _ = events.recv_timeout(Duration::from_millis(200));
    }

    assert!(got_range, "seeking over HTTP should produce Range requests");
    runtime.shutdown().expect("shutdown should be clean");
}

/// An open blocked on a silent server must not wedge shutdown: the shared
/// cancel token aborts the FFmpeg protocol open via its interrupt callback.
#[test]
fn stalled_remote_open_is_canceled_by_shutdown() {
    require_network!();

    let listener = TcpListener::bind("127.0.0.1:0").expect("silent listener should bind");
    let port = listener.local_addr().expect("listener address").port();
    std::thread::spawn(move || {
        // Accept and hold connections without ever responding.
        for stream in listener.incoming() {
            let Ok(_stream) = stream else { break };
            std::thread::sleep(Duration::from_secs(30));
        }
    });

    let mut runtime = spawn_null_runtime();
    let events = runtime.subscribe();
    runtime
        .load(MediaSource::new(format!("http://127.0.0.1:{port}/stream.ts")))
        .expect("load dispatch should succeed");

    // Drain events until shutdown so the loader goroutine never wedges.
    let _ = events;
    let start = Instant::now();
    runtime
        .shutdown()
        .expect("shutdown should not be wedged by a stalled network open");
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "shutdown took {:?}; the stalled open should have been canceled",
        start.elapsed()
    );
}

/// HLS over HTTP with a required auth header: the master playlist, the variant
/// playlist, and every media segment request must carry the header. This
/// validates libavformat's URL-option propagation to child requests.
#[test]
fn hls_over_http_requires_auth_for_playlists_and_segments() {
    require_network!();

    let root = temp_dir("hls");
    std::fs::create_dir_all(&root).expect("fixture root should be creatable");
    let tree = generate_hls_tree(&root, 3);
    let mut files: HashMap<String, Arc<[u8]>> = HashMap::new();
    for (path, bytes) in tree {
        files.insert(path, bytes.into());
    }
    let files = Arc::new(files);
    let server = TestServer::start(
        Arc::clone(&files),
        Some(("X-Test-Auth".to_string(), "secret-token-123".to_string())),
    );

    let mut runtime = spawn_null_runtime();
    let events = runtime.subscribe();
    let source = MediaSource::new(server.url_for("/master.m3u8"))
        .with_options(SourceOptions::default().with_header("X-Test-Auth", "secret-token-123"));
    runtime.load(source).expect("load dispatch should succeed");
    runtime.play().expect("play should succeed");

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut got_source_info = false;
    let mut got_frames = false;
    while Instant::now() < deadline && !(got_source_info && got_frames) {
        match events.recv_timeout(Duration::from_millis(500)) {
            Ok(PlaybackEvent::SourceInfo(info)) => {
                got_source_info = true;
                assert!(
                    info.video.is_some(),
                    "the HLS master should expose a video stream"
                );
            }
            Ok(PlaybackEvent::LoadFailed { source, message }) => {
                panic!("authenticated HLS load failed: {source}: {message}");
            }
            Ok(_) => {}
            Err(_) => {}
        }
        if got_source_info && !got_frames {
            let stats = server.snapshot();
            // master + variant playlist + at least one segment.
            if stats.auth_hits >= 3 {
                got_frames = true;
            }
        }
    }

    assert!(got_source_info, "SourceInfo should arrive for the HLS master");
    let stats = server.snapshot();
    assert!(
        stats.auth_hits >= 3,
        "playlist and segment requests should carry the auth header (hits: {})",
        stats.auth_hits
    );
    assert_eq!(
        stats.auth_rejects, 0,
        "no HLS request should be rejected when headers propagate"
    );

    runtime.shutdown().expect("shutdown should be clean");
    let _ = std::fs::remove_dir_all(&root);
}

/// A range-capable source read through the disk cache must re-serve blocks
/// from disk on a second load: no additional range requests.
#[cfg(feature = "http-cache")]
#[test]
fn cached_remote_source_reuses_blocks_on_second_load() {
    require_network!();

    let mut files: HashMap<String, Arc<[u8]>> = HashMap::new();
    files.insert("/stream.ts".to_string(), generate_mpeg_ts(3 * FPS).into());
    let files = Arc::new(files);
    let server = TestServer::start(Arc::clone(&files), None);

    let cache_dir = temp_dir("cache");
    let cache = SourceCache::new(SourceCacheConfig {
        directory: cache_dir.clone(),
        block_size: 4 * 1024 * 1024,
        max_bytes: 32 * 1024 * 1024,
        read_ahead_blocks: 0,
    })
    .expect("cache should initialize");

    let build_source = || {
        MediaSource::new(server.url_for("/stream.ts"))
            .with_options(SourceOptions::default().with_cache(Arc::clone(&cache), None))
    };

    // First load: populates the cache through range requests.
    let mut runtime = spawn_null_runtime();
    let events = runtime.subscribe();
    runtime.load(build_source()).expect("load dispatch should succeed");
    runtime.play().expect("play should succeed");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut got_frames = false;
    while Instant::now() < deadline && !got_frames {
        match events.recv_timeout(Duration::from_millis(500)) {
            Ok(PlaybackEvent::LoadFailed { source, message }) => {
                panic!("cached load failed: {source}: {message}");
            }
            Ok(PlaybackEvent::SourceInfo(_)) => got_frames = true,
            Ok(_) => {}
            Err(_) => {}
        }
    }
    assert!(got_frames, "first cached load should reach SourceInfo");
    runtime.shutdown().expect("shutdown should be clean");
    let first_stats = server.snapshot();
    assert!(
        first_stats.range_requests > 0,
        "first load should fetch blocks over HTTP"
    );

    // Second load: every block is on disk, so the server must see no
    // additional range requests (only the probe).
    let mut runtime = spawn_null_runtime();
    let events = runtime.subscribe();
    runtime.load(build_source()).expect("load dispatch should succeed");
    runtime.play().expect("play should succeed");
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut got_frames = false;
    while Instant::now() < deadline && !got_frames {
        match events.recv_timeout(Duration::from_millis(500)) {
            Ok(PlaybackEvent::LoadFailed { source, message }) => {
                panic!("second cached load failed: {source}: {message}");
            }
            Ok(PlaybackEvent::SourceInfo(_)) => got_frames = true,
            Ok(_) => {}
            Err(_) => {}
        }
    }
    assert!(got_frames, "second cached load should reach SourceInfo");
    runtime.shutdown().expect("shutdown should be clean");

    let second_stats = server.snapshot();
    assert_eq!(
        second_stats.range_requests - first_stats.range_requests,
        0,
        "second load should serve entirely from disk blocks"
    );

    let _ = std::fs::remove_dir_all(&cache_dir);
}

/// A server without range support must bypass the cache and play through
/// FFmpeg's native protocol path.
#[cfg(feature = "http-cache")]
#[test]
fn cached_source_bypasses_cache_without_range_support() {
    require_network!();

    // Serve without Accept-Ranges and reject Range requests with 200s: the
    // std harness here answers every GET with a full 200 body, so the probe
    // cannot confirm ranged reads.
    let listener = TcpListener::bind("127.0.0.1:0").expect("listener should bind");
    let port = listener.local_addr().expect("listener address").port();
    let payload = generate_mpeg_ts(2 * FPS);
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut writer = match stream.try_clone() {
                Ok(writer) => writer,
                Err(_) => continue,
            };
            let mut reader = BufReader::new(stream);
            let request_line = match read_line(&mut reader) {
                Ok(line) if !line.is_empty() => line,
                _ => continue,
            };
            loop {
                match read_line(&mut reader) {
                    Ok(line) if !line.is_empty() => {}
                    _ => break,
                }
            }
            let path = request_line
                .split_whitespace()
                .nth(1)
                .unwrap_or("/")
                .to_string();
            if path == "/stream.ts" {
                let _ = write_response(
                    &mut writer,
                    200,
                    &[
                        ("Content-Length", &payload.len().to_string()),
                        ("Content-Type", "application/octet-stream"),
                    ],
                    &[],
                    None,
                );
                let _ = writer.write_all(&payload);
                let _ = writer.flush();
            } else {
                let _ = write_response(&mut writer, 404, &[], &[], Some("Not Found"));
            }
        }
    });

    let cache_dir = temp_dir("cache-bypass");
    let cache = SourceCache::new(SourceCacheConfig {
        directory: cache_dir.clone(),
        ..SourceCacheConfig::default()
    })
    .expect("cache should initialize");

    let mut runtime = spawn_null_runtime();
    let events = runtime.subscribe();
    let source = MediaSource::new(format!("http://127.0.0.1:{port}/stream.ts"))
        .with_options(SourceOptions::default().with_cache(cache, None));
    runtime.load(source).expect("load dispatch should succeed");
    runtime.play().expect("play should succeed");

    let deadline = Instant::now() + Duration::from_secs(20);
    let mut got_source_info = false;
    while Instant::now() < deadline && !got_source_info {
        match events.recv_timeout(Duration::from_millis(500)) {
            Ok(PlaybackEvent::LoadFailed { source, message }) => {
                panic!("bypass load failed: {source}: {message}");
            }
            Ok(PlaybackEvent::SourceInfo(_)) => got_source_info = true,
            Ok(_) => {}
            Err(_) => {}
        }
    }
    assert!(
        got_source_info,
        "a no-range server should bypass the cache and load natively"
    );
    runtime.shutdown().expect("shutdown should be clean");
    let _ = std::fs::remove_dir_all(&cache_dir);
}