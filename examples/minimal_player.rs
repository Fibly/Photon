//! Minimal windowed video player built entirely from the library API.
//!
//! ```powershell
//! cargo run --release --features "ffmpeg audio vulkan" --example minimal_player -- <media-file>
//! ```

#[cfg(all(feature = "ffmpeg", feature = "audio", feature = "vulkan"))]
fn main() -> anyhow::Result<()> {
    let mut args = std::env::args();
    let _binary = args.next();
    let Some(source) = args.next() else {
        eprintln!("usage: minimal_player <media-path-or-uri>");
        std::process::exit(2);
    };

    media_playback_engine::player::run_windowed(media_playback_engine::demuxer::MediaSource::new(
        source,
    ))
}

#[cfg(not(all(feature = "ffmpeg", feature = "audio", feature = "vulkan")))]
fn main() {
    eprintln!("build with --features \"ffmpeg audio vulkan\" to enable the windowed player");
}
