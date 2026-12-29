#![cfg(feature = "ffmpeg")]

//! Minimal probe of `avformat_seek_file` behavior through ffmpeg-next:
//! open, read to ~2s, seek back to 0, and print the next packets' pts/dts.

use ffmpeg_next as ffmpeg;

fn pts_of(packet: &ffmpeg::packet::Packet, tb: ffmpeg::Rational) -> (Option<i64>, Option<f64>) {
    let ticks = packet.pts();
    let secs = ticks.map(|t| t as f64 * f64::from(tb));
    (ticks, secs)
}

fn dts_of(packet: &ffmpeg::packet::Packet, tb: ffmpeg::Rational) -> (Option<i64>, Option<f64>) {
    let ticks = packet.dts();
    let secs = ticks.map(|t| t as f64 * f64::from(tb));
    (ticks, secs)
}

#[test]
fn probe_seek_to_zero() {
    let Ok(media_path) = std::env::var("MEDIA_PLAYBACK_TEST_MEDIA") else {
        eprintln!("skipping probe_seek_to_zero: set MEDIA_PLAYBACK_TEST_MEDIA");
        return;
    };

    media_playback_engine::init_ffmpeg().expect("ffmpeg init");
    let mut input = ffmpeg::format::input(&media_path).expect("open");

    // Read ~2 seconds of packets.
    let start = std::time::Instant::now();
    let mut read = 0usize;
    while start.elapsed() < std::time::Duration::from_secs(2) {
        let mut packets = input.packets();
        if packets.next().is_none() {
            break;
        }
        read += 1;
    }
    println!("read {read} packets (~2s)");

    // Seek back to 0 with the same range the demuxer uses.
    let seek_result = input.seek(0, i64::MIN..0);
    println!("seek(0, i64::MIN..0) -> {seek_result:?}");

    // Read the next packets and print their timestamps.
    for i in 0..12 {
        let mut packets = input.packets();
        let Some((stream, packet)) = packets.next() else {
            println!("packet {i}: EOF");
            break;
        };
        let tb = stream.time_base();
        let (pts_ticks, pts_secs) = pts_of(&packet, tb);
        let (dts_ticks, dts_secs) = dts_of(&packet, tb);
        println!(
            "packet {i}: stream={} medium={:?} pts={pts_ticks:?} ({pts_secs:?}s) dts={dts_ticks:?} ({dts_secs:?}s) keyframe={} len={}",
            stream.index(),
            stream.parameters().medium(),
            packet.is_key(),
            packet.data().map(|d| d.len()).unwrap_or(0),
        );
    }

    // Also try the wider range used by rewind_to_start.
    let seek_result2 = input.seek(0, i64::MIN..i64::MAX);
    println!("seek(0, i64::MIN..i64::MAX) -> {seek_result2:?}");
    for i in 0..6 {
        let mut packets = input.packets();
        let Some((stream, packet)) = packets.next() else {
            println!("packet2 {i}: EOF");
            break;
        };
        println!(
            "packet2 {i}: stream={} pts={:?} dts={:?} keyframe={}",
            stream.index(),
            packet.pts(),
            packet.dts(),
            packet.is_key()
        );
    }
}
