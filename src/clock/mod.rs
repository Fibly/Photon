#[cfg(feature = "audio")]
mod audio;

use std::{
    sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering},
    time::{Duration, Instant},
};

#[cfg(feature = "audio")]
pub use audio::{
    AudioClockBridge, AudioClockCallback, AudioClockConfig, AudioClockIngress, AudioRenderStats,
    QueuedAudioChunk,
};

use crate::{
    core::MediaTime,
    error::{EngineError, Result},
};

#[derive(Debug, Clone, Copy)]
pub struct ClockConfig {
    pub early_present_threshold: Duration,
    pub drop_late_threshold: Duration,
}

impl Default for ClockConfig {
    fn default() -> Self {
        Self {
            early_present_threshold: Duration::from_millis(2),
            drop_late_threshold: Duration::from_millis(35),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameSyncAction {
    RenderNow,
    Wait(Duration),
    DropLate { late_by: Duration },
}

/// Monotonic playback clock anchoring media PTS to wall time.
///
/// The CPAL audio output re-anchors the clock from the audio callback so video
/// stays in sync with audible content; without audio, pacing falls back to the
/// wall clock.
#[derive(Debug)]
pub struct MasterClock {
    started_at: Instant,
    anchor_wall_ns: AtomicU64,
    anchor_pts_us: AtomicI64,
    paused_pts_us: AtomicI64,
    paused: AtomicBool,
    /// Starvation hold: while set, the clock does not extrapolate on wall
    /// time and reads `frozen_pts_us` until audio anchors or a seek resumes.
    frozen_pts_us: AtomicI64,
    frozen: AtomicBool,
    playback_rate_bits: AtomicU32,
    config: ClockConfig,
}

impl MasterClock {
    pub fn new(start_pts: MediaTime, config: ClockConfig) -> Self {
        Self {
            started_at: Instant::now(),
            anchor_wall_ns: AtomicU64::new(0),
            anchor_pts_us: AtomicI64::new(start_pts.as_micros()),
            paused_pts_us: AtomicI64::new(start_pts.as_micros()),
            paused: AtomicBool::new(false),
            frozen_pts_us: AtomicI64::new(start_pts.as_micros()),
            frozen: AtomicBool::new(false),
            playback_rate_bits: AtomicU32::new(1.0f32.to_bits()),
            config,
        }
    }

    pub fn set_playback_rate(&self, rate: f32) -> Result<()> {
        if !rate.is_finite() || rate <= 0.0 {
            return Err(EngineError::InvalidPlaybackRate { rate });
        }

        self.playback_rate_bits
            .store(rate.to_bits(), Ordering::Release);
        Ok(())
    }

    pub fn playback_rate(&self) -> f32 {
        f32::from_bits(self.playback_rate_bits.load(Ordering::Acquire))
    }

    pub fn update_from_audio_callback(&self, played_pts: MediaTime) {
        if self.paused.load(Ordering::Acquire) {
            self.paused_pts_us
                .store(played_pts.as_micros(), Ordering::Release);
            return;
        }

        // Audio data arrived after a starvation hold: the hold ends here.
        self.frozen.store(false, Ordering::Release);
        self.anchor_pts_us
            .store(played_pts.as_micros(), Ordering::Release);
        self.anchor_wall_ns.store(self.now_ns(), Ordering::Release);
    }

    /// Holds the clock at its current position until the next audio anchor,
    /// seek, or pause state change.
    ///
    /// Called by the audio render callback while the output is starved: the
    /// wall-time extrapolation would otherwise keep running the clock (and
    /// with it video presentation) ahead of the silence the audience hears,
    /// and snap back once audio data resumes — a visible A/V desync per
    /// underrun. Freezing instead keeps video presentation consistent with
    /// what is audible.
    pub fn freeze(&self) {
        if self.paused.load(Ordering::Acquire) || self.frozen.load(Ordering::Acquire) {
            return;
        }

        let current = self.current_pts().as_micros();
        self.frozen_pts_us.store(current, Ordering::Release);
        self.frozen.store(true, Ordering::Release);
    }

    pub fn seek(&self, target_pts: MediaTime) {
        let micros = target_pts.as_micros();
        self.anchor_pts_us.store(micros, Ordering::Release);
        self.paused_pts_us.store(micros, Ordering::Release);
        self.anchor_wall_ns.store(self.now_ns(), Ordering::Release);
        self.frozen.store(false, Ordering::Release);
    }

    pub fn pause(&self) {
        if self.paused.load(Ordering::Acquire) {
            return;
        }

        let current = self.current_pts().as_micros();
        self.paused_pts_us.store(current, Ordering::Release);
        self.paused.store(true, Ordering::Release);
        self.frozen.store(false, Ordering::Release);
    }

    pub fn resume(&self) {
        if !self.paused.load(Ordering::Acquire) {
            return;
        }

        let paused_pts_us = self.paused_pts_us.load(Ordering::Acquire);
        self.anchor_pts_us.store(paused_pts_us, Ordering::Release);
        self.anchor_wall_ns.store(self.now_ns(), Ordering::Release);
        self.paused.store(false, Ordering::Release);
        self.frozen.store(false, Ordering::Release);
    }

    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    pub fn current_pts(&self) -> MediaTime {
        if self.paused.load(Ordering::Acquire) {
            return MediaTime::from_micros(self.paused_pts_us.load(Ordering::Acquire));
        }
        if self.frozen.load(Ordering::Acquire) {
            return MediaTime::from_micros(self.frozen_pts_us.load(Ordering::Acquire));
        }

        let anchor_pts_us = self.anchor_pts_us.load(Ordering::Acquire);
        let anchor_ns = self.anchor_wall_ns.load(Ordering::Acquire);
        let elapsed_ns = self.now_ns().saturating_sub(anchor_ns);
        let rate = f32::from_bits(self.playback_rate_bits.load(Ordering::Acquire)) as f64;
        let elapsed_us = ((elapsed_ns as f64 / 1_000.0) * rate).round();
        let elapsed_us = elapsed_us.clamp(i64::MIN as f64, i64::MAX as f64) as i64;

        MediaTime::from_micros(anchor_pts_us.saturating_add(elapsed_us))
    }

    pub fn classify_video_pts(&self, frame_pts: MediaTime) -> FrameSyncAction {
        let now_pts = self.current_pts();
        let delta_us = frame_pts.as_micros().saturating_sub(now_pts.as_micros());
        let early_threshold_us = duration_to_micros(self.config.early_present_threshold);
        let drop_late_threshold_us = duration_to_micros(self.config.drop_late_threshold);

        if delta_us > early_threshold_us {
            return FrameSyncAction::Wait(Duration::from_micros(delta_us as u64));
        }

        if delta_us < -drop_late_threshold_us {
            return FrameSyncAction::DropLate {
                late_by: Duration::from_micros(delta_us.saturating_abs() as u64),
            };
        }

        FrameSyncAction::RenderNow
    }

    fn now_ns(&self) -> u64 {
        self.started_at.elapsed().as_nanos().min(u64::MAX as u128) as u64
    }
}

fn duration_to_micros(duration: Duration) -> i64 {
    duration.as_micros().min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{ClockConfig, FrameSyncAction, MasterClock};
    use crate::core::MediaTime;

    #[test]
    fn paused_clock_stays_fixed() {
        let clock = MasterClock::new(MediaTime::from_millis(42), ClockConfig::default());
        clock.pause();
        let paused_pts = clock.current_pts().as_micros();

        std::thread::sleep(Duration::from_millis(10));
        assert_eq!(clock.current_pts().as_micros(), paused_pts);
    }

    #[test]
    fn freeze_holds_current_position() {
        let clock = MasterClock::new(MediaTime::from_millis(1_000), ClockConfig::default());
        std::thread::sleep(Duration::from_millis(5));
        clock.freeze();
        let held = clock.current_pts().as_micros();

        std::thread::sleep(Duration::from_millis(5));
        assert_eq!(clock.current_pts().as_micros(), held);
    }

    #[test]
    fn early_frame_returns_wait_action() {
        let clock = MasterClock::new(MediaTime::from_millis(1_000), ClockConfig::default());
        clock.pause();

        match clock.classify_video_pts(MediaTime::from_millis(1_060)) {
            FrameSyncAction::Wait(wait) => assert!(wait >= Duration::from_millis(58)),
            _ => panic!("expected FrameSyncAction::Wait"),
        }
    }

    #[test]
    fn late_frame_returns_drop_action() {
        let clock = MasterClock::new(MediaTime::from_millis(1_000), ClockConfig::default());
        clock.pause();

        match clock.classify_video_pts(MediaTime::from_millis(900)) {
            FrameSyncAction::DropLate { late_by } => assert!(late_by >= Duration::from_millis(100)),
            _ => panic!("expected FrameSyncAction::DropLate"),
        }
    }
}
