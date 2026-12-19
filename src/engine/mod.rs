mod builder;
mod runtime;
mod state;
mod subtitle_scheduler;

pub(crate) use subtitle_scheduler::{
    ActiveSubtitleSlot, SchedulerControl, run_subtitle_scheduler,
};

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use crossbeam_channel::{Receiver, Select, Sender, TryRecvError, bounded};

use crate::{
    clock::{FrameSyncAction, MasterClock},
    core::MediaTime,
    decoder::DecodedVideoFrame,
    error::{EngineError, Result},
    renderer::RenderFrame,
};

pub use builder::EngineBuilder;
pub use runtime::{
    AdaptiveBitrateConfig, EngineRuntime, PipelineBackends, PipelineStats, RuntimeConfig,
};
pub use state::{EngineCommand, PlaybackState};

#[derive(Debug, Clone)]
pub struct EngineIngress {
    pub command_tx: Sender<EngineCommand>,
    pub decoder_video_tx: Sender<DecodedVideoFrame>,
}

#[derive(Debug, Clone)]
pub struct RendererIngress {
    pub video_rx: Receiver<RenderFrame>,
}

#[derive(Debug)]
pub struct EngineChannels {
    pub command_rx: Receiver<EngineCommand>,
    pub decoded_video_rx: Receiver<DecodedVideoFrame>,
    pub renderer_video_tx: Sender<RenderFrame>,
}

pub fn build_pipeline_channels(
    command_capacity: usize,
    decoded_video_capacity: usize,
    renderer_capacity: usize,
) -> (EngineIngress, EngineChannels, RendererIngress) {
    let (command_tx, command_rx) = bounded(command_capacity);
    let (decoder_video_tx, decoded_video_rx) = bounded(decoded_video_capacity);
    let (renderer_video_tx, video_rx) = bounded(renderer_capacity);

    (
        EngineIngress {
            command_tx,
            decoder_video_tx,
        },
        EngineChannels {
            command_rx,
            decoded_video_rx,
            renderer_video_tx,
        },
        RendererIngress { video_rx },
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineTick {
    Idle,
    StateChanged {
        from: PlaybackState,
        to: PlaybackState,
    },
    FrameQueued {
        pts: MediaTime,
    },
    FrameDropped {
        pts: MediaTime,
        late_by: Duration,
    },
    Pacing {
        delay: Duration,
    },
    Wait(Duration),
    ShutdownRequested,
}

pub struct PlaybackEngine {
    state: PlaybackState,
    shutdown_requested: bool,
    clock: Arc<MasterClock>,
    channels: EngineChannels,
    pending_video: Option<DecodedVideoFrame>,
    /// Active right after a seek: frames far from the seek target are stale
    /// pipeline residue (decoded from pre-seek packets that raced the
    /// seek-epoch update) and are dropped until a frame near the target
    /// renders, so they cannot park pacing on a multi-second `Wait`.
    seek_settle: Option<SeekSettle>,
    /// No frame has reached the renderer since the current source loaded.
    /// A slow first decode can finish after the clock has already advanced,
    /// making the frame look "late"; dropping it leaves the player blank
    /// until the next frame — and a still image has no next frame. The first
    /// frame is therefore always presented.
    awaiting_first_video_frame: bool,
}

/// How far from the seek target a frame may sit and still count as fresh.
/// Pre-target frames decoded to establish the reference chain are dropped
/// by this check until playback reaches the target. Kept small so a seek
/// lands on the frame the scrubber's preview showed: with a generous
/// window, the first presented frame can sit visibly before the target.
const SEEK_SETTLE_TOLERANCE: Duration = Duration::from_millis(150);
/// Wall-clock safety bound so settle mode can never wedge on paused or
/// pathological content. Normally the settle ends much earlier: either a
/// frame near the target renders, or the playback clock advances past the
/// target region.
const SEEK_SETTLE_WINDOW: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Copy)]
struct SeekSettle {
    target: MediaTime,
    deadline: Instant,
}

impl SeekSettle {
    /// The settle ends when a frame near the target rendered (checked by the
    /// caller), when the playback clock moved past the target region —
    /// waiting longer cannot help — or when the wall-clock safety bound
    /// expires.
    ///
    /// A pure wall-clock expiry is not enough: stale pre-seek frames can
    /// leak seconds past the target, and a frame that is "early" relative to
    /// the freshly anchored clock would otherwise park the pacing loop for
    /// that entire lead in real time — a multi-second freeze per leaked
    /// frame under fast scrubbing.
    fn expired(&self, clock: &MasterClock) -> bool {
        if Instant::now() >= self.deadline {
            return true;
        }
        let now_pts = clock.current_pts().as_micros();
        let target = self.target.as_micros();
        now_pts > target + (SEEK_SETTLE_TOLERANCE.as_micros() as i64)
            || now_pts < target - (SEEK_SETTLE_TOLERANCE.as_micros() as i64)
    }

    /// Whether `pts` has reached the settle window's leading edge.
    ///
    /// Keyframe-snapped seeks (HLS/MPEG-TS without a seek index) can leave
    /// the first decodable frame a whole GOP past the target. Waiting for a
    /// frame inside ±tolerance would then drop everything until the
    /// wall-clock window expires, so the settle ends on the first frame at
    /// or after `target - tolerance` instead — the same point where real
    /// players resume after a keyframe-aligned seek.
    fn reached(&self, pts: MediaTime) -> bool {
        pts.as_micros() >= self.target.as_micros() - duration_to_micros(SEEK_SETTLE_TOLERANCE)
    }
}

fn duration_to_micros(duration: Duration) -> i64 {
    duration.as_micros().min(i64::MAX as u128) as i64
}

impl PlaybackEngine {
    pub fn new(clock: Arc<MasterClock>, channels: EngineChannels) -> Self {
        Self {
            state: PlaybackState::Idle,
            shutdown_requested: false,
            clock,
            channels,
            pending_video: None,
            seek_settle: None,
            awaiting_first_video_frame: true,
        }
    }

    pub fn state(&self) -> PlaybackState {
        self.state
    }

    pub fn is_shutdown_requested(&self) -> bool {
        self.shutdown_requested
    }

    pub fn tick(&mut self, max_wait: Duration) -> Result<EngineTick> {
        if self.shutdown_requested {
            return Ok(EngineTick::ShutdownRequested);
        }

        let state_change = self.drain_commands()?;
        // Shutdown sets a flag without changing playback state. Check it
        // even when the drained batch contained no state transition.
        if self.shutdown_requested {
            return Ok(EngineTick::ShutdownRequested);
        }
        if let Some(state_change) = state_change {
            return Ok(state_change);
        }

        if self.state != PlaybackState::Playing {
            if self.state == PlaybackState::Seeking {
                // While the seek flush chain runs, the engine deliberately
                // stops consuming: the video decoder parks on a full
                // decoded-video channel while still supervising its control
                // channel, so it answers the flush `EngineRuntime::seek`
                // blocks on, and pre-seek frames queued ahead of post-seek
                // ones are dropped by the settle/clock filters afterwards.
                // The runtime waits for the follow-up command on Idle.
                return Ok(EngineTick::Idle);
            }
            // Paused scrubbing: a seek leaves the engine paused with an
            // active settle window while the demuxer emits just enough
            // packets to satisfy the seek. Render the first frame near the
            // seek target so the picture follows the scrub, then idle again.
            if self.state == PlaybackState::Paused && self.seek_settle.is_some() {
                return self.drive_video_flow(max_wait, true);
            }
            return Ok(EngineTick::Idle);
        }

        self.drive_video_flow(max_wait, false)
    }

    /// Wait without consuming the next command. The next tick still drains
    /// the queue in order, including any load, seek or shutdown request.
    fn wait_for_command(&self, timeout: Option<Duration>) {
        let mut wait = Select::new();
        wait.recv(&self.channels.command_rx);
        if let Some(timeout) = timeout {
            let _ = wait.ready_timeout(timeout);
        } else {
            wait.ready();
        }
    }

    fn drain_commands(&mut self) -> Result<Option<EngineTick>> {
        let mut state_change = None;

        loop {
            match self.channels.command_rx.try_recv() {
                Ok(command) => {
                    let from = self.state;
                    self.apply_command(command)?;
                    if from != self.state {
                        state_change = Some(EngineTick::StateChanged {
                            from,
                            to: self.state,
                        });
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    return Err(EngineError::ChannelDisconnected {
                        channel: "engine command channel",
                    });
                }
            }
        }

        Ok(state_change)
    }

    fn apply_command(&mut self, command: EngineCommand) -> Result<()> {
        if matches!(command, EngineCommand::Shutdown) {
            self.shutdown_requested = true;
            return Ok(());
        }

        let next_state = self.state.transition(&command)?;

        match command {
            EngineCommand::Load { source: _ } => {
                self.pending_video = None;
                self.seek_settle = None;
                self.awaiting_first_video_frame = true;
                self.clock.seek(MediaTime::ZERO);
                self.clock.pause();
            }
            EngineCommand::PrimeVideo => {
                // Load has already anchored the clock at zero and flushed the
                // decoders. Reuse the paused seek path for a single picture.
                self.seek_settle = Some(SeekSettle {
                    target: MediaTime::ZERO,
                    deadline: Instant::now() + SEEK_SETTLE_WINDOW,
                });
            }
            EngineCommand::Play => self.clock.resume(),
            EngineCommand::Pause => self.clock.pause(),
            EngineCommand::Seek { target } => {
                self.pending_video = None;
                self.clock.seek(target);
                self.seek_settle = Some(SeekSettle {
                    target,
                    deadline: Instant::now() + SEEK_SETTLE_WINDOW,
                });
            }
            EngineCommand::Stop => {
                self.pending_video = None;
                self.seek_settle = None;
                self.clock.pause();
                self.clock.seek(MediaTime::ZERO);
            }
            EngineCommand::Shutdown => {}
        }

        self.state = next_state;
        Ok(())
    }

    fn drive_video_flow(&mut self, max_wait: Duration, priming: bool) -> Result<EngineTick> {
        if self.pending_video.is_none() {
            // A command must also wake a player waiting for the next frame,
            // including audio-only playback where no video frame will arrive.
            crossbeam_channel::select_biased! {
                recv(self.channels.command_rx) -> command => {
                    let from = self.state;
                    self.apply_command(command.map_err(|_| EngineError::ChannelDisconnected {
                        channel: "engine command channel",
                    })?)?;
                    return Ok(if self.shutdown_requested {
                        EngineTick::ShutdownRequested
                    } else if from != self.state {
                        EngineTick::StateChanged { from, to: self.state }
                    } else {
                        EngineTick::Wait(Duration::ZERO)
                    });
                }
                recv(self.channels.decoded_video_rx) -> frame => {
                    self.pending_video = Some(frame.map_err(|_| EngineError::ChannelDisconnected {
                        channel: "decoder -> engine video channel",
                    })?);
                }
                default(max_wait) => return Ok(EngineTick::Wait(max_wait)),
            }
        }

        let Some(frame) = self.pending_video.take() else {
            return Ok(EngineTick::Idle);
        };

        let pts = frame.pts;
        let mut settle = self.seek_settle.take();
        if let Some(active) = settle {
            if active.expired(&self.clock) {
                settle = None;
            } else {
                self.seek_settle = Some(active);
            }
        }

        if priming {
            // The clock is parked at the seek target while paused, so the
            // usual early/late classification would never resolve: a frame
            // slightly ahead of a paused clock is "early" forever. Render
            // the first frame at or past the settle window's leading edge
            // and drop the reference-chain residue before it.
            if settle.is_some_and(|active| active.reached(pts)) {
                self.seek_settle = None;
                self.awaiting_first_video_frame = false;
                self.channels
                    .renderer_video_tx
                    .send(frame.into())
                    .map_err(|_| EngineError::ChannelDisconnected {
                        channel: "engine -> renderer video channel",
                    })?;
                return Ok(EngineTick::FrameQueued { pts });
            }
            return Ok(EngineTick::FrameDropped {
                pts,
                late_by: Duration::ZERO,
            });
        }

        let dropped_while_settling = |pts: MediaTime, settle: Option<&SeekSettle>| {
            settle
                .filter(|settle| !settle.reached(pts))
                .map(|settle| {
                    let lead = settle
                        .target
                        .as_micros()
                        .saturating_sub(pts.as_micros())
                        .max(0);
                    Duration::from_micros(lead as u64)
                })
        };

        match self.clock.classify_video_pts(pts) {
            FrameSyncAction::RenderNow => {
                if let Some(lead) = dropped_while_settling(pts, settle.as_ref()) {
                    return Ok(EngineTick::FrameDropped { pts, late_by: lead });
                }
                // First frame at/after the target window: the seek has settled.
                self.seek_settle = None;
                self.awaiting_first_video_frame = false;
                self.channels
                    .renderer_video_tx
                    .send(frame.into())
                    .map_err(|_| EngineError::ChannelDisconnected {
                        channel: "engine -> renderer video channel",
                    })?;
                Ok(EngineTick::FrameQueued { pts })
            }
            FrameSyncAction::Wait(delay) => {
                if let Some(lead) = dropped_while_settling(pts, settle.as_ref()) {
                    return Ok(EngineTick::FrameDropped { pts, late_by: lead });
                }
                // The frame is within the settle window: stop hiding frames
                // (keyframe gaps can put the first decodable frame up to a
                // GOP past the target) and pace it normally.
                self.seek_settle = None;
                self.pending_video = Some(frame);
                Ok(EngineTick::Pacing { delay })
            }
            FrameSyncAction::DropLate { late_by } => {
                // The source's very first frame can finish decoding after the
                // clock already moved past it (large stills, slow startup, or
                // the tiny default late threshold). Present it anyway: a
                // single-frame source would otherwise never display anything.
                // Skipped mid-seek, where the settle filter still controls
                // which frames are allowed.
                if self.awaiting_first_video_frame && settle.is_none() {
                    self.awaiting_first_video_frame = false;
                    self.channels
                        .renderer_video_tx
                        .send(frame.into())
                        .map_err(|_| EngineError::ChannelDisconnected {
                            channel: "engine -> renderer video channel",
                        })?;
                    return Ok(EngineTick::FrameQueued { pts });
                }
                Ok(EngineTick::FrameDropped { pts, late_by })
            }
        }
    }
}

#[cfg(test)]
mod wake_tests {
    use super::*;
    use crate::clock::ClockConfig;
    use std::thread;

    #[test]
    fn a_command_interrupts_a_video_wait() {
        let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
        let (input, channels, _output) = build_pipeline_channels(1, 1, 1);
        let mut engine = PlaybackEngine::new(clock, channels);
        // Keep the video sender connected without providing any frames.
        input.command_tx.send(EngineCommand::Shutdown).unwrap();
        let tick = engine.drive_video_flow(Duration::from_secs(1), false).unwrap();
        assert_eq!(tick, EngineTick::ShutdownRequested);
    }

    #[test]
    fn a_queued_command_survives_an_idle_wait() {
        let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
        let (input, channels, _output) = build_pipeline_channels(1, 1, 1);
        let mut engine = PlaybackEngine::new(clock, channels);
        let tx = input.command_tx.clone();
        let sender = thread::spawn(move || tx.send(EngineCommand::Shutdown));
        engine.wait_for_command(Some(Duration::from_secs(1)));
        sender.join().unwrap().unwrap();
        assert_eq!(engine.tick(Duration::ZERO).unwrap(), EngineTick::ShutdownRequested);
    }
}
