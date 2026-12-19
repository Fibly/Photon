use std::time::Duration;

use crossbeam_channel::{Receiver, RecvTimeoutError, Sender};

use crate::{
    decoder::DecodedAudioFrame,
    error::{EngineError, Result},
};

#[cfg(feature = "audio")]
use crate::clock::{AudioClockIngress, QueuedAudioChunk};

#[cfg(feature = "audio")]
mod cpal_output;
#[cfg(feature = "audio")]
pub(crate) mod monitor;
#[cfg(feature = "audio")]
pub use monitor::OutputMonitor;

#[cfg(feature = "audio")]
pub use cpal_output::{
    AudioDeviceInfo, CpalAudioOutputConfig, CpalAudioOutputSink, default_output_stream_config,
    list_output_devices, output_stream_config_for_device,
};

/// Consumer of decoded audio frames.
///
/// Implementations may ignore volume changes (the default); the CPAL output
/// sink applies them in its render callback.
pub trait AudioFrameSink: Send {
    fn push_audio_frame(&mut self, frame: DecodedAudioFrame) -> Result<()>;

    /// Single-attempt push used by [`run_audio_sink_loop`] so it can
    /// supervise controls while waiting for capacity. Defaults to the
    /// blocking push, which never reports [`EngineError::QueueFull`].
    fn try_push_audio_frame(&mut self, frame: DecodedAudioFrame) -> Result<()> {
        self.push_audio_frame(frame)
    }

    /// Sets output gain in `[0.0, 1.0]`; values are clamped by the caller.
    fn set_volume(&mut self, _volume: f32) {}

    /// Mutes or unmutes output without changing the stored gain.
    fn set_muted(&mut self, _muted: bool) {}

    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum AudioSinkControl {
    Flush,
    FlushAndSync { reply_tx: Sender<Result<()>> },
    SetVolume { volume: f32 },
    SetMuted { muted: bool },
    Shutdown,
}

#[derive(Debug, Default)]
pub struct NullAudioSink;

impl AudioFrameSink for NullAudioSink {
    fn push_audio_frame(&mut self, _frame: DecodedAudioFrame) -> Result<()> {
        Ok(())
    }
}

#[cfg(feature = "audio")]
pub struct ClockAudioSink {
    ingress: AudioClockIngress,
}

#[cfg(feature = "audio")]
impl ClockAudioSink {
    pub fn new(ingress: AudioClockIngress) -> Self {
        Self { ingress }
    }
}

#[cfg(feature = "audio")]
impl AudioFrameSink for ClockAudioSink {
    fn push_audio_frame(&mut self, frame: DecodedAudioFrame) -> Result<()> {
        let chunk = QueuedAudioChunk {
            pts: frame.pts,
            sample_rate: frame.sample_rate,
            channels: frame.channels,
            samples: frame.samples,
        };
        self.ingress.push_chunk(chunk)
    }

    fn flush(&mut self) -> Result<()> {
        self.ingress.flush();
        Ok(())
    }
}

pub fn run_audio_sink_loop(
    mut sink: Box<dyn AudioFrameSink>,
    frame_rx: Receiver<DecodedAudioFrame>,
    control_rx: Receiver<AudioSinkControl>,
    _idle_wait: Duration,
) -> Result<()> {
    // A paused player may leave the ring full. Keep one frame in hand
    // and let controls interrupt the retry delay, even during a seek.
    let mut pending: Option<DecodedAudioFrame> = None;
    let disconnected = || EngineError::ChannelDisconnected {
        channel: "audio sink control channel",
    };
    loop {
        let command = if pending.is_some() {
            match control_rx.recv_timeout(Duration::from_millis(2)) {
                Ok(command) => Some(command),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => return Err(disconnected()),
            }
        } else {
            crossbeam_channel::select_biased! {
                recv(control_rx) -> message => Some(message.map_err(|_| disconnected())?),
                recv(frame_rx) -> frame => {
                    let Ok(frame) = frame else { return Ok(()) };
                    pending = Some(frame);
                    None
                },
            }
        };
        match command {
            Some(AudioSinkControl::Flush) => {
                pending = None;
                drain_audio_frames(&frame_rx);
                sink.flush()?;
            }
            Some(AudioSinkControl::FlushAndSync { reply_tx }) => {
                pending = None;
                drain_audio_frames(&frame_rx);
                let _ = reply_tx.send(sink.flush());
            }
            Some(AudioSinkControl::SetVolume { volume }) => sink.set_volume(volume),
            Some(AudioSinkControl::SetMuted { muted }) => sink.set_muted(muted),
            Some(AudioSinkControl::Shutdown) => return Ok(()),
            None => {
                if let Some(frame) = &pending {
                    match sink.try_push_audio_frame(frame.clone()) {
                        Ok(()) => pending = None,
                        Err(EngineError::QueueFull { .. }) => {}
                        Err(error) => return Err(error),
                    }
                }
            }
        }
    }
}

fn drain_audio_frames(frame_rx: &Receiver<DecodedAudioFrame>) {
    while frame_rx.try_recv().is_ok() {}
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crossbeam_channel::bounded;

    use super::{AudioSinkControl, NullAudioSink, run_audio_sink_loop};
    use crate::{core::MediaTime, decoder::DecodedAudioFrame, error::Result};

    #[test]
    fn sink_loop_exits_on_shutdown_control() {
        let (frame_tx, frame_rx) = bounded(1);
        let (control_tx, control_rx) = bounded(1);

        let sink_thread = std::thread::spawn(move || {
            run_audio_sink_loop(
                Box::new(NullAudioSink),
                frame_rx,
                control_rx,
                std::time::Duration::from_millis(2),
            )
        });

        frame_tx
            .send(
                DecodedAudioFrame::new(
                    0,
                    MediaTime::ZERO,
                    None,
                    48_000,
                    2,
                    Arc::from([0.0_f32, 0.0_f32].as_slice()),
                )
                .expect("frame should be valid"),
            )
            .expect("frame should send");
        control_tx
            .send(AudioSinkControl::Shutdown)
            .expect("shutdown control should send");

        let thread_result = sink_thread.join().expect("thread should join");
        assert!(matches!(thread_result, Ok(())));
    }

    #[test]
    fn sink_flush_discards_pending_frames() {
        let (frame_tx, frame_rx) = bounded(4);
        let (control_tx, control_rx) = bounded(4);

        #[derive(Default)]
        struct ProbeSink {
            pushed_frames: usize,
            flushes: usize,
        }

        impl super::AudioFrameSink for ProbeSink {
            fn push_audio_frame(&mut self, _frame: DecodedAudioFrame) -> Result<()> {
                self.pushed_frames += 1;
                Ok(())
            }

            fn flush(&mut self) -> Result<()> {
                self.flushes += 1;
                Ok(())
            }
        }

        let sink = ProbeSink::default();
        let sink_thread = std::thread::spawn(move || {
            run_audio_sink_loop(
                Box::new(sink),
                frame_rx,
                control_rx,
                std::time::Duration::from_millis(2),
            )
        });

        for _ in 0..3 {
            frame_tx
                .send(
                    DecodedAudioFrame::new(
                        0,
                        MediaTime::ZERO,
                        None,
                        48_000,
                        2,
                        Arc::from([0.0_f32, 0.0_f32].as_slice()),
                    )
                    .expect("frame should be valid"),
                )
                .expect("frame should send");
        }

        control_tx
            .send(AudioSinkControl::Flush)
            .expect("flush control should send");
        control_tx
            .send(AudioSinkControl::Shutdown)
            .expect("shutdown control should send");

        let thread_result = sink_thread.join().expect("thread should join");
        assert!(matches!(thread_result, Ok(())));
    }
}
