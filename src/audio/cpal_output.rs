use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use crossbeam_channel::{Receiver, Sender, bounded};

use crate::{
    clock::{AudioClockBridge, AudioClockConfig, MasterClock, QueuedAudioChunk},
    decoder::DecodedAudioFrame,
    error::{EngineError, Result},
};

use super::AudioFrameSink;

/// Identifies an output device for selection and UI pickers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AudioDeviceInfo {
    pub name: String,
    pub is_default: bool,
}

// CPAL 0.15 caches its WASAPI enumerator for the process, but initializes
// COM only on the thread that creates it. An output worker can disappear
// immediately (for example, on a machine without a default endpoint). Keep
// enumeration on one live apartment across failed opens and engine restarts.
// The audio callback and the stream still run on their own threads.
#[cfg(windows)]
fn device_query<T: Send + 'static>(
    query: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    type Query = Box<dyn FnOnce() + Send>;
    static QUERIES: std::sync::OnceLock<Option<Sender<Query>>> = std::sync::OnceLock::new();

    let queries = QUERIES.get_or_init(|| {
        let (sender, receiver) = crossbeam_channel::unbounded::<Query>();
        thread::Builder::new()
            .name("cpal-device-enumerator".into())
            .spawn(move || {
                for query in receiver {
                    query();
                }
            })
            .ok()
            .map(|_| sender)
    });
    let unavailable = || EngineError::Backend {
        component: "cpal-audio-output",
        message: "audio device enumerator unavailable".into(),
    };
    let (reply, response) = bounded(1);
    queries
        .as_ref()
        .ok_or_else(unavailable)?
        .send(Box::new(move || {
            let _ = reply.send(query());
        }))
        .map_err(|_| unavailable())?;
    response.recv().map_err(|_| unavailable())?
}

/// Lists output devices on the default host.
pub fn list_output_devices() -> Result<Vec<AudioDeviceInfo>> {
    #[cfg(windows)]
    {
        device_query(enumerate_outputs)
    }
    #[cfg(not(windows))]
    enumerate_outputs()
}

fn enumerate_outputs() -> Result<Vec<AudioDeviceInfo>> {
    let host = cpal::default_host();
    let default_name = host
        .default_output_device()
        .and_then(|device| device.name().ok());

    let mut devices = Vec::new();
    for device in host.output_devices().map_err(|err| EngineError::Backend {
        component: "cpal-audio-output",
        message: format!("failed to enumerate output devices: {err}"),
    })? {
        let name = device.name().map_err(|err| EngineError::Backend {
            component: "cpal-audio-output",
            message: format!("failed to query output device name: {err}"),
        })?;

        devices.push(AudioDeviceInfo {
            is_default: default_name.as_deref() == Some(name.as_str()),
            name,
        });
    }

    Ok(devices)
}

/// Resolves an output device by (case-insensitive) name; `None` selects the
/// default device.
fn resolve_output_device(device_name: Option<&str>) -> Result<cpal::Device> {
    #[cfg(windows)]
    {
        let name = device_name.map(str::to_owned);
        device_query(move || find_output_device(name.as_deref()))
    }
    #[cfg(not(windows))]
    find_output_device(device_name)
}

fn find_output_device(device_name: Option<&str>) -> Result<cpal::Device> {
    let host = cpal::default_host();
    let Some(wanted) = device_name else {
        return host
            .default_output_device()
            .ok_or_else(|| EngineError::Backend {
                component: "cpal-audio-output",
                message: "no default output audio device available".to_string(),
            });
    };

    let wanted_lower = wanted.to_lowercase();
    for device in host.output_devices().map_err(|err| EngineError::Backend {
        component: "cpal-audio-output",
        message: format!("failed to enumerate output devices: {err}"),
    })? {
        if device
            .name()
            .map(|name| name.to_lowercase() == wanted_lower)
            .unwrap_or(false)
        {
            return Ok(device);
        }
    }

    Err(EngineError::Backend {
        component: "cpal-audio-output",
        message: format!("output device '{wanted}' was not found"),
    })
}

/// Queries a device's default stream configuration as `(sample_rate, channels)`.
fn stream_config_for_device(device: &cpal::Device) -> Result<(u32, u16)> {
    let supported = device
        .default_output_config()
        .map_err(|err| EngineError::Backend {
            component: "cpal-audio-output",
            message: format!("failed to query default output config: {err}"),
        })?;

    Ok((supported.sample_rate().0, supported.channels()))
}

/// Resolves `(sample_rate, channels)` for a named (or default) output device.
pub fn output_stream_config_for_device(device_name: Option<&str>) -> Result<(u32, u16)> {
    let device = resolve_output_device(device_name)?;
    stream_config_for_device(&device)
}

/// Queries the default output device's stream configuration.
///
/// Returned `(sample_rate, channels)` is what decoded audio should be
/// resampled to so the sink accepts every chunk.
pub fn default_output_stream_config() -> Result<(u32, u16)> {
    output_stream_config_for_device(None)
}

#[derive(Debug, Clone, Copy)]
pub struct CpalAudioOutputConfig {
    pub queue_capacity: usize,
    pub command_capacity: usize,
}

impl CpalAudioOutputConfig {
    fn validate(self) -> Result<()> {
        if self.queue_capacity == 0 {
            return Err(EngineError::InvalidAudioConfig {
                reason: "queue_capacity must be greater than zero",
            });
        }

        if self.command_capacity == 0 {
            return Err(EngineError::InvalidAudioConfig {
                reason: "command_capacity must be greater than zero",
            });
        }

        Ok(())
    }
}

impl Default for CpalAudioOutputConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 256,
            command_capacity: 64,
        }
    }
}

/// How long a flush waits for the render callback to apply it. The engine's
/// own flush reply timeout is 5s, so a wedged callback is reported before the
/// outer command times out.
const FLUSH_APPLY_TIMEOUT: Duration = Duration::from_secs(2);

enum OutputCommand {
    Push {
        chunk: QueuedAudioChunk,
        reply: Sender<Result<()>>,
    },
    Flush {
        reply: Sender<Result<()>>,
    },
    Shutdown {
        reply: Sender<Result<()>>,
    },
}

pub struct CpalAudioOutputSink {
    command_tx: Sender<OutputCommand>,
    // Only this sink can submit audio. A fresh or synchronously flushed
    // output cannot have stale samples waiting for the next device callback.
    needs_flush: bool,
    worker: Option<JoinHandle<Result<()>>>,
    volume: Arc<AtomicU32>,
    muted: Arc<AtomicBool>,
}

impl CpalAudioOutputSink {
    pub fn new_default_output(
        clock: Arc<MasterClock>,
        config: CpalAudioOutputConfig,
    ) -> Result<Self> {
        Self::new_on_device(None, clock, config)
    }

    /// Creates a sink on the named output device (case-insensitive); `None`
    /// selects the system default. Decoded audio must be resampled to that
    /// device's configuration, see
    /// [`PipelineBackends::ffmpeg_with_cpal_audio_output_on_device`].
    pub fn new_on_device(
        device_name: Option<&str>,
        clock: Arc<MasterClock>,
        config: CpalAudioOutputConfig,
    ) -> Result<Self> {
        Self::open(device_name, clock, config, None).map(|(sink, _, _)| sink)
    }

    /// Resolve the endpoint once. The decoder must use the same format
    /// as the callback even if the OS switches devices during startup.
    pub(crate) fn open(
        device_name: Option<&str>,
        clock: Arc<MasterClock>,
        config: CpalAudioOutputConfig,
        monitor: Option<super::monitor::OutputWriter>,
    ) -> Result<(Self, u32, u16)> {
        config.validate()?;

        let volume = Arc::new(AtomicU32::new(1.0_f32.to_bits()));
        let muted = Arc::new(AtomicBool::new(false));
        let worker_volume = volume.clone();
        let worker_muted = muted.clone();
        let worker_device = device_name.map(str::to_string);

        let (command_tx, command_rx) = bounded(config.command_capacity);
        let (ready, format) = bounded(1);
        let worker = thread::Builder::new()
            .name("cpal-audio-output-worker".to_string())
            .spawn(move || {
                run_cpal_audio_output_worker(
                    clock,
                    config,
                    command_rx,
                    worker_volume,
                    worker_muted,
                    worker_device,
                    ready,
                    monitor,
                )
            })
            .map_err(|err| EngineError::ThreadSpawn {
                worker: "cpal-audio-output-worker",
                reason: err.to_string(),
            })?;

        let Ok((rate, channels)) = format.recv() else {
            return Err(worker.join().ok().and_then(Result::err).unwrap_or_else(|| EngineError::Backend {
                component: "cpal-audio-output",
                message: "audio worker stopped before reporting its format".into(),
            }));
        };
        let sink = Self {
            command_tx,
            needs_flush: false,
            worker: Some(worker),
            volume,
            muted,
        };
        Ok((sink, rate, channels))
    }

    /// Sets output gain; clamped to `[0.0, 1.0]`.
    pub fn set_volume(&mut self, volume: f32) {
        self.volume
            .store(volume.clamp(0.0, 1.0).to_bits(), Ordering::Release);
    }

    /// Mutes or unmutes output.
    pub fn set_muted(&mut self, muted: bool) {
        self.muted.store(muted, Ordering::Release);
    }

    fn push_chunk(&mut self, chunk: QueuedAudioChunk) -> Result<()> {
        // The decoder can produce audio faster than the device consumes it.
        // When the ring is full, wait for the callback to drain a slot instead
        // of treating backpressure as a fatal error (which would kill the audio
        // sink and stall the whole pipeline).
        loop {
            match self.try_push_chunk(chunk.clone()) {
                Err(EngineError::QueueFull { .. }) => {
                    thread::sleep(Duration::from_millis(2));
                }
                result => return result,
            }
        }
    }

    /// Single push attempt: returns `QueueFull` immediately when the ring has
    /// no free slot, so callers can stay responsive to controls while waiting.
    fn try_push_chunk(&mut self, chunk: QueuedAudioChunk) -> Result<()> {
        let (reply_tx, reply_rx) = bounded(1);
        self.command_tx
            .send(OutputCommand::Push {
                chunk,
                reply: reply_tx,
            })
            .map_err(|_| EngineError::ChannelDisconnected {
                channel: "cpal output command channel",
            })?;

        reply_rx
            .recv()
            .map_err(|_| EngineError::ChannelDisconnected {
                channel: "cpal output response channel",
            })??;
        self.needs_flush = true;
        Ok(())
    }

    fn flush_output(&mut self) -> Result<()> {
        if !self.needs_flush {
            return Ok(());
        }
        let (reply_tx, reply_rx) = bounded(1);
        self.command_tx
            .send(OutputCommand::Flush { reply: reply_tx })
            .map_err(|_| EngineError::ChannelDisconnected {
                channel: "cpal output command channel",
            })?;

        reply_rx
            .recv()
            .map_err(|_| EngineError::ChannelDisconnected {
                channel: "cpal output response channel",
            })??;
        self.needs_flush = false;
        Ok(())
    }
}

impl AudioFrameSink for CpalAudioOutputSink {
    fn push_audio_frame(&mut self, frame: DecodedAudioFrame) -> Result<()> {
        self.push_chunk(QueuedAudioChunk {
            pts: frame.pts,
            sample_rate: frame.sample_rate,
            channels: frame.channels,
            samples: frame.samples,
        })
    }

    fn try_push_audio_frame(&mut self, frame: DecodedAudioFrame) -> Result<()> {
        self.try_push_chunk(QueuedAudioChunk {
            pts: frame.pts,
            sample_rate: frame.sample_rate,
            channels: frame.channels,
            samples: frame.samples,
        })
    }

    fn set_volume(&mut self, volume: f32) {
        self.set_volume(volume);
    }

    fn set_muted(&mut self, muted: bool) {
        self.set_muted(muted);
    }

    fn flush(&mut self) -> Result<()> {
        self.flush_output()
    }
}

impl Drop for CpalAudioOutputSink {
    fn drop(&mut self) {
        let Some(worker) = self.worker.take() else {
            return;
        };

        let (reply_tx, reply_rx) = bounded(1);
        let _ = self
            .command_tx
            .send(OutputCommand::Shutdown { reply: reply_tx });
        let _ = reply_rx.recv();

        match worker.join() {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                eprintln!("cpal audio output worker failed during drop: {err}");
            }
            Err(_) => {
                eprintln!("cpal audio output worker panicked during drop");
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_cpal_audio_output_worker(
    clock: Arc<MasterClock>,
    config: CpalAudioOutputConfig,
    command_rx: Receiver<OutputCommand>,
    volume: Arc<AtomicU32>,
    muted: Arc<AtomicBool>,
    device_name: Option<String>,
    ready: Sender<(u32, u16)>,
    mut monitor: Option<super::monitor::OutputWriter>,
) -> Result<()> {
    let device = resolve_output_device(device_name.as_deref())?;
    let supported_config = device
        .default_output_config()
        .map_err(|err| EngineError::Backend {
            component: "cpal-audio-output",
            message: format!("failed to query default output config: {err}"),
        })?;

    if supported_config.sample_format() != cpal::SampleFormat::F32 {
        return Err(EngineError::Backend {
            component: "cpal-audio-output",
            message: format!(
                "unsupported output sample format {:?}; only F32 is currently supported",
                supported_config.sample_format()
            ),
        });
    }

    let stream_config: cpal::StreamConfig = supported_config.into();
    if let Some(writer) = &monitor {
        writer.rate.store(stream_config.sample_rate.0, Ordering::Release);
    }
    let _ = ready.send((stream_config.sample_rate.0, stream_config.channels));
    let bridge = AudioClockBridge::new(
        clock,
        AudioClockConfig::from_stream_config(&stream_config, config.queue_capacity),
    )?;
    let (mut ingress, callback) = bridge.split();
    let mut render_callback = callback.into_cpal_callback();
    let callback_volume = volume.clone();
    let callback_muted = muted.clone();

    // Resolving the format is needed to configure the decoder. Starting
    // a live device clock is not: a library window or a silent video may
    // never submit any samples. Leave that endpoint idle until first use.
    let Some(first) = wait_for_audio(&command_rx) else {
        return Ok(());
    };
    let channels = usize::from(stream_config.channels);
    let stream = device
        .build_output_stream(
            &stream_config,
            move |data: &mut [f32], info| {
                render_callback(data, info);
                apply_output_gain(data, &callback_volume, &callback_muted);
                if let Some(writer) = &mut monitor {
                    writer.push(data, channels);
                }
            },
            move |err| {
                eprintln!("cpal output stream error: {err}");
            },
            None,
        )
        .map_err(|err| EngineError::Backend {
            component: "cpal-audio-output",
            message: format!("failed to build output stream: {err}"),
        })?;

    stream.play().map_err(|err| EngineError::Backend {
        component: "cpal-audio-output",
        message: format!("failed to start output stream: {err}"),
    })?;

    let _stream = stream;

    for command in std::iter::once(first).chain(command_rx) {
        match command {
            OutputCommand::Push { chunk, reply } => {
                let _ = reply.send(ingress.push_chunk(chunk));
            }
            OutputCommand::Flush { reply } => {
                let result = if ingress.flush_and_wait(FLUSH_APPLY_TIMEOUT) {
                    Ok(())
                } else {
                    Err(EngineError::Backend {
                        component: "cpal-audio-output",
                        message: "timed out waiting for the audio callback to apply flush"
                            .to_string(),
                    })
                };
                let _ = reply.send(result);
            }
            OutputCommand::Shutdown { reply } => {
                ingress.flush();
                let _ = reply.send(Ok(()));
                return Ok(());
            }
        }
    }
    Ok(())
}

fn wait_for_audio(commands: &Receiver<OutputCommand>) -> Option<OutputCommand> {
    while let Ok(command) = commands.recv() {
        match command {
            OutputCommand::Push { .. } => return Some(command),
            OutputCommand::Flush { reply } => {
                let _ = reply.send(Ok(()));
            }
            OutputCommand::Shutdown { reply } => {
                let _ = reply.send(Ok(()));
                break;
            }
        }
    }
    None
}

/// Applies gain/mute to a rendered callback buffer without affecting the
/// master clock.
fn apply_output_gain(data: &mut [f32], volume: &AtomicU32, muted: &AtomicBool) {
    if muted.load(Ordering::Acquire) {
        data.fill(0.0);
        return;
    }

    let gain = f32::from_bits(volume.load(Ordering::Acquire));
    if gain >= 1.0 {
        return;
    }

    for sample in data.iter_mut() {
        *sample *= gain;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    };

    use super::{CpalAudioOutputSink, OutputCommand, QueuedAudioChunk, apply_output_gain};

    // Missing endpoints are expected on hosted runners. A failed query
    // must leave the next engine free to try again from a fresh thread.
    #[cfg(windows)]
    #[test]
    fn windows_device_queries_survive_the_first_worker_exiting() {
        for _ in 0..3 {
            std::thread::spawn(|| {
                let _ = super::default_output_stream_config();
                let _ = super::list_output_devices();
            })
            .join()
            .unwrap();
        }
    }

    #[test]
    fn silence_never_starts_an_output_stream_and_first_audio_is_preserved() {
        let (tx, rx) = crossbeam_channel::bounded(3);
        let (reply, results) = crossbeam_channel::bounded(3);
        tx.send(OutputCommand::Flush {
            reply: reply.clone(),
        })
        .unwrap();
        tx.send(OutputCommand::Shutdown {
            reply: reply.clone(),
        })
        .unwrap();
        assert!(super::wait_for_audio(&rx).is_none());
        for _ in 0..2 {
            results.try_recv().unwrap().unwrap();
        }
        let chunk = QueuedAudioChunk::from_interleaved_f32(
            crate::core::MediaTime::ZERO,
            48_000,
            2,
            vec![0.25; 4],
        )
        .unwrap();
        tx.send(OutputCommand::Push { chunk, reply }).unwrap();
        let Some(OutputCommand::Push { chunk, .. }) = super::wait_for_audio(&rx) else {
            panic!("lost first chunk");
        };
        assert_eq!(&*chunk.samples, &[0.25; 4]);
        drop(tx);
        assert!(super::wait_for_audio(&rx).is_none());
    }

    #[test]
    fn only_accepted_audio_requires_a_device_flush() {
        let (command_tx, commands) = crossbeam_channel::bounded(1);
        let mut sink = CpalAudioOutputSink {
            command_tx,
            needs_flush: false,
            worker: None,
            volume: Arc::new(AtomicU32::new(1.0_f32.to_bits())),
            muted: Arc::new(AtomicBool::new(false)),
        };
        let worker = std::thread::spawn(move || {
            let OutputCommand::Push { reply, .. } = commands.recv().unwrap() else {
                panic!("flushed before the first sample");
            };
            reply.send(Ok(())).unwrap();
            let OutputCommand::Flush { reply } = commands.recv().unwrap() else {
                panic!("missing flush after push");
            };
            reply.send(Ok(())).unwrap();
        });
        sink.flush_output().unwrap();
        let chunk = QueuedAudioChunk::from_interleaved_f32(
            crate::core::MediaTime::ZERO, 48_000, 2, vec![0.0; 4],
        ).unwrap();
        sink.try_push_chunk(chunk).unwrap();
        sink.flush_output().unwrap();
        worker.join().unwrap();
        sink.flush_output().unwrap();
    }

    #[test]
    fn gain_scales_and_mutes() {
        let volume = Arc::new(AtomicU32::new(0.5_f32.to_bits()));
        let muted = Arc::new(AtomicBool::new(false));
        let mut data = [1.0_f32, -0.5, 0.25];
        apply_output_gain(&mut data, &volume, &muted);
        assert!((data[0] - 0.5).abs() < 1e-6);
        assert!((data[1] + 0.25).abs() < 1e-6);

        muted.store(true, Ordering::SeqCst);
        apply_output_gain(&mut data, &volume, &muted);
        assert!(data.iter().all(|sample| *sample == 0.0));
    }

    #[test]
    fn full_gain_is_a_noop() {
        let volume = Arc::new(AtomicU32::new(1.0_f32.to_bits()));
        let muted = Arc::new(AtomicBool::new(false));
        let mut data = [0.1_f32, -0.2];
        apply_output_gain(&mut data, &volume, &muted);
        assert_eq!(data[0], 0.1);
    }
}
