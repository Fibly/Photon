use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

use cpal::OutputCallbackInfo;
use ringbuf::{
    HeapCons, HeapProd, HeapRb,
    traits::{Consumer, Observer, Producer, Split},
};

use crate::{
    core::MediaTime,
    error::{EngineError, Result},
};

use super::MasterClock;

#[derive(Debug, Clone, Copy)]
pub struct AudioClockConfig {
    pub sample_rate: u32,
    pub channels: u16,
    pub queue_capacity: usize,
}

impl AudioClockConfig {
    pub fn from_stream_config(config: &cpal::StreamConfig, queue_capacity: usize) -> Self {
        Self {
            sample_rate: config.sample_rate.0,
            channels: config.channels,
            queue_capacity,
        }
    }

    pub fn validate(self) -> Result<()> {
        if self.sample_rate == 0 {
            return Err(EngineError::InvalidAudioConfig {
                reason: "sample_rate must be greater than zero",
            });
        }

        if self.channels == 0 {
            return Err(EngineError::InvalidAudioConfig {
                reason: "channels must be greater than zero",
            });
        }

        if self.queue_capacity == 0 {
            return Err(EngineError::InvalidAudioConfig {
                reason: "queue_capacity must be greater than zero",
            });
        }

        Ok(())
    }
}

impl Default for AudioClockConfig {
    fn default() -> Self {
        Self {
            sample_rate: 48_000,
            channels: 2,
            queue_capacity: 128,
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueuedAudioChunk {
    pub pts: MediaTime,
    pub sample_rate: u32,
    pub channels: u16,
    pub samples: Arc<[f32]>,
}

impl QueuedAudioChunk {
    pub fn from_interleaved_f32(
        pts: MediaTime,
        sample_rate: u32,
        channels: u16,
        samples: Vec<f32>,
    ) -> Result<Self> {
        if sample_rate == 0 {
            return Err(EngineError::InvalidAudioChunk {
                reason: "sample_rate must be greater than zero".to_string(),
            });
        }

        if channels == 0 {
            return Err(EngineError::InvalidAudioChunk {
                reason: "channels must be greater than zero".to_string(),
            });
        }

        let channels = channels as usize;
        if samples.len() % channels != 0 {
            return Err(EngineError::InvalidAudioChunk {
                reason: format!(
                    "sample buffer len {} is not divisible by channels {}",
                    samples.len(),
                    channels
                ),
            });
        }

        Ok(Self {
            pts,
            sample_rate,
            channels: channels as u16,
            samples: Arc::from(samples.into_boxed_slice()),
        })
    }

    pub fn frames(&self) -> usize {
        self.samples.len() / self.channels as usize
    }
}

pub struct AudioClockBridge {
    ingress: AudioClockIngress,
    callback: AudioClockCallback,
}

impl AudioClockBridge {
    pub fn new(clock: Arc<MasterClock>, config: AudioClockConfig) -> Result<Self> {
        config.validate()?;
        let rb = HeapRb::<QueuedAudioChunk>::new(config.queue_capacity);
        let (producer, consumer) = rb.split();
        let flush_generation = Arc::new(AtomicU64::new(0));
        let applied_flush_generation = Arc::new(AtomicU64::new(0));

        Ok(Self {
            ingress: AudioClockIngress {
                config,
                producer,
                flush_generation: flush_generation.clone(),
                applied_flush_generation: applied_flush_generation.clone(),
            },
            callback: AudioClockCallback::new(
                clock,
                config,
                consumer,
                flush_generation,
                applied_flush_generation,
            ),
        })
    }

    pub fn split(self) -> (AudioClockIngress, AudioClockCallback) {
        (self.ingress, self.callback)
    }
}

pub struct AudioClockIngress {
    config: AudioClockConfig,
    producer: HeapProd<QueuedAudioChunk>,
    flush_generation: Arc<AtomicU64>,
    applied_flush_generation: Arc<AtomicU64>,
}

impl AudioClockIngress {
    pub fn push_chunk(&mut self, chunk: QueuedAudioChunk) -> Result<()> {
        if chunk.sample_rate != self.config.sample_rate {
            return Err(EngineError::InvalidAudioChunk {
                reason: format!(
                    "chunk sample_rate {} does not match configured {}",
                    chunk.sample_rate, self.config.sample_rate
                ),
            });
        }

        if chunk.channels != self.config.channels {
            return Err(EngineError::InvalidAudioChunk {
                reason: format!(
                    "chunk channel count {} does not match configured {}",
                    chunk.channels, self.config.channels
                ),
            });
        }

        self.producer
            .try_push(chunk)
            .map_err(|_| EngineError::QueueFull {
                queue: "audio chunk queue",
            })
    }

    pub fn push_interleaved_f32(&mut self, pts: MediaTime, samples: Vec<f32>) -> Result<()> {
        let chunk = QueuedAudioChunk::from_interleaved_f32(
            pts,
            self.config.sample_rate,
            self.config.channels,
            samples,
        )?;
        self.push_chunk(chunk)
    }

    pub fn flush(&self) {
        self.flush_generation.fetch_add(1, Ordering::AcqRel);
    }

    /// Bumps the flush generation and waits until the audio render callback
    /// has applied it. Returns `false` if the callback did not run before
    /// `timeout`.
    ///
    /// The callback owns the ring consumer, so the ring can only be cleared
    /// on the next render callback. Returning from a flush before that point
    /// lets post-flush chunks enter the ring and get wiped by the deferred
    /// clear.
    pub fn flush_and_wait(&self, timeout: Duration) -> bool {
        self.flush();
        let target = self.flush_generation.load(Ordering::Acquire);
        let deadline = Instant::now() + timeout;
        loop {
            if self.applied_flush_generation.load(Ordering::Acquire) >= target {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub fn queued_chunks(&self) -> usize {
        self.producer.occupied_len()
    }

    pub fn vacant_chunks(&self) -> usize {
        self.producer.vacant_len()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AudioRenderStats {
    pub requested_frames: usize,
    pub rendered_frames: usize,
    pub silence_frames: usize,
    pub clock_updated_to: Option<MediaTime>,
}

pub struct AudioClockCallback {
    clock: Arc<MasterClock>,
    config: AudioClockConfig,
    consumer: HeapCons<QueuedAudioChunk>,
    active_chunk: Option<ChunkCursor>,
    last_reported_pts: Option<MediaTime>,
    flush_generation: Arc<AtomicU64>,
    applied_flush_generation: Arc<AtomicU64>,
    seen_flush_generation: u64,
    rate_frac: f64,
}

struct ChunkCursor {
    chunk: QueuedAudioChunk,
    frame_cursor: usize,
}

impl ChunkCursor {
    fn remaining_frames(&self) -> usize {
        self.chunk.frames().saturating_sub(self.frame_cursor)
    }
}

impl AudioClockCallback {
    fn new(
        clock: Arc<MasterClock>,
        config: AudioClockConfig,
        consumer: HeapCons<QueuedAudioChunk>,
        flush_generation: Arc<AtomicU64>,
        applied_flush_generation: Arc<AtomicU64>,
    ) -> Self {
        Self {
            clock,
            config,
            consumer,
            active_chunk: None,
            last_reported_pts: None,
            flush_generation,
            applied_flush_generation,
            seen_flush_generation: 0,
            rate_frac: 0.0,
        }
    }

    pub fn render_interleaved(&mut self, output: &mut [f32]) -> Result<AudioRenderStats> {
        let current_flush_generation = self.flush_generation.load(Ordering::Acquire);
        if current_flush_generation != self.seen_flush_generation {
            self.apply_flush(current_flush_generation);
        }

        let channels = self.config.channels as usize;
        if output.len() % channels != 0 {
            return Err(EngineError::InvalidAudioChunk {
                reason: format!(
                    "audio callback output len {} is not divisible by configured channels {}",
                    output.len(),
                    channels
                ),
            });
        }

        output.fill(0.0);

        // While paused the ring is left untouched so resuming continues from
        // exactly the audio that was buffered, instead of dropping it.
        if self.clock.is_paused() {
            return Ok(AudioRenderStats {
                requested_frames: output.len() / channels,
                rendered_frames: 0,
                silence_frames: output.len() / channels,
                clock_updated_to: None,
            });
        }

        let requested_frames = output.len() / channels;
        let mut rendered_frames = 0usize;
        let mut last_pts = None;

        let rate = self.clock.playback_rate();
        if (rate - 1.0).abs() > 1e-3 {
            return Ok(self.render_rated(output, rate as f64));
        }
        self.rate_frac = 0.0;

        while rendered_frames < requested_frames {
            if self.active_chunk.is_none() {
                self.active_chunk = self.consumer.try_pop().map(|chunk| ChunkCursor {
                    chunk,
                    frame_cursor: 0,
                });
            }

            let Some(cursor) = self.active_chunk.as_mut() else {
                break;
            };

            if cursor.chunk.sample_rate != self.config.sample_rate {
                return Err(EngineError::InvalidAudioChunk {
                    reason: format!(
                        "active chunk sample_rate {} does not match configured {}",
                        cursor.chunk.sample_rate, self.config.sample_rate
                    ),
                });
            }

            if cursor.chunk.channels != self.config.channels {
                return Err(EngineError::InvalidAudioChunk {
                    reason: format!(
                        "active chunk channels {} does not match configured {}",
                        cursor.chunk.channels, self.config.channels
                    ),
                });
            }

            let available_frames = cursor.remaining_frames();
            if available_frames == 0 {
                self.active_chunk = None;
                continue;
            }

            let frames_to_copy = (requested_frames - rendered_frames).min(available_frames);
            let copy_len = frames_to_copy * channels;
            let src_start = cursor.frame_cursor * channels;
            let src_end = src_start + copy_len;
            let dst_start = rendered_frames * channels;
            let dst_end = dst_start + copy_len;

            output[dst_start..dst_end].copy_from_slice(&cursor.chunk.samples[src_start..src_end]);

            cursor.frame_cursor += frames_to_copy;
            rendered_frames += frames_to_copy;
            last_pts = Some(pts_after_frames(
                cursor.chunk.pts,
                cursor.frame_cursor,
                cursor.chunk.sample_rate,
            ));

            if cursor.remaining_frames() == 0 {
                self.active_chunk = None;
            }
        }

        if let Some(pts) = last_pts {
            self.clock.update_from_audio_callback(pts);
            self.last_reported_pts = Some(pts);
        } else if requested_frames > 0 && self.last_reported_pts.is_some() {
            // Starved mid-stream: hold the clock instead of letting the
            // wall-time extrapolation run video ahead of the silence.
            self.clock.freeze();
        }

        Ok(AudioRenderStats {
            requested_frames,
            rendered_frames,
            silence_frames: requested_frames.saturating_sub(rendered_frames),
            clock_updated_to: last_pts,
        })
    }

    /// Variable-speed render: steps through the source at `rate` source
    /// frames per output frame with linear interpolation (pitch follows
    /// speed). The clock is re-anchored to the consumed source position, so
    /// its own rate extrapolation stays consistent.
    fn render_rated(&mut self, output: &mut [f32], rate: f64) -> AudioRenderStats {
        let channels = self.config.channels as usize;
        let requested_frames = output.len() / channels;
        let mut rendered_frames = 0usize;
        let mut last_pts = None;

        while rendered_frames < requested_frames {
            if self.active_chunk.is_none() {
                self.active_chunk = self.consumer.try_pop().map(|chunk| ChunkCursor {
                    chunk,
                    frame_cursor: 0,
                });
            }
            let Some(cursor) = self.active_chunk.as_mut() else {
                break;
            };
            let frames = cursor.chunk.frames();
            if cursor.frame_cursor >= frames {
                self.active_chunk = None;
                continue;
            }

            let a = cursor.frame_cursor;
            let b = (a + 1).min(frames - 1);
            let frac = self.rate_frac as f32;
            for ch in 0..channels {
                let x = cursor.chunk.samples[a * channels + ch];
                let y = cursor.chunk.samples[b * channels + ch];
                output[rendered_frames * channels + ch] = x + (y - x) * frac;
            }
            rendered_frames += 1;

            self.rate_frac += rate;
            let advance = self.rate_frac.floor();
            self.rate_frac -= advance;
            cursor.frame_cursor += advance as usize;
            last_pts = Some(pts_after_frames(
                cursor.chunk.pts,
                cursor.frame_cursor.min(frames),
                cursor.chunk.sample_rate,
            ));
            if cursor.frame_cursor >= frames {
                self.active_chunk = None;
            }
        }

        if let Some(pts) = last_pts {
            self.clock.update_from_audio_callback(pts);
            self.last_reported_pts = Some(pts);
        } else if requested_frames > 0 && self.last_reported_pts.is_some() {
            // Starved mid-stream: hold the clock instead of letting the
            // wall-time extrapolation run video ahead of the silence.
            self.clock.freeze();
        }

        AudioRenderStats {
            requested_frames,
            rendered_frames,
            silence_frames: requested_frames.saturating_sub(rendered_frames),
            clock_updated_to: last_pts,
        }
    }

    pub fn into_cpal_callback(
        mut self,
    ) -> impl FnMut(&mut [f32], &OutputCallbackInfo) + Send + 'static {
        move |output, _info| {
            if let Err(err) = self.render_interleaved(output) {
                output.fill(0.0);
                eprintln!("audio callback render error: {err}");
            }
        }
    }

    pub fn queued_chunks(&self) -> usize {
        self.consumer.occupied_len() + usize::from(self.active_chunk.is_some())
    }

    pub fn last_reported_pts(&self) -> Option<MediaTime> {
        self.last_reported_pts
    }

    fn apply_flush(&mut self, generation: u64) {
        self.active_chunk = None;
        self.consumer.clear();
        self.last_reported_pts = None;
        self.seen_flush_generation = generation;
        self.applied_flush_generation
            .store(generation, Ordering::Release);
    }
}

fn pts_after_frames(start_pts: MediaTime, consumed_frames: usize, sample_rate: u32) -> MediaTime {
    if sample_rate == 0 {
        return start_pts;
    }

    let micros = (consumed_frames as i128 * 1_000_000i128) / sample_rate as i128;
    let micros = micros.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
    start_pts.saturating_add_micros(micros)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use crate::{
        clock::{ClockConfig, MasterClock},
        core::MediaTime,
    };

    use super::{AudioClockBridge, AudioClockConfig};

    #[test]
    fn callback_updates_master_clock_from_rendered_frames() {
        let clock = Arc::new(MasterClock::new(
            MediaTime::from_millis(10),
            ClockConfig::default(),
        ));

        let (mut ingress, mut callback) = AudioClockBridge::new(
            clock.clone(),
            AudioClockConfig {
                sample_rate: 48_000,
                channels: 2,
                queue_capacity: 4,
            },
        )
        .expect("bridge should be created")
        .split();

        ingress
            .push_interleaved_f32(MediaTime::from_millis(1_000), vec![0.5; 4 * 2])
            .expect("chunk should be queued");

        let mut output = vec![0.0_f32; 4 * 2];
        let stats = callback
            .render_interleaved(&mut output)
            .expect("callback render should succeed");

        assert_eq!(stats.requested_frames, 4);
        assert_eq!(stats.rendered_frames, 4);
        assert_eq!(stats.silence_frames, 0);
        assert!(stats.clock_updated_to.is_some());
        assert!(clock.current_pts().as_micros() >= MediaTime::from_millis(1_000).as_micros());
    }

    #[test]
    fn double_rate_consumes_source_twice_as_fast() {
        let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
        clock.set_playback_rate(2.0).unwrap();
        let (mut ingress, mut callback) = AudioClockBridge::new(
            clock,
            AudioClockConfig {
                sample_rate: 48_000,
                channels: 2,
                queue_capacity: 4,
            },
        )
        .unwrap()
        .split();
        ingress
            .push_interleaved_f32(MediaTime::ZERO, vec![0.5; 8 * 2])
            .unwrap();

        let mut output = vec![0.0_f32; 4 * 2];
        let stats = callback.render_interleaved(&mut output).unwrap();
        assert_eq!(stats.rendered_frames, 4);
        // 4 output frames at 2x consume 8 source frames.
        assert_eq!(
            stats.clock_updated_to.unwrap().as_micros(),
            8 * 1_000_000 / 48_000
        );
    }

    #[test]
    fn paused_callback_keeps_queued_audio_and_clock() {
        let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
        clock.pause();
        let (mut ingress, mut callback) = AudioClockBridge::new(
            clock.clone(),
            AudioClockConfig {
                sample_rate: 48_000,
                channels: 2,
                queue_capacity: 4,
            },
        )
        .expect("bridge should be created")
        .split();
        ingress
            .push_interleaved_f32(MediaTime::from_millis(1_000), vec![0.5; 4 * 2])
            .expect("chunk should be queued");

        let mut output = vec![1.0_f32; 4 * 2];
        let stats = callback
            .render_interleaved(&mut output)
            .expect("callback render should succeed");

        assert_eq!(stats.rendered_frames, 0);
        assert!(output.iter().all(|sample| *sample == 0.0));
        assert_eq!(callback.queued_chunks(), 1);
        assert!(clock.current_pts().as_micros() < 1_000_000);
    }

    #[test]
    fn callback_renders_silence_without_queued_chunks() {
        let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
        clock.pause();

        let (_ingress, mut callback) = AudioClockBridge::new(clock, AudioClockConfig::default())
            .expect("bridge should be created")
            .split();
        let mut output = vec![1.0_f32; 6];
        let stats = callback
            .render_interleaved(&mut output)
            .expect("callback render should succeed");

        assert_eq!(stats.rendered_frames, 0);
        assert_eq!(stats.silence_frames, 3);
        assert!(output.iter().all(|sample| *sample == 0.0));
    }

    #[test]
    fn starved_callback_freezes_instead_of_wall_running() {
        let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
        let (mut ingress, mut callback) = AudioClockBridge::new(
            clock.clone(),
            AudioClockConfig {
                sample_rate: 48_000,
                channels: 2,
                queue_capacity: 4,
            },
        )
        .expect("bridge should be created")
        .split();

        ingress
            .push_interleaved_f32(MediaTime::ZERO, vec![0.5; 4 * 2])
            .expect("chunk should be queued");
        let mut output = vec![0.0_f32; 4 * 2];
        callback
            .render_interleaved(&mut output)
            .expect("callback render should succeed");

        // The ring is now empty; later callbacks must hold the clock in
        // place instead of extrapolating on wall time.
        std::thread::sleep(Duration::from_millis(10));
        callback
            .render_interleaved(&mut output)
            .expect("starved callback should succeed");
        let held = clock.current_pts().as_micros();

        std::thread::sleep(Duration::from_millis(5));
        callback
            .render_interleaved(&mut output)
            .expect("starved callback should succeed");
        assert_eq!(clock.current_pts().as_micros(), held);
    }

    #[test]
    fn ingress_reports_backpressure_when_queue_full() {
        let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
        let (mut ingress, _callback) = AudioClockBridge::new(
            clock,
            AudioClockConfig {
                sample_rate: 48_000,
                channels: 2,
                queue_capacity: 1,
            },
        )
        .expect("bridge should be created")
        .split();

        ingress
            .push_interleaved_f32(MediaTime::ZERO, vec![0.0; 2])
            .expect("first push should succeed");
        let err = ingress
            .push_interleaved_f32(MediaTime::from_millis(1), vec![0.0; 2])
            .expect_err("second push should fail when queue is full");
        assert!(err.to_string().contains("queue full"));
    }

    #[test]
    fn synchronous_flush_keeps_post_flush_chunks() {
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
        clock.pause();
        let (mut ingress, mut callback) = AudioClockBridge::new(
            clock,
            AudioClockConfig {
                sample_rate: 48_000,
                channels: 2,
                queue_capacity: 4,
            },
        )
        .expect("bridge should be created")
        .split();

        ingress
            .push_interleaved_f32(MediaTime::from_millis(2_000), vec![0.5; 8])
            .expect("pre-flush chunk should be queued");

        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = stop.clone();
        let worker = std::thread::spawn(move || {
            let mut output = vec![0.0_f32; 8];
            while !worker_stop.load(Ordering::Acquire) {
                callback
                    .render_interleaved(&mut output)
                    .expect("callback render should succeed");
                std::thread::sleep(Duration::from_millis(1));
            }
        });

        assert!(ingress.flush_and_wait(Duration::from_millis(500)));

        // Audio produced after the synchronous flush must survive: the next
        // callbacks must not wipe chunks that arrived after the flush landed.
        ingress
            .push_interleaved_f32(MediaTime::ZERO, vec![0.25; 8])
            .expect("post-flush chunk should be queued");
        std::thread::sleep(Duration::from_millis(10));
        stop.store(true, Ordering::Release);
        worker.join().expect("callback worker should join");
        assert_eq!(ingress.queued_chunks(), 1);
    }

    #[test]
    fn ingress_flush_discards_pending_audio_before_render() {
        let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
        clock.pause();

        let (mut ingress, mut callback) = AudioClockBridge::new(
            clock,
            AudioClockConfig {
                sample_rate: 48_000,
                channels: 2,
                queue_capacity: 4,
            },
        )
        .expect("bridge should be created")
        .split();

        ingress
            .push_interleaved_f32(MediaTime::from_millis(100), vec![0.5; 8])
            .expect("chunk should be queued");
        ingress.flush();

        let mut output = vec![1.0_f32; 8];
        let stats = callback
            .render_interleaved(&mut output)
            .expect("callback render should succeed");

        assert_eq!(stats.rendered_frames, 0);
        assert_eq!(stats.silence_frames, 4);
        assert!(stats.clock_updated_to.is_none());
        assert!(callback.queued_chunks() == 0);
        assert!(output.iter().all(|sample| *sample == 0.0));
    }
}
