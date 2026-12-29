//! Optional post-gain output samples. The callback never waits for a reader.
use ringbuf::{
    HeapCons, HeapProd, HeapRb,
    traits::{Consumer, Producer, Split},
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU32, Ordering},
};

/// A bounded stereo feed from this player's device callback. Mono is
/// duplicated, multichannel devices use their first left/right pair.
pub struct OutputMonitor {
    enabled: Arc<AtomicBool>,
    rate: Arc<AtomicU32>,
    samples: HeapCons<[f32; 2]>,
}

pub(crate) struct OutputWriter {
    enabled: Arc<AtomicBool>,
    pub rate: Arc<AtomicU32>,
    samples: HeapProd<[f32; 2]>,
}

impl OutputMonitor {
    pub(crate) fn pair() -> (OutputWriter, Self) {
        let (producer, consumer) = HeapRb::new(8192).split();
        let rate = Arc::new(AtomicU32::new(0));
        let enabled = Arc::new(AtomicBool::new(false));
        (
            OutputWriter {
                rate: rate.clone(),
                enabled: enabled.clone(),
                samples: producer,
            },
            Self {
                rate,
                enabled,
                samples: consumer,
            },
        )
    }

    /// Disabled by default. A slow reader loses samples without delaying audio.
    pub fn enable(&mut self, enabled: bool) {
        self.enabled.store(enabled, Ordering::Release);
        if !enabled {
            self.samples.clear();
        }
    }

    /// Zero before configuration or if the output stream could not start.
    pub fn sample_rate(&self) -> u32 {
        self.rate.load(Ordering::Acquire)
    }

    pub fn read(&mut self, output: &mut [[f32; 2]]) -> usize {
        self.samples.pop_slice(output)
    }
}

impl Drop for OutputMonitor {
    fn drop(&mut self) {
        self.enabled.store(false, Ordering::Release);
    }
}

impl OutputWriter {
    pub(crate) fn push(&mut self, data: &[f32], channels: usize) {
        if !self.enabled.load(Ordering::Acquire) {
            return;
        }
        self.samples.push_iter(
            data.chunks_exact(channels)
                .map(|frame| [frame[0], *frame.get(1).unwrap_or(&frame[0])]),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn monitor_is_opt_in_bounded_and_clears_on_disable() {
        let (mut writer, mut reader) = OutputMonitor::pair();
        let mut out = [[0.0; 2]; 3];
        writer.push(&[1.0], 1);
        assert_eq!(reader.read(&mut out), 0);
        reader.enable(true);
        writer.push(&[0.25], 1);
        writer.push(&[0.5, -0.5, 1.0], 3);
        assert_eq!(reader.read(&mut out), 2);
        assert_eq!(out[..2], [[0.25; 2], [0.5, -0.5]]);
        writer.push(&[0.1; 16384], 1);
        reader.enable(false);
        assert_eq!(reader.read(&mut out), 0);
    }
}
