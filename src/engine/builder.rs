use std::sync::Arc;

#[cfg(all(feature = "ffmpeg", feature = "audio"))]
use crate::audio::CpalAudioOutputConfig;
use crate::{
    clock::{ClockConfig, MasterClock},
    core::MediaTime,
    error::Result,
    renderer::VideoRenderer,
};

use super::{EngineRuntime, PipelineBackends, RuntimeConfig};

pub struct EngineBuilder {
    start_pts: MediaTime,
    clock_config: ClockConfig,
    runtime_config: RuntimeConfig,
    backends: Option<PipelineBackends>,
    renderer_override: Option<Box<dyn VideoRenderer>>,
    #[cfg(all(feature = "ffmpeg", feature = "audio"))]
    cpal_audio_output: Option<CpalAudioOutputConfig>,
    #[cfg(all(feature = "ffmpeg", feature = "audio"))]
    cpal_audio_device: Option<String>,
    #[cfg(all(feature = "ffmpeg", feature = "audio"))]
    monitor: Option<crate::audio::monitor::OutputWriter>,
}

impl Default for EngineBuilder {
    fn default() -> Self {
        Self {
            start_pts: MediaTime::ZERO,
            clock_config: ClockConfig::default(),
            runtime_config: RuntimeConfig::default(),
            backends: None,
            renderer_override: None,
            #[cfg(all(feature = "ffmpeg", feature = "audio"))]
            cpal_audio_output: None,
            #[cfg(all(feature = "ffmpeg", feature = "audio"))]
            cpal_audio_device: None,
            #[cfg(all(feature = "ffmpeg", feature = "audio"))]
            monitor: None,
        }
    }
}

impl EngineBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_start_pts(mut self, start_pts: MediaTime) -> Self {
        self.start_pts = start_pts;
        self
    }

    pub fn with_clock_config(mut self, clock_config: ClockConfig) -> Self {
        self.clock_config = clock_config;
        self
    }

    pub fn with_runtime_config(mut self, runtime_config: RuntimeConfig) -> Self {
        self.runtime_config = runtime_config;
        self
    }

    pub fn with_backends(mut self, backends: PipelineBackends) -> Self {
        self.backends = Some(backends);
        self
    }

    pub fn with_renderer(mut self, renderer: Box<dyn VideoRenderer>) -> Self {
        self.renderer_override = Some(renderer);
        self
    }

    #[cfg(feature = "ffmpeg")]
    pub fn with_ffmpeg_backends(mut self) -> Self {
        self.backends = Some(PipelineBackends::ffmpeg_with_null_renderer());
        #[cfg(all(feature = "ffmpeg", feature = "audio"))]
        {
            self.cpal_audio_output = None;
            self.cpal_audio_device = None;
        }
        self
    }
    #[cfg(all(feature = "ffmpeg", feature = "audio"))]
    pub fn with_ffmpeg_cpal_audio_output(mut self, output_config: CpalAudioOutputConfig) -> Self {
        self.backends = None;
        self.cpal_audio_output = Some(output_config);
        self.cpal_audio_device = None;
        self
    }

    /// FFmpeg backends with CPAL audio on a named output device
    /// (case-insensitive). Audio is resampled to that device's configuration.
    #[cfg(all(feature = "ffmpeg", feature = "audio"))]
    pub fn with_ffmpeg_cpal_audio_output_on_device(
        mut self,
        device_name: impl Into<String>,
        output_config: CpalAudioOutputConfig,
    ) -> Self {
        self.backends = None;
        self.cpal_audio_output = Some(output_config);
        self.cpal_audio_device = Some(device_name.into());
        self
    }

    /// Attach an optional sample reader to CPAL output. The reader receives
    /// samples at the output device rate and starts disabled.
    #[cfg(all(feature = "ffmpeg", feature = "audio"))]
    pub fn with_output_monitor(mut self) -> (Self, crate::audio::OutputMonitor) {
        let (writer, monitor) = crate::audio::OutputMonitor::pair();
        self.monitor = Some(writer);
        (self, monitor)
    }

    pub fn build(self) -> Result<EngineRuntime> {
        let clock = Arc::new(MasterClock::new(self.start_pts, self.clock_config));
        #[cfg(all(feature = "ffmpeg", feature = "audio"))]
        let mut backends = if let Some(output_config) = self.cpal_audio_output {
            PipelineBackends::cpal_backends(
                self.cpal_audio_device.as_deref(),
                clock.clone(),
                output_config,
                self.monitor,
            )?
        } else {
            self.backends.unwrap_or_else(PipelineBackends::noop)
        };

        #[cfg(not(all(feature = "ffmpeg", feature = "audio")))]
        let mut backends = self.backends.unwrap_or_else(PipelineBackends::noop);

        if let Some(renderer) = self.renderer_override {
            backends.renderer = renderer;
        }

        EngineRuntime::spawn(clock, backends, self.runtime_config)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::EngineBuilder;
    use crate::engine::RuntimeConfig;

    #[test]
    fn builder_spawns_with_default_noop_backends() {
        let mut runtime = EngineBuilder::new()
            .with_runtime_config(RuntimeConfig {
                engine_tick_wait: Duration::from_millis(2),
                renderer_idle_wait: Duration::from_millis(2),
                ..RuntimeConfig::default()
            })
            .build()
            .expect("engine runtime should spawn");

        runtime.shutdown().expect("engine runtime should shutdown");
    }
}
