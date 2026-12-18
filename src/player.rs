//! Ready-made windowed player loop built on the public library API.
//!
//! Consumers can use [`run_windowed`] directly, or treat [`windowed_player_app`]
//! as a reference implementation for wiring the engine into their own winit
//! application.

use std::{
    sync::Arc,
    thread::JoinHandle,
    time::{Duration, Instant},
};

use crate::{
    audio::CpalAudioOutputConfig,
    core::MediaTime,
    demuxer::MediaSource,
    engine::{EngineBuilder, EngineRuntime, PipelineBackends, PlaybackState},
    events::{PlaybackEvent, SubtitleCue},
    renderer::{
        LatestFrameRenderer, LatestFrameSlot, RenderFrame, VulkanPresentConfig,
        VulkanPresentRenderer,
    },
};
use winit::{
    application::ApplicationHandler,
    dpi::PhysicalSize,
    event::{ElementState, WindowEvent},
    event_loop::{ActiveEventLoop, EventLoop, EventLoopProxy},
    keyboard::{KeyCode, PhysicalKey},
    window::{Window, WindowId},
};

#[derive(Debug, Clone, Copy)]
enum AppEvent {
    FrameReady,
}

/// One queued control, processed off the winit event loop.
///
/// `EngineRuntime::seek` synchronously drains and flushes the pipeline
/// before returning, which can take tens of milliseconds (or the flush
/// timeout in pathological cases). Running it on the event-loop thread is
/// what made the arrow keys intermittently freeze the window; `pause()` has
/// the same blocking flush, so Space is routed through the worker too.
///
/// Scrub requests carry a relative step instead of an absolute target: the
/// seek worker folds consecutive steps into one flush chain and computes
/// the target from the clock at execution time, so rapid presses accumulate
/// (five Left presses scrub five steps back in a single seek) instead of
/// repeatedly re-seeking from a stale position.
enum PlayerRequest {
    Scrub { delta_micros: i64 },
    TogglePlayback,
}

/// Executes one queued control on the worker thread. Requests that pile up
/// while a flush chain runs are folded here: consecutive scrub steps merge
/// into a single seek, and a play/pause pressed mid-burst is handled after
/// the seek so it is never swallowed by the fold.
fn handle_player_request(
    runtime: &Arc<EngineRuntime>,
    requests: &crossbeam_channel::Receiver<PlayerRequest>,
    request: PlayerRequest,
) {
    match request {
        PlayerRequest::TogglePlayback => toggle_playback(runtime),
        PlayerRequest::Scrub { delta_micros } => {
            let mut delta_micros = delta_micros;
            let mut pending_toggle = false;
            loop {
                match requests.try_recv() {
                    Ok(PlayerRequest::Scrub { delta_micros: next }) => {
                        delta_micros = delta_micros.saturating_add(next);
                    }
                    Ok(PlayerRequest::TogglePlayback) => pending_toggle = true,
                    Err(crossbeam_channel::TryRecvError::Empty)
                    | Err(crossbeam_channel::TryRecvError::Disconnected) => break,
                }
            }

            // Compute the target at execution time: the clock only
            // re-anchors when the previous seek completes, so an absolute
            // target captured at press time can be stale or duplicated.
            let target = runtime
                .clock()
                .current_pts()
                .saturating_add_micros(delta_micros)
                .max(MediaTime::ZERO);
            let target = runtime
                .media_info()
                .and_then(|info| info.duration())
                .filter(|duration| duration.as_micros() > 0)
                .map(|duration| target.min(duration))
                .unwrap_or(target);

            if let Err(err) = runtime.seek(
                target,
                runtime.playback_state() == PlaybackState::Playing,
            ) {
                eprintln!("seek failed: {err}");
            }

            if pending_toggle {
                toggle_playback(runtime);
            }
        }
    }
}

fn toggle_playback(runtime: &Arc<EngineRuntime>) {
    let result = match runtime.playback_state() {
        PlaybackState::Playing => runtime.pause(),
        PlaybackState::Paused => runtime.play(),
        // Mid-seek (a failed seek parks on `Paused`; a live one cannot be
        // pending here because the worker is sequential) or before load:
        // nothing to toggle.
        _ => return,
    };
    if let Err(err) = result {
        eprintln!("playback command failed: {err}");
    }
}

struct WindowedApp {
    source: MediaSource,
    proxy: EventLoopProxy<AppEvent>,
    shared: LatestFrameSlot,
    events: Option<crossbeam_channel::Receiver<PlaybackEvent>>,
    window: Option<Arc<Window>>,
    renderer: Option<VulkanPresentRenderer>,
    runtime: Option<Arc<EngineRuntime>>,
    seek_requests: Option<crossbeam_channel::Sender<PlayerRequest>>,
    seek_worker: Option<JoinHandle<()>>,
    last_frame: Option<RenderFrame>,
    playing: bool,
    frames_presented: u64,
    last_title_update: Instant,
    /// Cue currently displayed at the playback position (from
    /// `SubtitleCue`/`SubtitleCleared` events), surfaced in the window title.
    active_subtitle: Option<SubtitleCue>,
}

impl WindowedApp {
    fn new(source: MediaSource, proxy: EventLoopProxy<AppEvent>, shared: LatestFrameSlot) -> Self {
        Self {
            source,
            proxy,
            shared,
            events: None,
            window: None,
            renderer: None,
            runtime: None,
            seek_requests: None,
            seek_worker: None,
            last_frame: None,
            playing: false,
            frames_presented: 0,
            last_title_update: Instant::now(),
            active_subtitle: None,
        }
    }

    fn make_renderer(&self) -> LatestFrameRenderer {
        let proxy = self.proxy.clone();
        LatestFrameRenderer::with_slot(self.shared.clone(), move || {
            let _ = proxy.send_event(AppEvent::FrameReady);
        })
    }

    fn initialize(&mut self, event_loop: &ActiveEventLoop) -> Result<(), String> {
        if self.window.is_some() {
            return Ok(());
        }

        let window = Arc::new(
            event_loop
                .create_window(
                    Window::default_attributes()
                        .with_title("Media Playback Engine")
                        .with_inner_size(PhysicalSize::new(1280, 720)),
                )
                .map_err(|err| format!("failed to create window: {err}"))?,
        );

        let renderer = VulkanPresentRenderer::new(window.as_ref(), VulkanPresentConfig::default())
            .map_err(|err| format!("failed to initialize Vulkan presenter: {err}"))?;

        let use_null_audio = std::env::var_os("MEDIA_PLAYBACK_NULL_AUDIO").is_some();

        let runtime = if use_null_audio {
            EngineBuilder::new()
                .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
                .with_renderer(Box::new(self.make_renderer()))
                .build()
                .map_err(|err| format!("failed to initialize playback runtime: {err}"))?
        } else {
            match EngineBuilder::new()
                .with_renderer(Box::new(self.make_renderer()))
                .with_ffmpeg_cpal_audio_output(CpalAudioOutputConfig::default())
                .build()
            {
                Ok(runtime) => runtime,
                Err(audio_err) => {
                    eprintln!(
                        "audio output unavailable ({audio_err}); continuing with silent playback"
                    );
                    EngineBuilder::new()
                        .with_backends(PipelineBackends::ffmpeg_with_null_renderer())
                        .with_renderer(Box::new(self.make_renderer()))
                        .build()
                        .map_err(|err| format!("failed to initialize playback runtime: {err}"))?
                }
            }
        };

        runtime
            .load(self.source.clone())
            .map_err(|err| format!("failed to load '{}': {err}", self.source.uri))?;
        runtime
            .play()
            .map_err(|err| format!("failed to start playback: {err}"))?;

        self.playing = true;
        self.window = Some(window);
        self.renderer = Some(renderer);
        self.events = Some(runtime.subscribe());

        let runtime = Arc::new(runtime);
        let (seek_tx, seek_rx) = crossbeam_channel::bounded::<PlayerRequest>(32);
        let worker_runtime = runtime.clone();
        let worker = std::thread::Builder::new()
            .name("windowed-seek-worker".to_string())
            .spawn(move || {
                while let Ok(request) = seek_rx.recv() {
                    // A panicking worker would silently kill scrubbing (the
                    // UI keeps sending into a disconnected channel); report
                    // and keep serving requests instead.
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        handle_player_request(&worker_runtime, &seek_rx, request);
                    }));
                    if let Err(payload) = outcome {
                        eprintln!("seek worker panicked: {payload:?}");
                    }
                }
            })
            .map_err(|err| format!("failed to spawn seek worker: {err}"))?;

        self.seek_requests = Some(seek_tx);
        self.seek_worker = Some(worker);
        self.runtime = Some(runtime);
        self.update_title();
        self.request_redraw();

        Ok(())
    }

    fn request_redraw(&self) {
        if let Some(window) = &self.window {
            window.request_redraw();
        }
    }

    fn present_latest(&mut self) {
        // Drain worker failure notifications so they surface on stderr.
        if let Some(events) = self.events.as_ref() {
            while let Ok(event) = events.try_recv() {
                match event {
                    PlaybackEvent::WorkerError { worker, message } => {
                        eprintln!("worker '{worker}' failed: {message}");
                    }
                    PlaybackEvent::Ended => {
                        self.playing = false;
                        self.update_title();
                    }
                    // Cues arrive when they become displayable; the runtime
                    // clears the display state itself, so the title just
                    // mirrors the latest transition.
                    PlaybackEvent::SubtitleCue(cue) => {
                        self.active_subtitle = Some(cue);
                        self.update_title();
                    }
                    PlaybackEvent::SubtitleCleared => {
                        self.active_subtitle = None;
                        self.update_title();
                    }
                    _ => {}
                }
            }
        }

        let incoming = self.shared.take();
        let is_new_frame = incoming.is_some();
        if let Some(frame) = incoming {
            self.last_frame = Some(frame);
        }

        let Some(frame) = self.last_frame.as_ref() else {
            return;
        };

        let Some(renderer) = self.renderer.as_mut() else {
            return;
        };

        match renderer.present_frame(frame) {
            Ok(()) => {
                if is_new_frame {
                    self.frames_presented = self.frames_presented.saturating_add(1);
                }
                if self.last_title_update.elapsed() >= Duration::from_millis(500) {
                    self.last_title_update = Instant::now();
                    self.update_title();
                }
            }
            Err(err) => eprintln!("windowed present error: {err}"),
        }
    }

    /// Queues a control for the worker thread. Returns false when the
    /// backlog is full or the worker is gone, so the caller can reflect that
    /// in its optimistic UI state.
    fn send_request(&mut self, request: PlayerRequest) -> bool {
        let Some(seek_tx) = self.seek_requests.as_ref() else {
            return false;
        };

        // Fire-and-forget: the worker folds queued steps, computes the
        // clamped target at execution time, and performs the pipeline
        // flushes so this event-loop thread never blocks on them.
        match seek_tx.try_send(request) {
            Ok(()) => true,
            Err(crossbeam_channel::TrySendError::Full(_)) => {
                eprintln!("playback control backlog full; request dropped");
                false
            }
            Err(crossbeam_channel::TrySendError::Disconnected(_)) => false,
        }
    }

    fn seek_relative(&mut self, delta_micros: i64) {
        self.send_request(PlayerRequest::Scrub { delta_micros });
    }

    /// Stops accepting seeks, waits for the in-flight one, and shuts the
    /// runtime down. Safe to call more than once.
    fn teardown(&mut self) {
        self.seek_requests.take();
        if let Some(worker) = self.seek_worker.take() {
            let _ = worker.join();
        }

        if let Some(runtime) = self.runtime.take() {
            // After the join above the worker no longer holds a clone, so
            // the unwrap succeeds; if it ever fails, the last Arc drop
            // shuts the runtime down via `EngineRuntime::drop`.
            if let Ok(mut runtime) = Arc::try_unwrap(runtime) {
                if let Err(err) = runtime.shutdown() {
                    eprintln!("playback shutdown failed: {err}");
                }
            }
        }

        self.active_subtitle = None;
        self.renderer = None;
        self.window = None;
    }

    fn update_title(&self) {
        let Some(window) = &self.window else {
            return;
        };

        let state = if self.playing { "playing" } else { "paused" };
        // A readable one-line slice of the active cue; bitmap cues carry an
        // image rather than text, so they surface as their placement.
        let subtitle = self
            .active_subtitle
            .as_ref()
            .map(|cue| {
                if let Some(bitmap) = &cue.bitmap {
                    format!(
                        "[bitmap {}x{} @{}x{}]",
                        bitmap.width, bitmap.height, bitmap.x, bitmap.y
                    )
                } else {
                    cue.text.replace('\n', " ␍ ")
                }
            })
            .map(|text| {
                let mut truncated: String = text.chars().take(48).collect();
                if text.chars().count() > 48 {
                    truncated.push('…');
                }
                format!(" | {}", truncated.replace(['|', '\n'], " ").trim())
            })
            .unwrap_or_default();

        window.set_title(&format!(
            "Media Playback Engine | {state} | {} | {} frames{subtitle}",
            self.source.uri, self.frames_presented
        ));
    }

    fn close(&mut self, event_loop: &ActiveEventLoop) {
        self.teardown();
        event_loop.exit();
    }
}

impl Drop for WindowedApp {
    fn drop(&mut self) {
        self.teardown();
    }
}

impl ApplicationHandler<AppEvent> for WindowedApp {
    fn resumed(&mut self, event_loop: &ActiveEventLoop) {
        if let Err(err) = self.initialize(event_loop) {
            eprintln!("{err}");
            event_loop.exit();
        }
    }

    fn user_event(&mut self, _event_loop: &ActiveEventLoop, event: AppEvent) {
        match event {
            AppEvent::FrameReady => self.present_latest(),
        }
    }

    fn window_event(
        &mut self,
        event_loop: &ActiveEventLoop,
        window_id: WindowId,
        event: WindowEvent,
    ) {
        let Some(window) = self.window.as_ref() else {
            return;
        };

        if window.id() != window_id {
            return;
        }

        match event {
            WindowEvent::CloseRequested => self.close(event_loop),
            WindowEvent::Resized(size) => {
                if let Some(renderer) = self.renderer.as_mut() {
                    if let Err(err) = renderer.resize(size.width, size.height) {
                        eprintln!("swapchain resize failed: {err}");
                    }
                }
                self.request_redraw();
            }
            WindowEvent::RedrawRequested => self.present_latest(),
            WindowEvent::KeyboardInput { event, .. } => {
                if event.state != ElementState::Pressed {
                    return;
                }

                match event.physical_key {
                    PhysicalKey::Code(KeyCode::Escape) | PhysicalKey::Code(KeyCode::KeyQ) => {
                        self.close(event_loop);
                    }
                    PhysicalKey::Code(KeyCode::Space) => {
                        let next = !self.playing;
                        if self.send_request(PlayerRequest::TogglePlayback) {
                            self.playing = next;
                            self.update_title();
                        }
                    }
                    PhysicalKey::Code(KeyCode::ArrowRight) => self.seek_relative(5_000_000),
                    PhysicalKey::Code(KeyCode::ArrowLeft) => self.seek_relative(-5_000_000),
                    _ => {}
                }
            }
            _ => {}
        }
    }
}

/// Opens a window and plays `source` end-to-end with audio, using only the
/// library API. Controls: `Space` play/pause, `Left`/`Right` seek -/+5s,
/// `Q`/`Esc` quit.
pub fn run_windowed(source: MediaSource) -> anyhow::Result<()> {
    println!(
        "Windowed playback controls: Space = play/pause | Left/Right = seek -/+5s | Q/Esc = quit"
    );
    let event_loop = EventLoop::<AppEvent>::with_user_event().build()?;
    let proxy = event_loop.create_proxy();
    let mut app = WindowedApp::new(source, proxy, LatestFrameSlot::new());

    event_loop.run_app(&mut app)?;
    Ok(())
}
