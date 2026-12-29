//! Display-time subtitle scheduling.
//!
//! Subtitle decoders emit cues as soon as they decode, which can be seconds
//! (or minutes) before the cue's display window opens. This module holds a
//! decoded-cue buffer and publishes [`PlaybackEvent::SubtitleCue`] /
//! [`PlaybackEvent::SubtitleCleared`] against the master clock so consumers
//! observe cues exactly while they are displayable — including after seeks
//! land inside (or outside) a cue's window.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use crossbeam_channel::{Receiver, Sender, after, never, select_biased};

use crate::{
    clock::MasterClock,
    decoder::DecodedSubtitleCue,
    events::{PlaybackEvent, SubtitleCue},
};

/// Longest idle sleep between sync passes. The scheduler normally wakes
/// exactly when the next cue boundary is crossed; the cap bounds how stale a
/// transition can get when the playback rate changes or the clock drifts.
const MAX_SYNC_INTERVAL: Duration = Duration::from_millis(250);
/// Wake slightly before a cue boundary so transitions are not visually late.
const BOUNDARY_EARLY_WAKE: i64 = 2_000; // microseconds
/// Shortest sleep between sync passes when a boundary is imminent.
const MIN_SYNC_INTERVAL: Duration = Duration::from_millis(1);

/// Control messages for the subtitle scheduler worker.
pub(crate) enum SchedulerControl {
    /// The loaded source changed; drop every retained cue and only accept
    /// cues tagged with the new source from now on.
    SetSource {
        source_uri: Arc<str>,
        reply_tx: Sender<crate::error::Result<()>>,
    },
    /// The playback position jumped; re-derive the displayable cue set.
    Seek {
        position_micros: i64,
    },
    Shutdown,
}

/// Shared slot mirroring the cue that is displayable at the playback
/// position, read by [`crate::engine::EngineRuntime::active_subtitle`].
pub(crate) type ActiveSubtitleSlot = Arc<Mutex<Option<SubtitleCue>>>;

/// One display-state transition the scheduler applied.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SubtitleTransition {
    /// A cue became displayable (or replaced the previous displayable set).
    Shown(SubtitleCue),
    /// No cue is displayable anymore.
    Cleared,
}

/// A retained decoded cue, tagged with its insertion order so repeated syncs
/// can compare cue identity without hashing payload bytes.
#[derive(Debug, Clone)]
struct ScheduledCue {
    id: u64,
    cue: SubtitleCue,
    /// Latest end across this cue and all earlier starts. This prefix
    /// maximum lets a backward seek find even a long overlapping cue.
    max_end: i64,
    /// Memory footprint for retention accounting.
    bytes: usize,
}

/// Pure subtitle scheduling state: retains decoded cues for the loaded
/// source and computes the displayable set for a playback position.
///
/// Retention: cues that already ended are kept for backward seeks and
/// evicted oldest-first while the retained set exceeds the byte budget.
/// Cues whose window is still open or upcoming are never evicted.
#[derive(Debug)]
pub(crate) struct SubtitleScheduler {
    source_uri: Option<Arc<str>>,
    cues: VecDeque<ScheduledCue>,
    /// Visible cue IDs and their end times. Reuse both vectors between syncs.
    visible: Vec<(u64, i64)>,
    scratch: Vec<(u64, i64)>,
    active: Option<u64>,
    next_start: Option<i64>,
    next_cue_id: u64,
    retained_bytes: usize,
    history_budget_bytes: usize,
    /// Only cues that ended before the current position can be evicted.
    position_micros: i64,
}

impl SubtitleScheduler {
    pub(crate) fn new(history_budget_bytes: usize) -> Self {
        Self {
            source_uri: None,
            cues: VecDeque::new(),
            visible: Vec::new(),
            scratch: Vec::new(),
            active: None,
            next_start: None,
            next_cue_id: 0,
            retained_bytes: 0,
            history_budget_bytes: history_budget_bytes.max(1),
            position_micros: i64::MIN,
        }
    }

    /// Number of retained cues (expired cues included, bounded by budget).
    #[cfg(test)]
    pub(crate) fn retained_cue_count(&self) -> usize {
        self.cues.len()
    }

    /// Replaces the loaded source, dropping every retained cue.
    pub(crate) fn set_source(&mut self, source_uri: Arc<str>) {
        // A subtitle track switch can reload the same URI.
        self.source_uri = Some(source_uri);
        self.cues.clear();
        self.visible.clear();
        self.active = None;
        self.next_start = None;
        self.position_micros = i64::MIN;
        self.retained_bytes = 0;
    }

    /// Adds a decoded cue. Cues tagged with a stale source are dropped;
    /// duplicates (a reloaded source re-decoding the same packet) collapse
    /// into the retained entry.
    pub(crate) fn insert(&mut self, decoded: DecodedSubtitleCue) {
        let DecodedSubtitleCue {
            source_uri: cue_source,
            cue,
        } = decoded;

        if self
            .source_uri
            .as_ref()
            .is_some_and(|source| *source != cue_source)
        {
            return;
        }

        // The common case is an append. For stragglers, preserve arrival
        // order at equal timestamps and examine only that group for repeats.
        let start = cue.start_micros;
        let mut entry = ScheduledCue {
            id: self.next_cue_id,
            bytes: cue.text.len() + cue.bitmap.as_ref().map_or(0, |b| b.rgba.len()),
            max_end: cue.end_micros,
            cue,
        };
        let bytes = entry.bytes;
        if self
            .cues
            .back()
            .is_none_or(|last| last.cue.start_micros < start)
        {
            if let Some(last) = self.cues.back() {
                entry.max_end = entry.max_end.max(last.max_end);
            }
            self.cues.push_back(entry);
        } else {
            let index = self
                .cues
                .partition_point(|other| other.cue.start_micros <= start);
            if self
                .cues
                .range(..index)
                .rev()
                .take_while(|other| other.cue.start_micros == start)
                .any(|other| other.cue == entry.cue)
            {
                return;
            }
            if index > 0 {
                entry.max_end = entry.max_end.max(self.cues[index - 1].max_end);
            }
            let max_end = entry.max_end;
            self.cues.insert(index, entry);
            for other in self.cues.range_mut(index + 1..) {
                if other.max_end >= max_end {
                    break;
                }
                other.max_end = max_end;
            }
        }
        if start > self.position_micros {
            self.next_start = Some(self.next_start.map_or(start, |next| next.min(start)));
        }
        self.next_cue_id = self.next_cue_id.wrapping_add(1);
        self.retained_bytes += bytes;
        self.evict_expired();
    }

    pub(crate) fn sync(&mut self, position_micros: i64) -> Vec<SubtitleTransition> {
        self.update(position_micros, false)
    }

    /// A seek re-emits the visible set even if its identity didn't change.
    pub(crate) fn seek(&mut self, position_micros: i64) -> Vec<SubtitleTransition> {
        self.update(position_micros, true)
    }

    fn update(&mut self, position: i64, seek: bool) -> Vec<SubtitleTransition> {
        let mut transitions = Vec::new();
        self.scratch.clear();
        let first = self.cues.partition_point(|entry| entry.max_end <= position);
        self.next_start = None;
        let mut last_visible = None;
        for entry in self.cues.range(first..) {
            if entry.cue.start_micros > position {
                self.next_start = Some(entry.cue.start_micros);
                break;
            }
            if entry.cue.end_micros <= position {
                continue;
            }
            let key = (entry.id, entry.cue.end_micros);
            if seek || !self.visible.contains(&key) {
                self.active = Some(entry.id);
                transitions.push(SubtitleTransition::Shown(entry.cue.clone()));
            }
            self.scratch.push(key);
            last_visible = Some(entry);
        }
        if !self.visible.is_empty() && self.scratch.is_empty() {
            self.active = None;
            transitions.push(SubtitleTransition::Cleared);
        } else if self
            .active
            .is_some_and(|id| !self.scratch.iter().any(|key| key.0 == id))
        {
            // A short overlapping cue ended. Restore the previous cue in
            // the single active slot instead of leaving expired text there.
            if let Some(entry) = last_visible {
                self.active = Some(entry.id);
                transitions.push(SubtitleTransition::Shown(entry.cue.clone()));
            }
        }
        std::mem::swap(&mut self.visible, &mut self.scratch);
        self.position_micros = position;
        self.evict_expired();
        transitions
    }

    /// Earliest future start or visible end, without scanning the history.
    pub(crate) fn next_boundary(&self, position_micros: i64) -> Option<i64> {
        let next = if position_micros == self.position_micros {
            self.next_start
        } else {
            let index = self
                .cues
                .partition_point(|entry| entry.cue.start_micros <= position_micros);
            self.cues.get(index).map(|entry| entry.cue.start_micros)
        };
        next.into_iter()
            .chain(
                self.visible
                    .iter()
                    .map(|&(_, end)| end)
                    .filter(|&end| end > position_micros),
            )
            .min()
    }

    fn evict_expired(&mut self) {
        while self.retained_bytes > self.history_budget_bytes
            && self
                .cues
                .front()
                .is_some_and(|entry| entry.cue.end_micros <= self.position_micros)
        {
            let removed = self.cues.pop_front().unwrap();
            self.retained_bytes -= removed.bytes;
        }
        // A removed maximum may leave an overestimate in the prefix. It
        // only widens the search on a backward seek. Every individual end
        // is still checked, and no active or upcoming cue is dropped.
    }
}

/// Worker loop: drains decoded cues, syncs against the playback clock, and
/// publishes display-time events.
///
/// The active-subtitle slot is updated on every transition so
/// [`crate::engine::EngineRuntime::active_subtitle`] can serve the latest
/// displayable cue without racing the event channel.
pub(crate) fn run_subtitle_scheduler(
    cue_rx: Receiver<DecodedSubtitleCue>,
    control_rx: Receiver<SchedulerControl>,
    clock: Arc<MasterClock>,
    active_slot: ActiveSubtitleSlot,
    event_tx: Sender<PlaybackEvent>,
    history_budget_bytes: usize,
) -> crate::error::Result<()> {
    let mut scheduler = SubtitleScheduler::new(history_budget_bytes);
    // When the subtitle decoder exits, replace its receiver to stop
    // waiting on a permanently-ready disconnected channel.
    let mut cue_rx_open = cue_rx;

    loop {
        // Old cues are retained for seeks. Once all of them have ended,
        // wait for input rather than polling the clock for the rest of the film.
        let timer = if scheduler.next_start.is_none() && scheduler.visible.is_empty() {
            never()
        } else {
            after(wake_timeout(
                &scheduler,
                clock.current_pts().as_micros(),
                clock.playback_rate(),
            ))
        };

        select_biased! {
            recv(control_rx) -> message => match message {
                Ok(SchedulerControl::SetSource { source_uri, reply_tx }) => {
                    // The decoder is flushed and the next demuxer has not
                    // started yet. This includes stale same-URI track cues.
                    while cue_rx_open.try_recv().is_ok() {}
                    scheduler.set_source(source_uri);
                    if active_slot.lock().is_ok_and(|mut slot| slot.take().is_some()) {
                        let _ = event_tx.send(PlaybackEvent::SubtitleCleared);
                    }
                    let _ = reply_tx.send(Ok(()));
                }
                Ok(SchedulerControl::Seek { position_micros }) => {
                    let transitions = scheduler.seek(position_micros);
                    apply_transitions(&active_slot, &event_tx, transitions);
                }
                Ok(SchedulerControl::Shutdown) | Err(_) => return Ok(()),
            },
            recv(cue_rx_open) -> message => match message {
                Ok(decoded) => {
                    scheduler.insert(decoded);
                    let position = clock.current_pts().as_micros();
                    let transitions = scheduler.sync(position);
                    apply_transitions(&active_slot, &event_tx, transitions);
                }
                // The subtitle decoder exited; keep servicing control
                // messages until the runtime shuts down.
                Err(_) => cue_rx_open = never(),
            },
            recv(timer) -> _ => {
                let position = clock.current_pts().as_micros();
                let transitions = scheduler.sync(position);
                apply_transitions(&active_slot, &event_tx, transitions);
            }
        }
    }
}

/// Mirrors each transition into the shared slot and the event channel.
fn apply_transitions(
    active_slot: &ActiveSubtitleSlot,
    event_tx: &Sender<PlaybackEvent>,
    transitions: Vec<SubtitleTransition>,
) {
    for transition in transitions {
        match transition {
            SubtitleTransition::Shown(cue) => {
                if let Ok(mut slot) = active_slot.lock() {
                    *slot = Some(cue.clone());
                }
                let _ = event_tx.send(PlaybackEvent::SubtitleCue(cue));
            }
            SubtitleTransition::Cleared => {
                if let Ok(mut slot) = active_slot.lock() {
                    *slot = None;
                }
                let _ = event_tx.send(PlaybackEvent::SubtitleCleared);
            }
        }
    }
}

/// Sleep until the next cue boundary (minus a small early-wake margin), or
/// the idle cap when no cue is pending.
fn wake_timeout(scheduler: &SubtitleScheduler, position_micros: i64, rate: f32) -> Duration {
    let Some(boundary) = scheduler.next_boundary(scheduler.position_micros) else {
        return MAX_SYNC_INTERVAL;
    };

    let until_boundary = boundary
        .saturating_sub(BOUNDARY_EARLY_WAKE)
        .saturating_sub(position_micros)
        .max(0);
    Duration::from_micros((until_boundary as f64 / f64::from(rate)) as u64)
        .clamp(MIN_SYNC_INTERVAL, MAX_SYNC_INTERVAL)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::{SubtitleScheduler, SubtitleTransition};
    use crate::{decoder::DecodedSubtitleCue, events::SubtitleBitmap, events::SubtitleCue};

    fn source() -> Arc<str> {
        Arc::from("sample.mp4")
    }

    fn text_cue(start_micros: i64, end_micros: i64, text: &str) -> DecodedSubtitleCue {
        DecodedSubtitleCue {
            source_uri: source(),
            cue: SubtitleCue::text(start_micros, end_micros, text),
        }
    }

    fn text_cue_from(
        source_uri: &str,
        start_micros: i64,
        end_micros: i64,
        text: &str,
    ) -> DecodedSubtitleCue {
        DecodedSubtitleCue {
            source_uri: Arc::from(source_uri),
            cue: SubtitleCue::text(start_micros, end_micros, text),
        }
    }

    fn bitmap_cue(start_micros: i64, end_micros: i64, pixels: usize) -> DecodedSubtitleCue {
        DecodedSubtitleCue {
            source_uri: source(),
            cue: SubtitleCue::bitmap(
                start_micros,
                end_micros,
                SubtitleBitmap {
                    rgba: Arc::from(vec![0u8; pixels * 4].into_boxed_slice()),
                    width: 1,
                    height: pixels as u32,
                    x: 0,
                    y: 0,
                },
            ),
        }
    }

    fn shown(transitions: &[SubtitleTransition]) -> Vec<&SubtitleCue> {
        transitions
            .iter()
            .filter_map(|transition| match transition {
                SubtitleTransition::Shown(cue) => Some(cue),
                SubtitleTransition::Cleared => None,
            })
            .collect()
    }

    /// Measure insertion and non-sequential access to a retained subtitle
    /// track. Media decode, rendering and wall-clock waits are excluded.
    #[test]
    #[ignore = "run with --release and --nocapture"]
    fn benchmark_subtitle_timeline() {
        use std::time::Instant;
        let mut scheduler = SubtitleScheduler::new(4 * 1024 * 1024);
        scheduler.set_source(source());
        let cues: Vec<_> = (0..10_000)
            .map(|i| {
                let start = i * 1_000_000;
                text_cue(start, start + 750_000, &format!("Synthetic cue {i}"))
            })
            .collect();
        let start = Instant::now();
        for cue in cues {
            scheduler.insert(cue);
        }
        let build = start.elapsed();
        assert_eq!(scheduler.retained_cue_count(), 10_000);
        let mut timings = Vec::new();
        for i in 0..1_100 {
            let pos = (i * 7919 % 10_000) * 1_000_000;
            let start = Instant::now();
            let transitions = scheduler.seek(pos);
            let boundary = scheduler.next_boundary(pos);
            let elapsed = start.elapsed();
            assert_eq!(shown(&transitions)[0].start_micros, pos);
            assert_eq!(boundary, Some(pos + 750_000));
            if i >= 100 {
                timings.push(elapsed.as_secs_f64() * 1000.0);
            }
        }
        timings.sort_by(f64::total_cmp);
        eprintln!(
            "10k cues insert {:.6} ms, seek + boundary median {:.6} ms, p95 {:.6} ms",
            build.as_secs_f64() * 1000.0,
            timings[499],
            timings[949]
        );
    }

    #[test]
    fn overlapping_out_of_order_cues_match_a_linear_scan_across_seeks() {
        let mut scheduler = SubtitleScheduler::new(1_000_000);
        scheduler.set_source(source());
        let mut reference = Vec::new();
        for i in 0..300 {
            let start = (i * 79 % 97) * 10;
            let end = start + 10 + ((i * 11) % 67);
            let cue = text_cue(start, end, &format!("cue-{i}"));
            reference.push(cue.cue.clone());
            scheduler.insert(cue);
        }
        reference.sort_by_key(|cue| cue.start_micros);
        for i in 0..1_100 {
            let position = (i * 157 % 1_100) - 25;
            let expected: Vec<_> = reference
                .iter()
                .filter(|cue| cue.start_micros <= position && position < cue.end_micros)
                .collect();
            let boundary = reference
                .iter()
                .flat_map(|cue| [cue.start_micros, cue.end_micros])
                .filter(|&time| time > position)
                .min();
            assert_eq!(shown(&scheduler.seek(position)), expected);
            assert_eq!(scheduler.next_boundary(position), boundary);
            assert!(scheduler.sync(position).is_empty());
        }
    }

    #[test]
    fn overlapping_cues_restore_the_remaining_picture() {
        let mut scheduler = SubtitleScheduler::new(1000);
        scheduler.insert(text_cue(0, 125, "background"));
        scheduler.insert(text_cue(10, 50, "foreground"));
        assert_eq!(shown(&scheduler.sync(10)).len(), 2);
        assert_eq!(shown(&scheduler.sync(50))[0].text, "background");
        assert_eq!(scheduler.sync(125), [SubtitleTransition::Cleared]);
    }

    #[test]
    fn source_changes_and_backward_seeks_reset_the_eviction_position() {
        let mut scheduler = SubtitleScheduler::new(1);
        scheduler.set_source(Arc::from("first.mp4"));
        scheduler.sync(999);
        scheduler.set_source(source());
        scheduler.insert(text_cue(0, 20, "second"));
        assert_eq!(shown(&scheduler.sync(10))[0].text, "second");
        scheduler.sync(100);
        assert_eq!(scheduler.retained_cue_count(), 0);
        scheduler.seek(0);
        scheduler.insert(text_cue(0, 20, "reloaded"));
        assert_eq!(shown(&scheduler.sync(10))[0].text, "reloaded");
    }

    #[test]
    fn different_bitmap_contents_at_the_same_timestamp_are_not_duplicates() {
        let mut scheduler = SubtitleScheduler::new(1024);
        scheduler.insert(bitmap_cue(5, 10, 1));
        let mut different = bitmap_cue(5, 10, 1);
        different.cue.bitmap.as_mut().unwrap().rgba = Arc::from([255, 0, 0, 255]);
        scheduler.insert(different);
        assert_eq!(shown(&scheduler.sync(5)).len(), 2);
    }

    #[test]
    fn wake_delay_tracks_speed_and_crossed_boundaries() {
        let mut scheduler = SubtitleScheduler::new(1024);
        scheduler.insert(text_cue(102_000, 300_000, "about to show"));
        scheduler.sync(0);
        assert_eq!(super::wake_timeout(&scheduler, 0, 2.0).as_micros(), 50_000);
        assert_eq!(super::wake_timeout(&scheduler, 0, 0.5).as_micros(), 200_000);
        assert_eq!(
            super::wake_timeout(&scheduler, 105_000, 1.0),
            super::MIN_SYNC_INTERVAL
        );
    }

    #[test]
    fn cues_are_emitted_inside_their_window_only() {
        let mut scheduler = SubtitleScheduler::new(1024);
        scheduler.set_source(source());
        scheduler.insert(text_cue(1_000_000, 2_000_000, "hello"));

        assert!(shown(&scheduler.sync(500_000)).is_empty());
        assert_eq!(
            shown(&scheduler.sync(1_000_000)),
            [&SubtitleCue::text(1_000_000, 2_000_000, "hello")]
        );
        // Still displayed: no new transition.
        assert!(shown(&scheduler.sync(1_500_000)).is_empty());
        // Window ends: cleared.
        assert_eq!(scheduler.sync(2_000_000), vec![SubtitleTransition::Cleared]);
    }

    #[test]
    fn seek_restarts_the_displayable_set() {
        let mut scheduler = SubtitleScheduler::new(1024);
        scheduler.set_source(source());
        scheduler.insert(text_cue(0, 2_000_000, "straddles"));
        assert_eq!(
            shown(&scheduler.sync(0)),
            [&SubtitleCue::text(0, 2_000_000, "straddles")]
        );

        // Seek forward past the cue: cleared.
        assert_eq!(scheduler.seek(3_000_000), vec![SubtitleTransition::Cleared]);

        // Seek backward into the cue's window: re-shown (retained).
        assert_eq!(
            shown(&scheduler.seek(1_000_000)),
            [&SubtitleCue::text(0, 2_000_000, "straddles")]
        );
    }

    #[test]
    fn switching_tracks_in_the_same_file_clears_both_the_active_slot_and_the_display() {
        use super::{SchedulerControl, run_subtitle_scheduler};
        use crate::{
            clock::{ClockConfig, MasterClock},
            core::MediaTime,
            events::PlaybackEvent,
        };
        use crossbeam_channel::unbounded;
        use std::{sync::Mutex, time::Duration};

        let (cues, cue_rx) = unbounded();
        let (control, control_rx) = unbounded();
        let (events, event_rx) = unbounded();
        let slot = Arc::new(Mutex::new(None));
        let active = slot.clone();
        let worker = std::thread::spawn(move || {
            let clock = Arc::new(MasterClock::new(MediaTime::ZERO, ClockConfig::default()));
            clock.pause();
            run_subtitle_scheduler(cue_rx, control_rx, clock, active, events, 1024).unwrap();
        });
        let wait = Duration::from_secs(5);
        let reset = || {
            let (reply_tx, reply_rx) = unbounded();
            control
                .send(SchedulerControl::SetSource {
                    source_uri: source(),
                    reply_tx,
                })
                .unwrap();
            reply_rx.recv_timeout(wait).unwrap().unwrap();
        };
        reset();
        cues.send(text_cue(0, 1_000_000, "first")).unwrap();
        assert!(matches!(event_rx.recv_timeout(wait).unwrap(),
            PlaybackEvent::SubtitleCue(cue) if cue.text == "first"));
        reset();
        assert!(matches!(
            event_rx.recv_timeout(wait).unwrap(),
            PlaybackEvent::SubtitleCleared
        ));
        assert!(slot.lock().unwrap().is_none());
        control
            .send(SchedulerControl::Seek { position_micros: 0 })
            .unwrap();
        cues.send(text_cue(0, 1_000_000, "second")).unwrap();
        assert!(matches!(event_rx.recv_timeout(wait).unwrap(),
            PlaybackEvent::SubtitleCue(cue) if cue.text == "second"));
        control.send(SchedulerControl::Shutdown).unwrap();
        worker.join().unwrap();
    }

    #[test]
    fn stale_source_cues_are_dropped() {
        let mut scheduler = SubtitleScheduler::new(1024);
        scheduler.set_source(Arc::from("first.mp4"));
        scheduler.insert(text_cue_from("first.mp4", 0, 1_000_000, "from first"));

        scheduler.set_source(Arc::from("second.mp4"));
        assert_eq!(scheduler.retained_cue_count(), 0);

        // A cue still in flight from the previous source must be dropped.
        scheduler.insert(text_cue_from("first.mp4", 0, 1_000_000, "from first again"));
        assert_eq!(scheduler.retained_cue_count(), 0);
        assert!(shown(&scheduler.sync(0)).is_empty());

        scheduler.insert(text_cue_from("second.mp4", 0, 1_000_000, "from second"));
        assert_eq!(scheduler.retained_cue_count(), 1);
    }

    #[test]
    fn duplicate_cues_collapse() {
        let mut scheduler = SubtitleScheduler::new(1024);
        scheduler.set_source(source());
        scheduler.insert(text_cue(0, 1_000_000, "same"));
        scheduler.insert(text_cue(0, 1_000_000, "same"));
        assert_eq!(scheduler.retained_cue_count(), 1);
        assert_eq!(shown(&scheduler.sync(0)).len(), 1);
    }

    #[test]
    fn budget_eviction_drops_oldest_expired_cues() {
        let mut scheduler = SubtitleScheduler::new(1_000);
        scheduler.set_source(source());

        // 1000 bytes of text each.
        let text = "x".repeat(1_000);
        scheduler.insert(text_cue(0, 100, &text));
        scheduler.insert(text_cue(100, 200, &text));
        scheduler.insert(text_cue(200, 300, &text));
        scheduler.sync(0);
        assert_eq!(scheduler.retained_cue_count(), 3);

        // At 250ms the first two cues have expired and the budget (one cue)
        // evicts them oldest-first; the displayed third one is untouched.
        scheduler.sync(250);
        assert_eq!(scheduler.retained_cue_count(), 1);
    }

    #[test]
    fn upcoming_and_active_cues_are_never_evicted() {
        let mut scheduler = SubtitleScheduler::new(1);
        scheduler.set_source(source());

        let text = "y".repeat(2_000);
        scheduler.insert(text_cue(10_000_000, 20_000_000, &text));
        scheduler.sync(0);
        assert_eq!(scheduler.retained_cue_count(), 1);
        assert_eq!(scheduler.next_boundary(0), Some(10_000_000));
    }

    #[test]
    fn bitmap_payloads_are_retained_within_budget() {
        let mut scheduler = SubtitleScheduler::new(8_192);
        scheduler.set_source(source());

        for index in 0..4 {
            scheduler.insert(bitmap_cue(index * 1_000_000, (index + 1) * 1_000_000, 512));
        }
        scheduler.sync(0);
        // Expired ones evicted first while the budget holds; nothing newer
        // than the position may ever be dropped.
        assert!(scheduler.retained_cue_count() >= 1);
        assert!(scheduler.retained_cue_count() <= 4);
    }
}
