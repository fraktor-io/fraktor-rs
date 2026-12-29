// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Shared state between `EffectorHost` and `EventSourcedEffector` handles for one incarnation.

use alloc::{collections::VecDeque, sync::Arc, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::{actor::scheduler::Cancellable, sync::Arc as KernelArc};
use fraktor_actor_typed_kernel::{behavior::Behavior, stash::EffectorUnstash};
use spin::Mutex;

use crate::{
  internal::{BehaviorSetup, EffectorPhaseState, Input, PersistContinuation, SharedStash, SnapshotAfterPersist},
  EffectorError,
};

#[cfg(test)]
#[path = "effector_cell_test.rs"]
mod tests;

/// Completed write or snapshot batch handed back to `EffectorHost` to drive snapshotting or
/// post-persist side effects.
pub(crate) type CompletedPersist<E, M> = (SnapshotAfterPersist, Vec<E>, Option<PersistContinuation<E, M>>);

/// The events and the callback that waited for a snapshot.
pub(crate) type DeferredEffects<E, M> = (Vec<E>, Option<PersistContinuation<E, M>>);

/// Outcome of admitting an incoming input into the effector cell.
pub(crate) enum AdmitOutcome<M: 'static> {
  /// Handle `input` immediately with the currently installed user behavior.
  Handle(Input<M>, Behavior<M>),
  /// `input` was stashed in `SharedStash`.
  Stashed,
  /// The host applies the configured overflow strategy to the rejected input.
  Overflow(Input<M>),
  /// A stop was already requested during a busy phase; treat `input` as unhandled.
  Unhandled(Input<M>),
  /// Incarnation is stopped/failed; discard `input`.
  Discard(Input<M>),
}

/// Recovery owns the state until a signal or the running behavior needs to borrow it.
enum CellState<S> {
  Recovering(S),
  Shared(Arc<S>),
  Absent,
}

struct CellMeta<E, M: 'static> {
  phase: EffectorPhaseState<E, M>,
  /// The number of the state, from which a write and a snapshot take theirs.
  seq_nr: u64,
  /// The number that the handlers read (`_currentSequenceNumber`, `Running.scala:255-256`). There is
  /// none before the replay of the events (`ReplayingEvents.scala:91`).
  current_seq_nr: Option<u64>,
  current: Option<Behavior<M>>,
  unstashes: Vec<EffectorUnstash>,
  holding_recovery_permit: bool,
  received_poison_pill: bool,
  retention_in_progress: bool,
  recovery_timer: Option<KernelArc<dyn Cancellable>>,
  recovery_generation: u64,
}

/// Incarnation state shared between [`EffectorHost`](crate::internal::EffectorHost) and
/// [`EventSourcedEffector`](crate::EventSourcedEffector) handles.
///
/// The host owns the cell strongly and handles reference it weakly. `state` lives in a separate
/// mutex from `meta`. A replay step takes ownership and readers share a handle, so user code
/// always runs outside the lock.
/// During a write `state` remains the confirmed value until `updated_state` is committed.
pub(crate) struct EffectorCell<S, E, M: 'static> {
  pub(crate) setup: BehaviorSetup<S, E>,
  pub(crate) stash: Arc<SharedStash<M>>,
  state: Mutex<CellState<S>>,
  updated_state: Mutex<Option<S>>,
  meta: Mutex<CellMeta<E, M>>,
}

impl<E, M: 'static> CellMeta<E, M> {
  /// Moves the state to `seq_nr`, together with the number that the handlers read.
  const fn move_to(&mut self, seq_nr: u64) {
    self.seq_nr = seq_nr;
    self.current_seq_nr = Some(seq_nr);
  }
}

impl<S, E, M: 'static> EffectorCell<S, E, M> {
  pub(crate) fn new(setup: BehaviorSetup<S, E>, stash: Arc<SharedStash<M>>, initial_state: S) -> Self {
    let meta = CellMeta {
      phase: EffectorPhaseState::RequestingRecoveryPermit,
      seq_nr: 0,
      current_seq_nr: None,
      current: None,
      unstashes: Vec::new(),
      holding_recovery_permit: false,
      received_poison_pill: false,
      retention_in_progress: false,
      recovery_timer: None,
      recovery_generation: 0,
    };
    Self {
      setup,
      stash,
      state: Mutex::new(CellState::Recovering(initial_state)),
      updated_state: Mutex::new(None),
      meta: Mutex::new(meta),
    }
  }

  /// Returns the committed state. It stays in the cell, so a reader on another thread neither hides
  /// it nor puts an old one back, and no lock is held while user code reads it.
  pub(crate) fn state(&self) -> Option<Arc<S>> {
    let mut guard = self.state.lock();
    if let CellState::Shared(shared) = &*guard {
      return Some(Arc::clone(shared));
    }
    let CellState::Recovering(state) = mem::replace(&mut *guard, CellState::Absent) else {
      return None;
    };
    let shared = Arc::new(state);
    *guard = CellState::Shared(Arc::clone(&shared));
    Some(shared)
  }

  /// A signal may have borrowed the state between events. It returns before the next
  /// mailbox turn, and the effector handle is only published after recovery.
  pub(crate) fn take_for_replay(&self) -> Option<S> {
    let previous = mem::replace(&mut *self.state.lock(), CellState::Absent);
    match previous {
      | CellState::Recovering(state) => Some(state),
      | CellState::Shared(shared) => match Arc::try_unwrap(shared) {
        | Ok(state) => Some(state),
        | Err(shared) => {
          self.store_state(CellState::Shared(shared));
          None
        },
      },
      | CellState::Absent => None,
    }
  }

  pub(crate) fn store_recovering_state(&self, state: S) {
    self.store_state(CellState::Recovering(state));
  }

  fn replace_state(&self, new_state: S) {
    self.store_state(CellState::Shared(Arc::new(new_state)));
  }

  /// Drop the old state outside the lock, including when replacing it with a snapshot.
  fn store_state(&self, state: CellState<S>) {
    let previous = mem::replace(&mut *self.state.lock(), state);
    drop(previous);
  }

  /// Keeps the state with the events of the write that just began. Until the journal has confirmed
  /// them, everyone else sees the state before them (`Running.scala:719-722,731-734`).
  pub(crate) fn hold_updated_state(&self, state: S) {
    let previous = self.updated_state.lock().replace(state);
    drop(previous);
  }

  /// Takes the state with the events of the write that failed.
  pub(crate) fn take_updated_state(&self) -> Option<S> {
    self.updated_state.lock().take()
  }

  /// Makes the state with the confirmed events visible (`Running.scala:815`).
  pub(crate) fn publish_updated_state(&self) {
    if let Some(state) = self.take_updated_state() {
      self.replace_state(state);
    }
  }

  pub(crate) fn seq_nr(&self) -> u64 {
    self.meta.lock().seq_nr
  }

  pub(crate) fn current_seq_nr(&self) -> Option<u64> {
    self.meta.lock().current_seq_nr
  }

  /// Moves the number that the handlers read, and leaves the one of the state. A write moves it to each
  /// event before the event handler runs, and a failure does not take it back (`Running.scala:544,617`).
  pub(crate) fn set_current_seq_nr(&self, seq_nr: u64) {
    self.meta.lock().current_seq_nr = Some(seq_nr);
  }

  /// Gives the handlers the number of the state again, unless a write or a snapshot is open
  /// (`Running.scala:258-262`).
  pub(crate) fn settle_seq_nr(&self) {
    let mut meta = self.meta.lock();
    if matches!(meta.phase, EffectorPhaseState::HandlingCommands) {
      meta.current_seq_nr = Some(meta.seq_nr);
    }
  }

  pub(crate) fn current(&self) -> Option<Behavior<M>> {
    self.meta.lock().current.clone()
  }

  pub(crate) fn set_current(&self, behavior: Behavior<M>) {
    let previous = self.meta.lock().current.replace(behavior);
    drop(previous);
  }

  pub(crate) fn is_recovering(&self) -> bool {
    self.meta.lock().phase.lifecycle().is_recovering()
  }

  pub(crate) fn is_running(&self) -> bool {
    self.meta.lock().phase.lifecycle().is_running()
  }

  pub(crate) fn catches_teardown_failure(&self) -> bool {
    self.meta.lock().phase.lifecycle().catches_teardown_failure()
  }

  pub(crate) fn is_persisting_events(&self) -> bool {
    matches!(self.meta.lock().phase, EffectorPhaseState::PersistingEvents { .. })
  }

  pub(crate) fn is_replaying_events(&self) -> bool {
    matches!(self.meta.lock().phase, EffectorPhaseState::ReplayingEvents { .. })
  }

  pub(crate) fn is_replaying_snapshot(&self) -> bool {
    matches!(self.meta.lock().phase, EffectorPhaseState::ReplayingSnapshot)
  }

  pub(crate) fn has_failed(&self) -> bool {
    matches!(self.meta.lock().phase, EffectorPhaseState::Stopped(_))
  }

  pub(crate) fn ensure_ready(&self) -> Result<(), EffectorError> {
    if matches!(self.meta.lock().phase, EffectorPhaseState::HandlingCommands) {
      Ok(())
    } else {
      Err(EffectorError::NotReady)
    }
  }

  pub(crate) fn mark_poison_pill(&self) {
    self.meta.lock().received_poison_pill = true;
  }

  pub(crate) fn received_poison_pill(&self) -> bool {
    self.meta.lock().received_poison_pill
  }

  pub(crate) fn take_holding_permit(&self) -> bool {
    let mut meta = self.meta.lock();
    mem::replace(&mut meta.holding_recovery_permit, false)
  }

  pub(crate) fn is_retention_in_progress(&self) -> bool {
    self.meta.lock().retention_in_progress
  }

  pub(crate) fn set_retention_in_progress(&self, in_progress: bool) {
    self.meta.lock().retention_in_progress = in_progress;
  }

  /// Advances timer generation, cancels any previous recovery timer, and installs the new one.
  pub(crate) fn next_recovery_generation(&self) -> u64 {
    let mut meta = self.meta.lock();
    if let Some(old) = meta.recovery_timer.take() {
      old.cancel();
    }
    meta.recovery_generation += 1;
    meta.recovery_generation
  }

  pub(crate) fn set_recovery_timer(&self, generation: u64, timer: KernelArc<dyn Cancellable>) {
    let mut meta = self.meta.lock();
    if meta.recovery_generation == generation {
      if let Some(old) = meta.recovery_timer.replace(timer) {
        old.cancel();
      }
    } else {
      timer.cancel();
    }
  }

  pub(crate) fn cancel_recovery_timer(&self) {
    let old = {
      let mut meta = self.meta.lock();
      meta.recovery_generation += 1;
      meta.recovery_timer.take()
    };
    if let Some(timer) = old {
      timer.cancel();
    }
  }

  pub(crate) fn is_current_timer_generation(&self, generation: u64) -> bool {
    self.meta.lock().recovery_generation == generation
  }

  /// Transitions Phase 1 (`RequestingRecoveryPermit`) -> Phase 2 (`ReplayingSnapshot`).
  pub(crate) fn enter_replaying_snapshot(&self) -> bool {
    let mut meta = self.meta.lock();
    if !matches!(meta.phase, EffectorPhaseState::RequestingRecoveryPermit) {
      return false;
    }
    meta.holding_recovery_permit = true;
    meta.phase = EffectorPhaseState::ReplayingSnapshot;
    true
  }

  /// Transitions Phase 2 (`ReplayingSnapshot`) -> Phase 3 (`ReplayingEvents`).
  pub(crate) fn enter_replaying_events(&self, seq_nr: u64) -> bool {
    let mut meta = self.meta.lock();
    if !matches!(meta.phase, EffectorPhaseState::ReplayingSnapshot) {
      return false;
    }
    meta.move_to(seq_nr);
    meta.phase = EffectorPhaseState::ReplayingEvents { events_replayed: 0, event_seen_in_interval: false };
    true
  }

  /// Records the sequence number of a delivered journal message in Phase 3, even if the event
  /// adapter filters it out. Only an applied event or a finished batch is progress for the recovery
  /// timeout (`ReplayingEvents.scala:145-200`).
  pub(crate) fn mark_replayed_message(&self, seq_nr: u64) {
    self.meta.lock().move_to(seq_nr);
  }

  /// Records a replayed event in Phase 3 (`ReplayingEvents`).
  pub(crate) fn record_replayed_event(&self, seq_nr: u64) {
    let mut meta = self.meta.lock();
    meta.move_to(seq_nr);
    if let EffectorPhaseState::ReplayingEvents { events_replayed, event_seen_in_interval } = &mut meta.phase {
      *events_replayed += 1;
      *event_seen_in_interval = true;
    }
  }

  /// Marks replay progress when a `ReplayBatchReady` arrives.
  pub(crate) fn mark_event_seen(&self) {
    let mut meta = self.meta.lock();
    if let EffectorPhaseState::ReplayingEvents { event_seen_in_interval, .. } = &mut meta.phase {
      *event_seen_in_interval = true;
    }
  }

  /// Checks and resets `event_seen_in_interval` on a repeating replay tick.
  /// Returns `true` if progress was seen since the last tick, `false` if replay timed out.
  pub(crate) fn check_and_reset_replay_progress(&self) -> Option<bool> {
    let mut meta = self.meta.lock();
    if let EffectorPhaseState::ReplayingEvents { event_seen_in_interval, .. } = &mut meta.phase {
      let seen = *event_seen_in_interval;
      *event_seen_in_interval = false;
      Some(seen)
    } else {
      None
    }
  }

  /// Completes Phase 3 (`ReplayingEvents`) and returns `(highest_seq_nr, events_replayed)`.
  pub(crate) fn finish_replaying_events(&self, highest_journal_seq_nr: u64) -> Option<(u64, u64)> {
    let mut meta = self.meta.lock();
    let EffectorPhaseState::ReplayingEvents { events_replayed, .. } = meta.phase else {
      return None;
    };
    let highest = highest_journal_seq_nr.max(meta.seq_nr);
    meta.move_to(highest);
    Some((highest, events_replayed))
  }

  /// Transitions into Phase 4a (`HandlingCommands`).
  pub(crate) fn enter_handling_commands(&self) {
    self.meta.lock().phase = EffectorPhaseState::HandlingCommands;
  }

  /// Transitions Phase 4a (`HandlingCommands`) -> Phase 4b (`PersistingEvents`).
  pub(crate) fn begin_persist(
    &self,
    new_seq_nr: u64,
    expected_events: usize,
    should_snapshot: SnapshotAfterPersist,
    events: Vec<E>,
    continuation: PersistContinuation<E, M>,
  ) -> Result<(), EffectorError> {
    let mut meta = self.meta.lock();
    if !matches!(meta.phase, EffectorPhaseState::HandlingCommands) {
      return Err(EffectorError::NotReady);
    }
    meta.move_to(new_seq_nr);
    meta.phase = EffectorPhaseState::PersistingEvents {
      expected_events,
      confirmed_events: 0,
      should_snapshot,
      in_flight_events: events,
      continuation: Some(continuation),
    };
    Ok(())
  }

  /// Records one `WriteMessageSuccess` in Phase 4b. When all events in the batch are confirmed,
  /// returns `Some((should_snapshot, events, continuation))`.
  pub(crate) fn on_write_message_success(&self, sequence_nr: u64) -> Option<CompletedPersist<E, M>> {
    let mut meta = self.meta.lock();
    if sequence_nr > meta.seq_nr {
      meta.seq_nr = sequence_nr;
    }
    let done = if let EffectorPhaseState::PersistingEvents { expected_events, confirmed_events, .. } = &mut meta.phase {
      *confirmed_events += 1;
      *confirmed_events >= *expected_events
    } else {
      return None;
    };
    if !done {
      return None;
    }
    let prev = mem::replace(&mut meta.phase, EffectorPhaseState::HandlingCommands);
    match prev {
      | EffectorPhaseState::PersistingEvents { should_snapshot, in_flight_events, continuation, .. } => {
        Some((should_snapshot, in_flight_events, continuation))
      },
      | _ => None,
    }
  }

  /// Transitions into Phase 4c (`StoringSnapshot`).
  pub(crate) fn enter_storing_snapshot(
    &self,
    snapshot_reason: SnapshotAfterPersist,
    in_flight_events: Vec<E>,
    continuation: Option<PersistContinuation<E, M>>,
  ) {
    let mut meta = self.meta.lock();
    if snapshot_reason == SnapshotAfterPersist::SnapshotWithRetention {
      meta.retention_in_progress = true;
    }
    let expected_seq_nr = meta.seq_nr;
    meta.phase =
      EffectorPhaseState::StoringSnapshot { expected_seq_nr, snapshot_reason, in_flight_events, continuation };
  }

  /// Returns why the snapshot in flight was taken when `persistence_id` and `sequence_nr` match it.
  /// The phase stays, because the signal handler may still fail.
  pub(crate) fn storing_snapshot(&self, persistence_id: &str, sequence_nr: u64) -> Option<SnapshotAfterPersist> {
    if persistence_id != self.setup.config.persistence.persistence_id {
      return None;
    }
    match &self.meta.lock().phase {
      | EffectorPhaseState::StoringSnapshot { expected_seq_nr, snapshot_reason, .. }
        if *expected_seq_nr == sequence_nr =>
      {
        Some(*snapshot_reason)
      },
      | _ => None,
    }
  }

  /// Completes Phase 4c (`StoringSnapshot`), and transitions to Phase 4a (`HandlingCommands`).
  pub(crate) fn finish_storing_snapshot(&self) -> Option<DeferredEffects<E, M>> {
    let mut meta = self.meta.lock();
    if !matches!(meta.phase, EffectorPhaseState::StoringSnapshot { .. }) {
      return None;
    }
    let prev = mem::replace(&mut meta.phase, EffectorPhaseState::HandlingCommands);
    match prev {
      | EffectorPhaseState::StoringSnapshot { in_flight_events, continuation, .. } => {
        Some((in_flight_events, continuation))
      },
      | _ => None,
    }
  }

  /// Admits an incoming input according to the current phase.
  pub(crate) fn admit(&self, input: Input<M>) -> AdmitOutcome<M> {
    let meta = self.meta.lock();
    match &meta.phase {
      | EffectorPhaseState::HandlingCommands => match meta.current.clone() {
        | Some(current) => AdmitOutcome::Handle(input, current),
        | None => AdmitOutcome::Discard(input),
      },
      | phase if phase.lifecycle().is_busy() => {
        let refuses = meta.received_poison_pill || self.stash.awaits_stop();
        drop(meta);
        if refuses && input.is_command() {
          return AdmitOutcome::Unhandled(input);
        }
        match self.stash.stash(input) {
          | Ok(()) => AdmitOutcome::Stashed,
          | Err(overflowed) => AdmitOutcome::Overflow(overflowed),
        }
      },
      | EffectorPhaseState::Stopped(_) => AdmitOutcome::Discard(input),
      | _ => AdmitOutcome::Discard(input),
    }
  }

  /// Takes the oldest waiting input from `SharedStash` when in `HandlingCommands`.
  pub(crate) fn next_ready(&self) -> Option<Input<M>> {
    if !matches!(self.meta.lock().phase, EffectorPhaseState::HandlingCommands) {
      return None;
    }
    self.stash.pop_front()
  }

  /// Stops after the write/snapshot and any waiting commands finish.
  pub(crate) fn stop_after_waiting(&self, request: Input<M>) {
    self.stash.push_stop(request);
  }

  /// Keeps the unstashes that the aggregate just asked for.
  pub(crate) fn add_unstashes(&self, requests: Vec<EffectorUnstash>) {
    if requests.is_empty() {
      return;
    }
    let mut unstashes = self.take_unstashes();
    for (position, request) in requests.into_iter().enumerate() {
      unstashes.insert(position, request.clone());
      request.limit(&mut unstashes);
    }
    self.meta.lock().unstashes = unstashes;
  }

  /// Takes the unstash whose next message the aggregate may handle now.
  pub(crate) fn next_unstash(&self) -> Option<EffectorUnstash> {
    loop {
      let mut unstash = {
        let mut meta = self.meta.lock();
        if !matches!(meta.phase, EffectorPhaseState::HandlingCommands) || meta.unstashes.is_empty() {
          return None;
        }
        meta.unstashes.remove(0)
      };
      if unstash.begin_turn() {
        self.meta.lock().unstashes.insert(0, unstash.clone());
        return Some(unstash);
      }
    }
  }

  pub(crate) fn take_unstashes(&self) -> Vec<EffectorUnstash> {
    mem::take(&mut self.meta.lock().unstashes)
  }

  /// Returns whether any persist/snapshot, unstash, or waiting command remains before stopping.
  pub(crate) fn has_unfinished(&self) -> bool {
    let (is_busy, unstashes) = {
      let meta = self.meta.lock();
      (meta.phase.lifecycle().is_busy(), meta.unstashes.clone())
    };
    is_busy || self.stash.has_commands() || unstashes.into_iter().any(|mut unstash| unstash.begin_turn())
  }

  /// Returns whether the internal stash and user unstashes are both empty.
  pub(crate) fn is_idle_for_stop(&self) -> bool {
    let unstashes = self.meta.lock().unstashes.clone();
    self.stash.is_empty() && !unstashes.into_iter().any(|mut unstash| unstash.begin_turn())
  }

  pub(crate) fn take_waiting(&self) -> VecDeque<Input<M>> {
    self.stash.take_all()
  }

  /// Ends this incarnation. When `clear_stash` is `true`, clears `SharedStash`; when `false`
  /// (e.g. a `JournalFailureError` under `on_persist_failure`), preserves `SharedStash` across the
  /// backoff restart (`EventSourcedBehaviorImpl.scala:145-146,237-242`).
  pub(crate) fn fail(&self, clear_stash: bool) {
    self.cancel_recovery_timer();
    let previous_phase = {
      let mut meta = self.meta.lock();
      let ended = meta.phase.ended();
      mem::replace(&mut meta.phase, ended)
    };
    drop(previous_phase);
    drop(self.take_unstashes());
    if clear_stash {
      self.stash.clear();
    }
  }
}
