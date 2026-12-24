// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! State that the host behavior shares with the effector handles.

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  behavior::{Behavior, Signal},
  context::ActorContext,
  stash::EffectorUnstash,
};
use fraktor_persistence_domain::effector::{CommandDecision, EffectorEvent, EffectorPhase};
use spin::Mutex;

use crate::{internal::Input, EffectorError};

#[cfg(test)]
#[path = "effector_cell_test.rs"]
mod tests;

type Continuation<E, M> = Box<dyn FnOnce(&mut dyn ActorContext<M>, Vec<E>) -> Result<Behavior<M>, ActorError> + Send>;

struct CellState<E, M: 'static> {
  phase: EffectorPhase,
  current: Option<Behavior<M>>,
  /// Signals that arrived before the aggregate had a behavior.
  signals: VecDeque<Signal>,
  waiting: VecDeque<Input<M>>,
  /// What the aggregate unstashes. It comes before the waiting inputs (`StashManagement.scala:77-90`).
  unstashes: Vec<EffectorUnstash>,
  stashed: u64,
  continuation: Option<Continuation<E, M>>,
  /// Whether the journal stored events that no installed behavior knows yet.
  unapplied: bool,
}

/// Phase, stash, and continuation of one start of the aggregate.
///
/// The host behavior owns the cell and handles only refer to it weakly, because a continuation or
/// the current behavior usually captures a handle. No user code runs under the lock.
pub(crate) struct EffectorCell<E, M: 'static> {
  capacity: u64,
  state: Mutex<CellState<E, M>>,
}

impl<E, M: 'static> EffectorCell<E, M> {
  pub(crate) fn new(capacity: u64) -> Self {
    let state = CellState {
      phase: EffectorPhase::INITIAL,
      current: None,
      signals: VecDeque::new(),
      waiting: VecDeque::new(),
      unstashes: Vec::new(),
      stashed: 0,
      continuation: None,
      unapplied: false,
    };
    Self { capacity, state: Mutex::new(state) }
  }

  /// Decides on an input that arrives now, and gives it back unless it was stashed.
  pub(crate) fn admit(&self, input: Input<M>) -> (CommandDecision, Option<Input<M>>) {
    let mut state = self.state.lock();
    let is_command = input.is_command();
    let decision = match state.phase.on_command(state.stashed, self.capacity) {
      | CommandDecision::Overflow if !is_command => CommandDecision::Stash,
      | decision => decision,
    };
    if decision != CommandDecision::Stash {
      return (decision, Some(input));
    }
    state.stashed += u64::from(is_command);
    state.waiting.push_back(input);
    (decision, None)
  }

  /// Keeps `signal` until the recovery ends, or drops it when the recovery has failed.
  pub(crate) fn wait(&self, signal: Signal) {
    let mut state = self.state.lock();
    if state.phase != EffectorPhase::Stopped {
      state.signals.push_back(signal);
    }
  }

  /// Takes the oldest waiting input, when the aggregate may handle one. Signals come first.
  pub(crate) fn next_ready(&self) -> Option<Input<M>> {
    let mut state = self.state.lock();
    if state.phase != EffectorPhase::Ready {
      return None;
    }
    if let Some(signal) = state.signals.pop_front() {
      return Some(Input::Signal(signal));
    }
    let input = state.waiting.pop_front()?;
    state.stashed -= u64::from(input.is_command());
    Some(input)
  }

  /// Returns whether a waiting input will stop the aggregate.
  pub(crate) fn awaits_stop(&self) -> bool {
    self.state.lock().waiting.iter().any(Input::requests_stop)
  }

  /// Returns whether a command that arrives now is refused, because the aggregate stops after the
  /// recovery or the write in flight.
  pub(crate) fn refuses_commands(&self) -> bool {
    let is_busy =
      matches!(self.state.lock().phase, EffectorPhase::Recovering { .. } | EffectorPhase::Persisting { .. });
    is_busy && self.awaits_stop()
  }

  /// Returns whether the aggregate has failed, and stays alive only because a supervisor resumed it.
  pub(crate) fn has_failed(&self) -> bool {
    self.state.lock().phase == EffectorPhase::Stopped
  }

  /// Stops the aggregate with `request` after the write and the commands that wait now.
  pub(crate) fn stop_after_waiting(&self, request: Input<M>) {
    self.state.lock().waiting.push_back(request);
  }

  /// Keeps the unstashes that the aggregate just asked for. They come before the older ones, as a
  /// nested unstash does.
  pub(crate) fn add_unstashes(&self, requests: Vec<EffectorUnstash>) {
    if requests.is_empty() {
      return;
    }
    let mut unstashes = self.take_unstashes();
    for (position, request) in requests.into_iter().enumerate() {
      unstashes.insert(position, request.clone());
      request.limit(&mut unstashes);
    }
    self.state.lock().unstashes = unstashes;
  }

  /// Takes the unstash whose next message the aggregate may handle now.
  pub(crate) fn next_unstash(&self) -> Option<EffectorUnstash> {
    loop {
      let mut unstash = {
        let mut state = self.state.lock();
        if state.phase != EffectorPhase::Ready || !state.signals.is_empty() || state.unstashes.is_empty() {
          return None;
        }
        state.unstashes.remove(0)
      };
      if unstash.begin_turn() {
        self.state.lock().unstashes.insert(0, unstash.clone());
        return Some(unstash);
      }
    }
  }

  /// Takes every unstash of an aggregate that ends.
  pub(crate) fn take_unstashes(&self) -> Vec<EffectorUnstash> {
    mem::take(&mut self.state.lock().unstashes)
  }

  /// Returns whether a write, an unstash or a waiting command has to end before the aggregate stops.
  pub(crate) fn has_unfinished(&self) -> bool {
    let (is_busy, unstashes) = {
      let state = self.state.lock();
      let is_persisting = matches!(state.phase, EffectorPhase::Persisting { .. });
      (is_persisting || state.waiting.iter().any(Input::is_command), state.unstashes.clone())
    };
    // An unstash stays here after its last message, so ask each for one more.
    is_busy || unstashes.into_iter().any(|mut unstash| unstash.begin_turn())
  }

  /// Takes every waiting input of an aggregate that ends.
  pub(crate) fn take_waiting(&self) -> VecDeque<Input<M>> {
    let (signals, waiting) = {
      let mut state = self.state.lock();
      state.stashed = 0;
      (mem::take(&mut state.signals), mem::take(&mut state.waiting))
    };
    drop(signals);
    waiting
  }

  pub(crate) fn ensure_ready(&self) -> Result<(), EffectorError> {
    if self.state.lock().phase == EffectorPhase::Ready {
      Ok(())
    } else {
      Err(EffectorError::NotReady)
    }
  }

  pub(crate) fn begin_persist(&self, continuation: Continuation<E, M>) -> Result<(), EffectorError> {
    let previous = {
      let mut state = self.state.lock();
      state.phase = state.phase.on_event(EffectorEvent::PersistStarted).ok_or(EffectorError::NotReady)?;
      state.continuation.replace(continuation)
    };
    drop(previous);
    Ok(())
  }

  pub(crate) fn complete_recovery(&self) -> bool {
    let mut state = self.state.lock();
    let next = state.phase.on_event(EffectorEvent::RecoveryCompleted);
    state.phase = next.unwrap_or(state.phase);
    next.is_some()
  }

  pub(crate) fn complete_persist(&self) -> Option<Continuation<E, M>> {
    let mut state = self.state.lock();
    state.phase = state.phase.on_event(EffectorEvent::PersistCompleted)?;
    state.unapplied = true;
    state.continuation.take()
  }

  /// Ends the effector: later commands are discarded, the continuation never runs, and what waits is
  /// dropped without a report (`EventSourcedBehaviorImpl.scala:237-242`).
  pub(crate) fn fail(&self) {
    let unused = {
      let mut state = self.state.lock();
      state.phase = EffectorPhase::Stopped;
      state.continuation.take()
    };
    drop(unused);
    drop(self.take_waiting());
    drop(self.take_unstashes());
  }

  /// Returns whether the journal stored events whose callback made no behavior.
  pub(crate) fn has_unapplied(&self) -> bool {
    self.state.lock().unapplied
  }

  pub(crate) fn current(&self) -> Option<Behavior<M>> {
    self.state.lock().current.clone()
  }

  pub(crate) fn set_current(&self, behavior: Behavior<M>) {
    let previous = {
      let mut state = self.state.lock();
      state.unapplied = false;
      state.current.replace(behavior)
    };
    drop(previous);
  }
}
