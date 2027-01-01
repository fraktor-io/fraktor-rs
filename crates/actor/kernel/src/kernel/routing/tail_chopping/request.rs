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

//! Shared completion and timer coordination for one tail-chopping request.

use alloc::boxed::Box;

use fraktor_actor_domain::routing::TailChoppingStep;
use fraktor_actor_port::sync::LockFactory;

use super::TailChoppingState;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::execution_context::submit;
use crate::kernel::executor::{ScatterGatherTimeoutKey, SharedTables};
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};

/// Coordinates candidate sends, interval timers, and single-winner completion
/// for one [`TailChoppingRoutees`](super::TailChoppingRoutees) delivery.
pub(crate) struct TailChoppingRequest {
  state: LockCell<TailChoppingState>,
  dead_letters: ActorRef,
  system: Weak<SharedTables>,
  context: Arc<dyn TaskExecutor>,
}

impl TailChoppingRequest {
  pub(crate) fn new(
    routee_count: usize,
    sender: ActorRef,
    dead_letters: ActorRef,
    system: Weak<SharedTables>,
    context: Arc<dyn TaskExecutor>,
  ) -> Self {
    Self {
      state: LockCell::new(
        SpinLockFactory.new_lock(),
        "TailChoppingRequest::state",
        TailChoppingState::new(routee_count, sender),
      ),
      dead_letters,
      system,
      context,
    }
  }

  pub(crate) fn dead_letters(&self) -> &ActorRef {
    &self.dead_letters
  }

  /// Advances the candidate schedule by one step and returns the next step,
  /// whether another interval timer should be armed, and the generation token
  /// for that interval timer.
  pub(crate) fn next_step(&self) -> (TailChoppingStep, bool, u64) {
    self.state.with(|state| {
      let step = state.schedule.next_candidate();
      let arm_next = state.schedule.should_arm_next_interval();
      let generation = if arm_next {
        state.interval_gen = state.interval_gen.wrapping_add(1);
        state.interval_gen
      } else {
        state.interval_gen
      };
      (step, arm_next, generation)
    })
  }

  /// Records the `within` timeout key. If the request already completed before
  /// the key was stored, cancels the timer immediately outside the lock.
  pub(crate) fn set_within_key(&self, key: ScatterGatherTimeoutKey) {
    let cancel_now = self.state.with(|state| {
      if state.schedule.is_completed() {
        Some(key)
      } else {
        state.within_key = Some(key);
        None
      }
    });
    if let Some(key) = cancel_now {
      self.cancel_timer(key);
    }
  }

  /// Records the active `interval` timer key for `generation`. If the request
  /// already completed or a newer generation was already recorded, cancels the
  /// stale `key` immediately outside the lock without disturbing the newer key.
  pub(crate) fn set_interval_key(&self, generation: u64, key: ScatterGatherTimeoutKey) {
    let (cancel_now, previous) = self.state.with(|state| {
      let stale = state.schedule.is_completed()
        || generation < state.interval_gen
        || state.interval_key.is_some_and(|(stored_gen, _)| stored_gen >= generation);
      if stale {
        (Some(key), None)
      } else {
        (None, state.interval_key.replace((generation, key)).map(|(_, prev)| prev))
      }
    });
    if let Some(key) = cancel_now {
      self.cancel_timer(key);
    }
    if let Some(prev) = previous {
      self.cancel_timer(prev);
    }
  }

  /// Completes this request with `message` if it has not yet completed.
  pub(crate) fn complete(&self, message: Message) {
    self.complete_with(message, || {});
  }

  /// Completes this request with `message`, invokes `on_completion` outside the
  /// lock, cancels pending timers, and pipes the winning message to `sender` on
  /// the router's dispatcher (`routing/TailChopping.scala:112`).
  ///
  /// # Panics
  ///
  /// Panics when the report of a dispatcher that refuses to send does. It stands for the one of
  /// the `onComplete` on the same future (`routing/TailChopping.scala:108-112`), and leaves
  /// whatever completes the promise: the task of the deadline, or the reply of a routee.
  pub(crate) fn complete_with(&self, message: Message, on_completion: impl FnOnce()) {
    let (winner, timers) = self.end();
    on_completion();
    self.cancel_timers(timers);
    if let Some(recipient) = winner {
      let sender = self.dead_letters.clone();
      let send = Box::new(move || recipient.send_message(message, sender));
      if let Err(failure) = submit(&self.context, send) {
        failure.report_to(&self.context);
      }
    }
  }

  /// Ends this request and its timers without a message to its sender.
  pub(crate) fn abandon(&self) {
    let (winner, timers) = self.end();
    self.cancel_timers(timers);
    drop(winner);
  }

  /// Marks this request as completed and takes its sender and its timers,
  /// unless it has completed before.
  fn end(&self) -> (Option<ActorRef>, [Option<ScatterGatherTimeoutKey>; 2]) {
    self.state.with(|state| {
      if state.schedule.complete() {
        (state.sender.take(), [state.interval_key.take().map(|(_, key)| key), state.within_key.take()])
      } else {
        (None, [None, None])
      }
    })
  }

  fn cancel_timers(&self, timers: [Option<ScatterGatherTimeoutKey>; 2]) {
    timers.into_iter().flatten().for_each(|key| self.cancel_timer(key));
  }

  fn cancel_timer(&self, key: ScatterGatherTimeoutKey) {
    if let Some(system) = self.system.upgrade() {
      let _cancelled = system.cancel_scatter_gather_timeout(key);
    }
  }
}
