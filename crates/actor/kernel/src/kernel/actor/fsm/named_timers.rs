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

//! The named timers of a finite state machine.
//!
//! The machine holds each of its timers itself (`FSM.scala:134-157, 596-625,
//! 746-747`): the reservation on the system's scheduler, which it cancels, and
//! the generation that tells the messages of this timer from those of an
//! earlier one of the same name.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::mem;
use core::time::Duration;

#[cfg(feature = "test-support")]
use alloc::boxed::Box;

use crate::kernel::actor::fsm::timer_port::TimerPort;
use crate::kernel::actor::fsm::{FsmTimerMark, FsmTimerMode};
use crate::kernel::actor::scheduler::Cancellable;
use crate::kernel::actor::timer::TimerOwnerId;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "named_timers_test.rs"]
mod tests;

/// Hears that the timer of a name started or ended.
#[cfg(feature = "test-support")]
pub(super) type TimerWatcher = Box<dyn Fn(&str, bool) + Send>;

/// A timer that runs.
struct NamedTimer {
  generation: u64,
  reservation: Arc<dyn Cancellable>,
}

/// What the constructor of a machine asked of its timers.
///
/// Pekko's constructor reaches the scheduler through the actor's context. The
/// recipe that builds a machine here has no context yet, so its calls wait for
/// the start of the actor, which carries them out in their order.
pub(super) enum ConstructorCall {
  Start {
    name: String,
    message: Message,
    delay: Duration,
    mode: FsmTimerMode,
  },
  Cancel {
    name: String,
  },
  /// `initialize` found no state function for the initial state. That ends the
  /// timers started before it.
  MissingInitialState,
}

enum Stage {
  Construction(Vec<ConstructorCall>),
  Running(TimerPort),
}

/// The named timers of one instance of a machine.
///
/// Dropping them cancels nothing. An instance whose constructor or start fails
/// leaves its timers running in Pekko too, and their messages find a stopped
/// actor.
pub(super) struct NamedTimers {
  owner: TimerOwnerId,
  generation: u64,
  timers: BTreeMap<String, NamedTimer>,
  stage: Stage,
  /// Whether the machine is a `LoggingFSM` whose `debugEvent` is on.
  debug_event: bool,
  #[cfg(feature = "test-support")]
  watcher: Option<TimerWatcher>,
}

impl NamedTimers {
  pub(super) fn new() -> Self {
    Self {
      owner: TimerOwnerId::new(),
      generation: 0,
      timers: BTreeMap::new(),
      stage: Stage::Construction(Vec::new()),
      debug_event: false,
      #[cfg(feature = "test-support")]
      watcher: None,
    }
  }

  /// Reports every timer that starts or ends to `watcher`.
  #[cfg(feature = "test-support")]
  pub(super) fn report_to(&mut self, watcher: TimerWatcher) {
    self.watcher = Some(watcher);
  }

  /// Sets whether each start and cancel is logged.
  pub(super) fn set_debug_event(&mut self, debug_event: bool) {
    self.debug_event = debug_event;
  }

  /// Gives the timers their way to the scheduler, and returns what the
  /// constructor asked for, in its order.
  pub(super) fn connect(&mut self, port: TimerPort) -> Vec<ConstructorCall> {
    match mem::replace(&mut self.stage, Stage::Running(port)) {
      | Stage::Construction(calls) => calls,
      | Stage::Running(_) => Vec::new(),
    }
  }

  /// Starts a timer under `name`, in the place of the one that runs.
  ///
  /// The steps are those of `startTimer` (`FSM.scala:596-605`).
  ///
  /// # Panics
  ///
  /// Panics when the scheduler refuses the timer, as `startTimer` throws. The
  /// old timer is cancelled by then and still has its place in the table, so
  /// [`is_active`](Self::is_active) keeps answering `true` for it.
  pub(super) fn start(&mut self, name: &str, message: Message, delay: Duration, mode: FsmTimerMode) {
    let port = match &mut self.stage {
      | Stage::Construction(calls) => {
        return calls.push(ConstructorCall::Start { name: name.into(), message, delay, mode })
      },
      | Stage::Running(port) => port,
    };
    if self.debug_event {
      port.log_debug(|| {
        let repeating = if mode == FsmTimerMode::Single { "" } else { "repeating " };
        format!("setting {repeating}timer '{name}'/{}: {}", finite_duration_text(delay), message.display_text())
      });
    }
    if let Some(replaced) = self.timers.get(name) {
      replaced.reservation.cancel();
    }
    self.generation += 1;
    let generation = self.generation;
    // The cell of the actor has to recognize a message such as `PoisonPill`,
    // so it goes out bare (`FSM.scala:141-145`). Nothing tells it from one an
    // actor sent, and one that waits in the mailbox outlives a cancel.
    let message = if message.is_auto_received() {
      message
    } else {
      Message::new(FsmTimerMark::Named { owner: self.owner.clone(), name: name.into(), generation, mode, message })
    };
    let reservation = port.schedule(message, delay, mode).unwrap_or_else(|refusal| panic!("{refusal}"));
    self.timers.insert(name.into(), NamedTimer { generation, reservation });
    #[cfg(feature = "test-support")]
    self.report(name, true);
  }

  /// Cancels the timer under `name`, if any (`cancelTimer`,
  /// `FSM.scala:611-618`).
  pub(super) fn cancel(&mut self, name: &str) {
    match &mut self.stage {
      | Stage::Construction(calls) => return calls.push(ConstructorCall::Cancel { name: name.into() }),
      | Stage::Running(port) => {
        if self.debug_event {
          port.log_debug(|| format!("canceling timer '{name}'"));
        }
      },
    }
    if let Some(timer) = self.timers.remove(name) {
      timer.reservation.cancel();
      #[cfg(feature = "test-support")]
      self.report(name, false);
    }
  }

  /// Cancels every timer, as `terminate` does (`FSM.scala:937-938`).
  pub(super) fn cancel_all(&mut self) {
    for (_name, timer) in mem::take(&mut self.timers) {
      timer.reservation.cancel();
      #[cfg(feature = "test-support")]
      self.report(&_name, false);
    }
  }

  /// Ends the timers for an initial state that `initialize` found missing.
  pub(super) fn end_for_missing_initial_state(&mut self) {
    match &mut self.stage {
      | Stage::Construction(calls) => calls.push(ConstructorCall::MissingInitialState),
      | Stage::Running(_) => self.cancel_all(),
    }
  }

  /// Returns whether a timer has its place under `name` (`isTimerActive`).
  pub(super) fn is_active(&self, name: &str) -> bool {
    match &self.stage {
      | Stage::Construction(calls) => calls.iter().rev().find_map(|call| call.leaves_active(name)).unwrap_or(false),
      | Stage::Running(_) => self.timers.contains_key(name),
    }
  }

  /// Returns whether a message of the timer `name` still counts, which a
  /// message of a timer that was cancelled or replaced since does not
  /// (`FSM.scala:822-833`). A single timer ends with its message.
  pub(super) fn accept(&mut self, owner: &TimerOwnerId, name: &str, generation: u64, mode: FsmTimerMode) -> bool {
    let counts = *owner == self.owner && self.timers.get(name).is_some_and(|timer| timer.generation == generation);
    if counts && mode == FsmTimerMode::Single {
      self.timers.remove(name);
      #[cfg(feature = "test-support")]
      self.report(name, false);
    }
    counts
  }

  #[cfg(feature = "test-support")]
  fn report(&self, name: &str, active: bool) {
    if let Some(watcher) = &self.watcher {
      watcher(name, active);
    }
  }
}

impl ConstructorCall {
  /// Returns whether a timer runs under `name` after this call, or `None` when
  /// the call leaves that to the calls before it.
  fn leaves_active(&self, name: &str) -> Option<bool> {
    match self {
      | Self::Start { name: started, .. } => (started == name).then_some(true),
      | Self::Cancel { name: cancelled } => (cancelled == name).then_some(false),
      | Self::MissingInitialState => Some(false),
    }
  }
}

/// Prints `duration` as Scala's `FiniteDuration.toString` does,
/// `<length> <unit>` with the unit in the plural unless the length is one.
///
/// A Rust `Duration` carries no unit, so the unit is the one Scala's
/// `Duration.fromNanos` picks: the largest of days, hours, minutes, seconds,
/// milliseconds, microseconds, and nanoseconds that divides the length
/// exactly. `1.5.seconds` is built that way and prints `1500 milliseconds`; a
/// zero duration prints `0 days`, as `Duration.Zero` does.
fn finite_duration_text(duration: Duration) -> String {
  const UNITS: [(u128, &str); 7] = [
    (86_400_000_000_000, "day"),
    (3_600_000_000_000, "hour"),
    (60_000_000_000, "minute"),
    (1_000_000_000, "second"),
    (1_000_000, "millisecond"),
    (1_000, "microsecond"),
    (1, "nanosecond"),
  ];
  let nanos = duration.as_nanos();
  let (per_unit, unit) =
    UNITS.iter().copied().find(|(per_unit, _)| nanos.is_multiple_of(*per_unit)).unwrap_or((1, "nanosecond"));
  let length = nanos / per_unit;
  let plural = if length == 1 { "" } else { "s" };
  format!("{length} {unit}{plural}")
}
