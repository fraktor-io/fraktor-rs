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
use core::mem;
use core::time::Duration;

#[cfg(feature = "test-support")]
use alloc::boxed::Box;

use crate::kernel::actor::fsm::timer_port::TimerPort;
use crate::kernel::actor::fsm::{FsmTimerMark, FsmTimerMode};
use crate::kernel::actor::scheduler::{Cancellable, ScheduleError};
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

/// The named timers of one instance of a machine.
///
/// Dropping them cancels nothing. An instance whose constructor or start fails
/// leaves its timers running in Pekko too, and their messages find a stopped
/// actor.
pub(super) struct NamedTimers {
  port: TimerPort,
  owner: TimerOwnerId,
  generation: u64,
  timers: BTreeMap<String, NamedTimer>,
  /// Whether the machine is a `LoggingFSM` whose `debugEvent` is on.
  debug_event: bool,
  #[cfg(feature = "test-support")]
  watcher: Option<TimerWatcher>,
}

impl NamedTimers {
  pub(super) fn new(port: TimerPort) -> Self {
    Self {
      port,
      owner: TimerOwnerId::new(),
      generation: 0,
      timers: BTreeMap::new(),
      debug_event: false,
      #[cfg(feature = "test-support")]
      watcher: None,
    }
  }

  /// Reports the timers that run and every one that starts or ends from now on
  /// to `watcher`.
  #[cfg(feature = "test-support")]
  pub(super) fn report_to(&mut self, watcher: TimerWatcher) {
    for name in self.timers.keys() {
      watcher(name, true);
    }
    self.watcher = Some(watcher);
  }

  /// Logs each start and cancel from now on when `pekko.actor.debug.fsm` is
  /// on, and returns whether it is.
  pub(super) fn read_debug_event(&mut self) -> bool {
    self.debug_event = self.port.debug_event();
    self.debug_event
  }

  /// Starts a timer under `name`, in the place of the one that runs.
  ///
  /// The steps are those of `startTimer` (`FSM.scala:596-605`).
  ///
  /// # Errors
  ///
  /// Returns the scheduler's refusal of the timer, as `startTimer` throws. The
  /// old timer is cancelled by then and still has its place in the table, so
  /// [`is_active`](Self::is_active) keeps answering `true` for it.
  pub(super) fn start(
    &mut self,
    name: &str,
    message: Message,
    delay: Duration,
    mode: FsmTimerMode,
  ) -> Result<(), ScheduleError> {
    if self.debug_event {
      self.port.log_debug(|| {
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
    let reservation = self.port.schedule(message, delay, mode)?;
    self.timers.insert(name.into(), NamedTimer { generation, reservation });
    #[cfg(feature = "test-support")]
    self.report(name, true);
    Ok(())
  }

  /// Cancels the timer under `name`, if any (`cancelTimer`,
  /// `FSM.scala:611-618`).
  pub(super) fn cancel(&mut self, name: &str) {
    if self.debug_event {
      self.port.log_debug(|| format!("canceling timer '{name}'"));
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

  /// Returns whether a timer has its place under `name` (`isTimerActive`).
  pub(super) fn is_active(&self, name: &str) -> bool {
    self.timers.contains_key(name)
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
