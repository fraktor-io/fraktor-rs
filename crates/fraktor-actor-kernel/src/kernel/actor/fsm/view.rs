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

//! A view of a state machine, handed to its state functions.

use alloc::string::String;
use alloc::vec::Vec;
use core::time::Duration;

use crate::kernel::actor::fsm::timer_mark::FsmTimerMode;
use crate::kernel::executor::timing::FsmClockSource;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell};

#[cfg(test)]
#[path = "view_test.rs"]
mod tests;

use crate::kernel::actor::actor_system::configuration::check_max_delay;
/// The longest delay an FSM timer or state timeout may be armed with
/// under the default scheduler settings.
///
/// Mirrors Pekko's `LightArrayRevolverScheduler.checkMaxDelay` at the
/// scheduler's default tick of 10 ms: a delay whose ticks do not fit in
/// an `Int` is rejected, so the limit is 10 ms times `i32::MAX` (about
/// 248 days). A [`SchedulerSettings`](crate::kernel::actor::actor_system::configuration::SchedulerSettings)
/// placed in the system's setup changes the tick and with it the limit;
/// this constant states the limit of the default tick. Arming a timer or
/// a state timeout with a longer delay panics when it is armed.
use alloc::format;
pub const FSM_TIMER_MAX_DELAY: Duration = Duration::from_millis(21_474_836_470);

/// Cancels the executor row of a timer of `name` that already runs and
/// moves the named-timer generation on, before a start is rejected: as
/// Pekko's `startTimer` cancels the old timer before its `schedule`
/// throws, while the live table's entry stays.
fn cancel_before_reject(timers: &Option<Arc<LockCell<FsmTimerState>>>, name: &str) {
  if let Some(timers) = timers {
    timers.with(|state| {
      state.named_timer_gen += 1;
      if state.timers.iter().any(|(used, _)| used == name) {
        state.pending_ops.push(FsmTimerOp::CancelExecutorOnly { name: name.into() });
      }
    });
  }
}

/// Notes the debug line Pekko's `startTimer` logs for a timer start,
/// `setting [repeating ]timer '<name>'/<delay>: <message>`, when the
/// machine's `debugEvent` is on. The line is built outside the lock,
/// as it prints the message through its `Display`.
pub(crate) fn note_setting(
  timers: &Arc<LockCell<FsmTimerState>>,
  name: &str,
  message: &Message,
  delay: Duration,
  mode: FsmTimerMode,
) {
  if !timers.with(|state| state.debug_event) {
    return;
  }
  let repeating = if mode == FsmTimerMode::Single { "" } else { "repeating " };
  let line = format!("setting {repeating}timer '{name}'/{}: {}", finite_duration_text(delay), message.display_text());
  timers.with(|state| state.note_debug_line(line));
}

/// Prints `duration` as Scala's `FiniteDuration.toString` does,
/// `<length> <unit>` with the unit in the plural unless the length is
/// one.
///
/// A Rust `Duration` carries no unit, so the unit is the one Scala's
/// `Duration.fromNanos` picks: the largest of days, hours, minutes,
/// seconds, milliseconds, microseconds, and nanoseconds that divides the
/// length exactly. `1.5.seconds` is built that way and prints
/// `1500 milliseconds`; a zero duration prints `0 days`, as
/// `Duration.Zero` does.
pub(crate) fn finite_duration_text(duration: Duration) -> String {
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

/// Panics with the rejection text for a repeating timer of zero period,
/// as Pekko's `checkPeriod` throws, after cancelling the executor row of
/// a timer of `name` that already runs.
pub(crate) fn check_named_period(timers: &Option<Arc<LockCell<FsmTimerState>>>, name: &str, period: Duration) {
  if !period.is_zero() {
    return;
  }
  cancel_before_reject(timers, name);
  panic!(
    "FSM timer {name}: a repeating timer needs a delay greater than zero (Pekko rejects it as creating an infinite loop)"
  );
}

/// Panics with Pekko's `checkMaxDelay` text when `delay` is over the
/// limit of `tick_duration`, after cancelling the executor row of a
/// timer of `name` that already runs, as Pekko's `startTimer` cancels
/// the old timer before its `schedule` throws.
pub(crate) fn check_named_delay(
  timers: &Option<Arc<LockCell<FsmTimerState>>>,
  name: &str,
  delay: Duration,
  tick_duration: Duration,
) {
  match check_max_delay(tick_duration, delay) {
    | Ok(()) => {},
    | Err(message) => {
      cancel_before_reject(timers, name);
      panic!("{message}");
    },
  }
}

/// One named timer in the live table a view shares with its machine.
pub(crate) struct FsmTimerEntry {
  pub(crate) generation: u64,
  pub(crate) mode: FsmTimerMode,
  pub(crate) message: Message,
}

/// One timer operation a handler asked for, waiting to be reflected into
/// the executor's deadline index when the handler returns.
pub(crate) enum FsmTimerOp {
  /// Start (or replace) a named timer.
  Start {
    /// The name the timer runs under.
    name: String,
    /// The generation the timer was started with.
    generation: u64,
    /// How the timer repeats.
    mode: FsmTimerMode,
    /// The message the timer delivers.
    message: Message,
    /// The delay or interval of the timer.
    delay: Duration,
    /// The monotonic time the handler asked for the timer, when it
    /// could read one: the deadline counts from here, as Pekko arms the
    /// timer at the call.
    started_at: Option<Duration>,
  },
  /// Cancel a named timer.
  Cancel {
    /// The name of the timer to cancel.
    name: String,
  },
  /// Cancel only the executor's row of a named timer, leaving the
  /// live table's entry (and the test handle's record) in place: the
  /// restart of a timer over the longest delay Pekko takes, which
  /// cancels the old timer before it throws.
  CancelExecutorOnly {
    /// The name of the timer whose executor row is cancelled.
    name: String,
  },
}

/// The live named-timer table of a machine, shared between the machine
/// and the views it hands to its handlers.
///
/// A start or a cancel through a view updates this table at once, so a
/// later `is_timer_active` in the same handler answers with the state
/// the handler just made, as Pekko's `startTimer` and `cancelTimer` do.
/// The operations are also queued here, and the machine reflects them
/// into the executor's deadline index when the handler returns.
pub(crate) struct FsmTimerState {
  /// The live named timers, by name.
  pub(crate) timers: Vec<(String, FsmTimerEntry)>,
  /// The counter named-timer generations come from.
  pub(crate) named_timer_gen: u64,
  /// The operations waiting to be reflected into the executor.
  pub(crate) pending_ops: Vec<FsmTimerOp>,
  /// Whether the machine is a `LoggingFSM` whose `debugEvent` is on, so
  /// each timer start and cancel is logged at the debug level.
  pub(crate) debug_event: bool,
  /// The debug lines the timer starts and cancels made, in call order,
  /// waiting to be published when the operations are reflected.
  pub(crate) debug_lines: Vec<String>,
}

impl FsmTimerState {
  pub(crate) fn new() -> Self {
    Self {
      timers: Vec::new(),
      named_timer_gen: 0,
      pending_ops: Vec::new(),
      debug_event: false,
      debug_lines: Vec::new(),
    }
  }

  pub(crate) fn start(
    &mut self,
    name: &str,
    message: Message,
    delay: Duration,
    mode: FsmTimerMode,
    started_at: Option<Duration>,
  ) {
    self.named_timer_gen += 1;
    let generation = self.named_timer_gen;
    self.timers.retain(|(used, _)| used != name);
    self.timers.push((name.into(), FsmTimerEntry { generation, mode, message: message.clone() }));
    self.pending_ops.push(FsmTimerOp::Start { name: name.into(), generation, mode, message, delay, started_at });
  }

  /// Notes the debug line of a timer start when `debug_event` is on, as
  /// Pekko's `startTimer` logs it before it cancels the old timer or
  /// arms the new one, so a start the scheduler rejects is logged too.
  /// The line is built by the caller, outside the table's lock, since
  /// it prints the timer's message.
  pub(crate) fn note_debug_line(&mut self, line: String) {
    if self.debug_event {
      self.debug_lines.push(line);
    }
  }

  pub(crate) fn cancel(&mut self, name: &str) {
    if self.debug_event {
      // Pekko's `cancelTimer` logs whether or not the name runs.
      self.debug_lines.push(format!("canceling timer '{name}'"));
    }
    self.timers.retain(|(used, _)| used != name);
    self.pending_ops.push(FsmTimerOp::Cancel { name: name.into() });
  }
  /// Returns the mode and the message of the live timer `name` when its
  /// generation is `generation`: a mark of an older start finds nothing.
  pub(crate) fn live(&self, name: &str, generation: u64) -> Option<(FsmTimerMode, Message)> {
    self
      .timers
      .iter()
      .find(|(used, _)| used == name)
      .and_then(|(_, entry)| (entry.generation == generation).then(|| (entry.mode, entry.message.clone())))
  }
}

/// A view of the machine, handed to state functions and to transition
/// handlers that ask for one.
///
/// Mirrors what an FSM subclass reads from itself while it handles an
/// event: the number of transition listeners, the current state name,
/// and the named timers, which a subclass starts and cancels on itself.
/// The listener count and the state name are a snapshot taken just
/// before the function runs; subscriptions and listener stops are
/// handled before or after a state function within one delivery, never
/// during it, so the counts are exact for the delivery being handled.
/// The timer table is live: a start or a cancel is visible to a later
/// read in the same handler at once.
pub struct FsmView<S> {
  listener_count: usize,
  state_name: S,
  timers: Option<Arc<LockCell<FsmTimerState>>>,
  clock: Option<FsmClockSource>,
  tick_duration: Duration,
}

impl<S> FsmView<S> {
  /// Creates a view that shares the machine's live timer table and
  /// judges timer delays against `tick_duration`.
  pub(crate) fn with_timers(
    listener_count: usize,
    state_name: S,
    timers: Arc<LockCell<FsmTimerState>>,
    clock: Option<FsmClockSource>,
    tick_duration: Duration,
  ) -> Self {
    Self { listener_count, state_name, timers: Some(timers), clock, tick_duration }
  }

  /// Returns how many listeners the machine currently reports to.
  ///
  /// Mirrors `listeners.size` read inside an FSM subclass.
  pub fn listener_count(&self) -> usize {
    self.listener_count
  }

  /// Returns the name of the state the machine is handling an event in.
  ///
  /// Mirrors `stateName`.
  pub fn state_name(&self) -> &S {
    &self.state_name
  }

  /// Starts a timer that delivers `message` to the machine once, after
  /// `delay`.
  ///
  /// Mirrors `FSM.startSingleTimer`. Starting a name that already runs
  /// replaces it. The start is reflected in the live table at once, so
  /// [`is_timer_active`](Self::is_timer_active) answers for it in the
  /// same handler. A delay of zero fires at the next firing entry, as
  /// the original executes a zero-delay one-shot at once.
  ///
  /// # Panics
  ///
  /// Panics when `delay` is over the limit of the scheduler's tick
  /// duration, as Pekko's scheduler rejects such a delay when the timer
  /// is armed; the limit is [`FSM_TIMER_MAX_DELAY`] under the default
  /// tick.
  pub fn start_single_timer(&self, name: &str, message: Message, delay: Duration) {
    if let Some(timers) = &self.timers {
      note_setting(timers, name, &message, delay, FsmTimerMode::Single);
    }
    check_named_delay(&self.timers, name, delay, self.tick_duration);
    let started_at = self.clock.as_ref().and_then(FsmClockSource::now_opt);
    if let Some(timers) = &self.timers {
      timers.with(|state| state.start(name, message, delay, FsmTimerMode::Single, started_at));
    }
  }

  /// Starts a timer that delivers `message`, then again one `delay`
  /// after each delivery, until it is cancelled.
  ///
  /// Mirrors `FSM.startTimerWithFixedDelay`.
  ///
  /// # Panics
  ///
  /// Panics when `delay` is zero, as Pekko's scheduler rejects a
  /// repeating timer whose period is not positive, and when `delay`
  /// is over the limit of the scheduler's tick duration, as Pekko's
  /// scheduler rejects such a delay when the timer is armed; the limit
  /// is [`FSM_TIMER_MAX_DELAY`] under the default tick.
  pub fn start_timer_with_fixed_delay(&self, name: &str, message: Message, delay: Duration) {
    if let Some(timers) = &self.timers {
      note_setting(timers, name, &message, delay, FsmTimerMode::FixedDelay);
    }
    check_named_period(&self.timers, name, delay);
    check_named_delay(&self.timers, name, delay, self.tick_duration);
    let started_at = self.clock.as_ref().and_then(FsmClockSource::now_opt);
    if let Some(timers) = &self.timers {
      timers.with(|state| state.start(name, message, delay, FsmTimerMode::FixedDelay, started_at));
    }
  }

  /// Starts a timer that delivers `message` every `interval`, at a
  /// fixed rate, until it is cancelled.
  ///
  /// Mirrors `FSM.startTimerAtFixedRate`.
  ///
  /// # Panics
  ///
  /// Panics when `interval` is zero, as Pekko's scheduler rejects a
  /// repeating timer whose period is not positive, and when
  /// `interval` is over the limit of the scheduler's tick duration, as
  /// Pekko's scheduler rejects such a delay when the timer is armed;
  /// the limit is [`FSM_TIMER_MAX_DELAY`] under the default tick.
  pub fn start_timer_at_fixed_rate(&self, name: &str, message: Message, interval: Duration) {
    if let Some(timers) = &self.timers {
      note_setting(timers, name, &message, interval, FsmTimerMode::FixedRate);
    }
    check_named_period(&self.timers, name, interval);
    check_named_delay(&self.timers, name, interval, self.tick_duration);
    let started_at = self.clock.as_ref().and_then(FsmClockSource::now_opt);
    if let Some(timers) = &self.timers {
      timers.with(|state| state.start(name, message, interval, FsmTimerMode::FixedRate, started_at));
    }
  }

  /// Cancels the timer running under `name`, if any.
  ///
  /// Mirrors `FSM.cancelTimer`. Cancelling a name that does not run
  /// changes nothing. The cancel is reflected in the live table at
  /// once, so [`is_timer_active`](Self::is_timer_active) answers for it
  /// in the same handler.
  pub fn cancel_timer(&self, name: &str) {
    if let Some(timers) = &self.timers {
      timers.with(|state| state.cancel(name));
    }
  }

  /// Returns whether a timer runs under `name`.
  ///
  /// Mirrors `FSM.isTimerActive`, reading the live table, so a start or
  /// a cancel made earlier in the same handler is already reflected.
  pub fn is_timer_active(&self, name: &str) -> bool {
    match &self.timers {
      | Some(timers) => timers.with(|state| state.timers.iter().any(|(used, _)| used == name)),
      | None => false,
    }
  }
}
