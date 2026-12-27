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

use core::cell::RefCell;
use core::time::Duration;

use crate::kernel::actor::fsm::named_timers::NamedTimers;
use crate::kernel::actor::fsm::FsmTimerMode;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::message::Message;

/// The longest delay an FSM timer or state timeout may be armed with
/// under the default scheduler settings.
///
/// Mirrors Pekko's `LightArrayRevolverScheduler.checkMaxDelay` at the
/// scheduler's default tick of 10 ms: a delay whose ticks do not fit in
/// an `Int` is rejected, so the limit is 10 ms times `i32::MAX` (about
/// 248 days). A [`SchedulerSettings`](crate::kernel::actor::actor_system::configuration::SchedulerSettings)
/// placed in the system's setup changes the tick and with it the limit;
/// this constant states the limit of the default tick. Arming a timer or
/// a state timeout with a longer delay fails when it is armed, with a
/// [`ScheduleError`].
pub const FSM_TIMER_MAX_DELAY: Duration = Duration::from_millis(21_474_836_470);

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
/// The timers are the machine's own. A start reaches the system's
/// scheduler at the call, and a cancel does too.
pub struct FsmView<'a, S> {
  listener_count: usize,
  state_name: S,
  timers: &'a RefCell<NamedTimers>,
}

impl<'a, S> FsmView<'a, S> {
  pub(super) fn new(listener_count: usize, state_name: S, timers: &'a RefCell<NamedTimers>) -> Self {
    Self { listener_count, state_name, timers }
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
  /// replaces it. The delay counts from this call. With a delay of zero
  /// the scheduler sends the message at once.
  ///
  /// The machine drops a message of a timer that it has cancelled or
  /// replaced meanwhile. The exception is a message that the actor's cell
  /// takes itself, such as [`PoisonPill`](crate::kernel::actor::PoisonPill)
  /// or [`Kill`](crate::kernel::actor::Kill): once it waits in the mailbox,
  /// it takes effect whatever happens to the timer (`FSM.scala:141-145`).
  ///
  /// # Errors
  ///
  /// Returns the scheduler's refusal of the timer where Pekko's
  /// `startTimer` throws: when `delay` is over the limit of the
  /// scheduler's tick duration, which is [`FSM_TIMER_MAX_DELAY`] under the
  /// default tick, or when the scheduler has shut down. A timer that ran under
  /// `name` is cancelled then, but [`is_timer_active`](Self::is_timer_active)
  /// keeps answering `true` for the name.
  ///
  /// A handler passes the refusal on with `?`. It ends there, as at the
  /// exception, and the supervisor of the machine decides.
  pub fn start_single_timer(&self, name: &str, message: Message, delay: Duration) -> Result<(), ScheduleError> {
    self.timers.borrow_mut().start(name, message, delay, FsmTimerMode::Single)
  }

  /// Starts a timer that delivers `message`, then again one `delay`
  /// after each delivery, until it is cancelled.
  ///
  /// Mirrors `FSM.startTimerWithFixedDelay`. See
  /// [`start_single_timer`](Self::start_single_timer) for what a start and
  /// a cancel do.
  ///
  /// # Errors
  ///
  /// Returns the scheduler's refusal when `delay` is zero, as Pekko's scheduler rejects a
  /// repeating timer whose period is not positive, and in the cases of
  /// [`start_single_timer`](Self::start_single_timer).
  pub fn start_timer_with_fixed_delay(
    &self,
    name: &str,
    message: Message,
    delay: Duration,
  ) -> Result<(), ScheduleError> {
    self.timers.borrow_mut().start(name, message, delay, FsmTimerMode::FixedDelay)
  }

  /// Starts a timer that delivers `message` every `interval`, at a
  /// fixed rate, until it is cancelled.
  ///
  /// Mirrors `FSM.startTimerAtFixedRate`. See
  /// [`start_single_timer`](Self::start_single_timer) for what a start and
  /// a cancel do.
  ///
  /// # Errors
  ///
  /// Returns the scheduler's refusal when `interval` is zero, as Pekko's scheduler rejects a
  /// repeating timer whose period is not positive, and in the cases of
  /// [`start_single_timer`](Self::start_single_timer).
  pub fn start_timer_at_fixed_rate(
    &self,
    name: &str,
    message: Message,
    interval: Duration,
  ) -> Result<(), ScheduleError> {
    self.timers.borrow_mut().start(name, message, interval, FsmTimerMode::FixedRate)
  }

  /// Cancels the timer running under `name`, if any.
  ///
  /// Mirrors `FSM.cancelTimer`. Cancelling a name that does not run
  /// changes nothing.
  pub fn cancel_timer(&self, name: &str) {
    self.timers.borrow_mut().cancel(name);
  }

  /// Returns whether a timer runs under `name`.
  ///
  /// Mirrors `FSM.isTimerActive`. A start or a cancel made earlier in the
  /// same handler is already reflected.
  pub fn is_timer_active(&self, name: &str) -> bool {
    self.timers.borrow().is_active(name)
  }
}
