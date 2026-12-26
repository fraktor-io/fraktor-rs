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

//! The state timer of a finite state machine.
//!
//! The machine holds it itself, as Pekko's `timeoutFuture` and `generation`
//! (`FSM.scala:739-741`): the reservation on the system's scheduler, which it
//! cancels, and the generation that tells the timeout of this state from the one
//! of a state it has left.

use core::time::Duration;

use crate::kernel::actor::fsm::{Fsm, FsmTimeout, FsmTimerMark};
use crate::kernel::actor::scheduler::{Cancellable, ScheduleError};
use crate::kernel::actor::ActorContext;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// The state timeout Pekko treats as "effectively disable": `forMax`
/// of `Long.MaxValue` nanoseconds is `SomeMaxFiniteDuration`, which
/// `makeTransition` arms nothing for, instead of scheduling it.
pub(super) const SOME_MAX_FINITE_DURATION: Duration = Duration::from_nanos(i64::MAX as u64);

/// The state timer of one instance of a machine.
#[derive(Default)]
pub(super) struct StateTimer {
  generation: u64,
  reservation: Option<Arc<dyn Cancellable>>,
}

impl StateTimer {
  /// Has the scheduler send the timeout of the state to the machine.
  ///
  /// The reservation takes the slot of the one before it and does not cancel
  /// it, as `makeTransition` assigns `timeoutFuture` (`FSM.scala:901-911`). Two
  /// timeouts of one generation then arrive, which `TestFSMRef.setState` can
  /// bring about.
  fn arm(&mut self, context: &ActorContext<'_>, delay: Duration) -> Result<(), ScheduleError> {
    let marker = Message::new(FsmTimerMark::StateTimeout { generation: self.generation });
    self.reservation = Some(context.schedule_state_timeout(marker, delay)?);
    Ok(())
  }

  /// Ends the timer for a message the machine takes. A timeout that is on its
  /// way already does not count any more (`FSM.scala:824-828`, `849-854`).
  fn end(&mut self) {
    if let Some(reservation) = self.reservation.take() {
      reservation.cancel();
    }
    self.generation += 1;
  }

  /// Cancels the timer as `terminate` does (`FSM.scala:939`), which leaves
  /// `timeoutFuture` and the generation as they are.
  pub(super) fn cancel(&self) {
    if let Some(reservation) = &self.reservation {
      reservation.cancel();
    }
  }

  /// Returns whether a timeout of `generation` still counts
  /// (`FSM.scala:818-821`).
  pub(super) fn counts(&self, generation: u64) -> bool {
    self.generation == generation
  }
}

impl<S, D> Fsm<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Send + 'static,
{
  /// Arms the state timer for `timeout`, or returns why the scheduler refuses
  /// it.
  pub(super) fn arm_state_timer(&mut self, context: &ActorContext<'_>, timeout: Duration) -> Result<(), ScheduleError> {
    self.state_timer.arm(context, timeout)?;
    #[cfg(feature = "test-support")]
    self.note_state_timer();
    Ok(())
  }

  /// Arms the state timer for the state the machine has entered: for the
  /// timeout its entry selects, or else for the registered one
  /// (`FSM.scala:906-912`).
  ///
  /// # Panics
  ///
  /// Panics when the scheduler refuses the timer, as `makeTransition` throws.
  pub(super) fn arm_selected_timeout(&mut self, context: &ActorContext<'_>) {
    let selected = match self.entry.timeout {
      | Some(FsmTimeout::Infinite) => None,
      | Some(FsmTimeout::After(duration)) if duration == SOME_MAX_FINITE_DURATION => None,
      | Some(FsmTimeout::After(duration)) => Some(duration),
      | None => self.registered_timeout(),
    };
    if let Some(duration) = selected {
      self.arm_state_timer(context, duration).unwrap_or_else(|refusal| panic!("{refusal}"));
    }
  }

  /// Returns the timeout the current state was registered with, if any.
  pub(super) fn registered_timeout(&self) -> Option<Duration> {
    let (state, _) = self.current.as_ref()?;
    self.state_timeouts.iter().find(|(name, _)| name == state).and_then(|(_, timeout)| *timeout)
  }

  /// Ends the state timer for a message the machine takes.
  pub(super) fn end_state_timer(&mut self) {
    self.state_timer.end();
    #[cfg(feature = "test-support")]
    self.note_state_timer();
  }

  /// Tells the test's handle whether the timer has its slot, which is what
  /// Pekko's `isStateTimerActive` answers.
  #[cfg(feature = "test-support")]
  pub(super) fn note_state_timer(&self) {
    if let Some(handle) = &self.handle {
      handle.set_state_timer_active(self.state_timer.reservation.is_some());
    }
  }
}
