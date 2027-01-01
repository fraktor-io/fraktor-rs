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

//! The state a circuit breaker shares with its timers.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::{self, Any};
use core::time::Duration;

use fraktor_actor_domain::pattern::{
  CircuitBreakerFailureClass, CircuitBreakerMachine, CircuitBreakerPhase, ResetTimeoutBackoff,
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{Clock, PanicPayload};

use crate::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::supervision::{ActorError, IntoCallbackResult};
use crate::kernel::execution_context::SubmitFailure;
use crate::kernel::execution_host::{catch_unwind, ignore_unwind, random_u64};
use crate::kernel::pattern::circuit_breaker::{
  config::CircuitBreakerSettings,
  error::{CircuitBreakerError, CircuitBreakerFailureError, CircuitBreakerOpenError},
  CallListener, CircuitBreakerListeners, TransitionListener,
};
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};

struct BreakerState {
  machine: CircuitBreakerMachine,
  backoff: ResetTimeoutBackoff,
  opened_at: Duration,
}

/// A step of the state machine, applied under the state lock.
#[derive(Clone, Copy)]
enum Step {
  Succeeded(CircuitBreakerPhase),
  Failed(CircuitBreakerPhase),
  SucceedCurrent,
  FailCurrent,
  ResetTimeoutElapsed,
}

impl Step {
  /// Whether the step can enter the open state, the only state whose entry
  /// draws the random part of the backoff.
  const fn can_open(self) -> bool {
    matches!(self, Self::Failed(_) | Self::FailCurrent)
  }
}

/// What a transition leaves to do once the state lock is released.
#[derive(Clone, Copy)]
struct Entered {
  phase: CircuitBreakerPhase,
  reset_delay: Duration,
}

/// The state, listeners and timers of one circuit breaker.
///
/// The timers keep only a weak reference, so a breaker that nobody holds is
/// dropped even while its reset or call timer waits. Listeners and the
/// scheduler run after the state lock is released, so a listener may call
/// back into the breaker.
pub(crate) struct CircuitBreakerShared {
  settings: CircuitBreakerSettings,
  exception_allowlist: BTreeSet<String>,
  scheduler: Arc<dyn Scheduler>,
  executor: Arc<dyn TaskExecutor>,
  clock: Arc<dyn Clock>,
  state: LockCell<BreakerState>,
  listeners: LockCell<CircuitBreakerListeners>,
}

impl CircuitBreakerShared {
  pub(crate) fn new(
    settings: CircuitBreakerSettings,
    scheduler: Arc<dyn Scheduler>,
    executor: Arc<dyn TaskExecutor>,
    clock: Arc<dyn Clock>,
    exception_allowlist: BTreeSet<String>,
  ) -> Self {
    let state = BreakerState {
      machine: CircuitBreakerMachine::new(settings.max_failures()),
      backoff: ResetTimeoutBackoff::new(settings.reset_timeout(), settings.max_reset_timeout()),
      opened_at: Duration::ZERO,
    };
    Self {
      settings,
      exception_allowlist,
      scheduler,
      executor,
      clock,
      state: LockCell::new(SpinLockFactory.new_lock(), "CircuitBreaker::state", state),
      listeners: LockCell::new(
        SpinLockFactory.new_lock(),
        "CircuitBreaker::listeners",
        CircuitBreakerListeners::default(),
      ),
    }
  }

  pub(crate) const fn settings(&self) -> &CircuitBreakerSettings {
    &self.settings
  }

  pub(crate) fn exception_allowlist(&self) -> &BTreeSet<String> {
    &self.exception_allowlist
  }

  /// Pekko checks the exact class or the immediate completion cause's class
  /// (CircuitBreaker.scala:747-752). A panic has the class of the value it
  /// raised, as far as the payload tells it.
  pub(crate) fn ignores_failure<E: 'static>(&self, error: &CircuitBreakerError<E>) -> bool {
    if self.exception_allowlist.is_empty() {
      return false;
    }
    let class = match error {
      | CircuitBreakerError::Failed(error) => (error as &dyn Any)
        .downcast_ref::<CircuitBreakerFailureError>()
        .map_or(CircuitBreakerFailureClass::Direct(any::type_name::<E>()), CircuitBreakerFailureError::class),
      | CircuitBreakerError::Panicked(error) => CircuitBreakerFailureClass::Direct(error.cause_type()),
      | CircuitBreakerError::Timeout(_) => {
        CircuitBreakerFailureClass::Direct(CircuitBreakerFailureError::TIMEOUT_CLASS)
      },
      | CircuitBreakerError::Open(_) | CircuitBreakerError::Unscheduled(_) => return false,
    };
    class.allowlist_class().is_some_and(|name| self.exception_allowlist.contains(name))
  }

  pub(crate) fn scheduler(&self) -> Arc<dyn Scheduler> {
    Arc::clone(&self.scheduler)
  }

  pub(crate) fn executor(&self) -> Arc<dyn TaskExecutor> {
    Arc::clone(&self.executor)
  }

  pub(crate) fn clock(&self) -> Arc<dyn Clock> {
    Arc::clone(&self.clock)
  }

  /// Reads the breaker's clock (Pekko's `System.nanoTime`).
  pub(crate) fn now(&self) -> Duration {
    self.clock.monotonic()
  }

  pub(crate) fn phase(&self) -> CircuitBreakerPhase {
    self.state.with(|state| state.machine.phase())
  }

  pub(crate) fn failure_count(&self) -> u32 {
    self.state.with(|state| state.machine.failure_count())
  }

  /// Admits a call made now and returns the state it runs through, or the
  /// refusal: an open breaker reports the time left before its reset, a
  /// half-open one zero (`CircuitBreaker.scala:966-974`, `:1015-1018`). The
  /// time left is read after the breaker-open listeners are notified, as
  /// Pekko's `Open.invoke` does.
  pub(crate) fn admit(&self) -> Result<CircuitBreakerPhase, CircuitBreakerOpenError> {
    let admission = self.state.with(|state| {
      let origin = state.machine.phase();
      if state.machine.admit() {
        Ok(origin)
      } else {
        Err(origin)
      }
    });
    admission.map_err(|origin| {
      self.notify_breaker_open();
      let remaining = if origin == CircuitBreakerPhase::Open { self.remaining_open() } else { Duration::ZERO };
      CircuitBreakerOpenError::new(remaining)
    })
  }

  /// Pekko's `Open.remainingDuration` (`CircuitBreaker.scala:1025-1030`).
  fn remaining_open(&self) -> Duration {
    let now = self.now();
    self.state.with(|state| state.backoff.remaining(now.saturating_sub(state.opened_at)))
  }

  /// Applies the success of a call admitted in `origin`.
  pub(crate) fn call_succeeded(this: &Arc<Self>, origin: CircuitBreakerPhase) {
    Self::apply(this, Step::Succeeded(origin));
  }

  /// Applies the failure of a call admitted in `origin`.
  pub(crate) fn call_failed(this: &Arc<Self>, origin: CircuitBreakerPhase) {
    Self::apply(this, Step::Failed(origin));
  }

  /// Pekko's `succeed()`: a success of the current state.
  pub(crate) fn succeed(this: &Arc<Self>) {
    Self::apply(this, Step::SucceedCurrent);
  }

  /// Pekko's `fail()`: a failure of the current state.
  pub(crate) fn fail(this: &Arc<Self>) {
    Self::apply(this, Step::FailCurrent);
  }

  fn attempt_reset(this: &Arc<Self>) {
    Self::apply(this, Step::ResetTimeoutElapsed);
  }

  fn apply(this: &Arc<Self>, step: Step) {
    let draw = if step.can_open() { this.backoff_draw() } else { 0.0 };
    let entered = this.state.with(|state| {
      let phase = match step {
        | Step::Succeeded(origin) => state.machine.call_succeeded(origin),
        | Step::Failed(origin) => state.machine.call_failed(origin),
        | Step::SucceedCurrent => {
          let current = state.machine.phase();
          state.machine.call_succeeded(current)
        },
        | Step::FailCurrent => {
          let current = state.machine.phase();
          state.machine.call_failed(current)
        },
        | Step::ResetTimeoutElapsed => state.machine.reset_timeout_elapsed(),
      }?;
      let reset_delay = state.backoff.current();
      if phase == CircuitBreakerPhase::Closed {
        state.backoff.reset();
      }
      Some(Entered { phase, reset_delay })
    });
    let Some(entered) = entered else {
      return;
    };
    if entered.phase == CircuitBreakerPhase::Open && !Self::enter_open(this, entered.reset_delay, draw) {
      return;
    }
    this.notify_transition(entered.phase);
  }

  /// The rest of Pekko's `Open._enter` once the breaker is open: records the
  /// time it opened, read from the clock now that it is open, schedules the
  /// reset with `reset_delay`, then moves the reset timeout, read again
  /// after the scheduling as Pekko reads `currentResetTimeout`, to its
  /// backed-off candidate (`CircuitBreaker.scala:1052-1065`). Only this
  /// opening's reset leaves the open state, and it is scheduled after the
  /// time is recorded, so no other transition comes in between. A refusal
  /// made between the transition and the recording measures against the
  /// previous opening's time, as one made before Pekko's `set` does. Returns
  /// `false` where Pekko throws out of `_enter` before `enter` notifies the
  /// transition listeners (`:897-899`): the scheduler refuses the reset, or
  /// the candidate is a finite duration beyond Pekko's range. Either leaves
  /// the breaker open with its reset timeout unchanged, and is reported to
  /// the executor.
  fn enter_open(this: &Arc<Self>, reset_delay: Duration, draw: f64) -> bool {
    let opened_at = this.now();
    this.state.with(|state| state.opened_at = opened_at);
    if let Err(error) = Self::schedule_reset(this, reset_delay) {
      this.executor.report_failure(Some(&format!("circuit breaker could not schedule its reset timer: {error:?}")));
      return false;
    }
    let settings = this.settings;
    let advanced: Result<(), Duration> = this.state.with(|state| {
      let current = state.backoff.current();
      let candidate = settings.backoff_candidate(current, draw).ok_or(current)?;
      state.backoff.advance(candidate);
      Ok(())
    });
    if let Err(current) = advanced {
      this.executor.report_failure(Some(&format!(
        "circuit breaker could not back off its reset timeout of {current:?}: the next one is too large a duration"
      )));
      return false;
    }
    true
  }

  /// A number from 0 (inclusive) to 1 (exclusive) for the random part of the
  /// backoff, drawn only when the random factor uses it.
  fn backoff_draw(&self) -> f64 {
    if self.settings.random_factor() == 0.0 {
      return 0.0;
    }
    const MANTISSA: u32 = 53;
    (random_u64() >> (64 - MANTISSA)) as f64 / (1_u64 << MANTISSA) as f64
  }

  /// Schedules the reset of the open state. Both refusals (a delay beyond
  /// the scheduler's range, a scheduler that has shut down) are permanent.
  fn schedule_reset(this: &Arc<Self>, delay: Duration) -> Result<(), ScheduleError> {
    let breaker = Arc::downgrade(this);
    let task = FnSchedulerTask::new(move || {
      if let Some(breaker) = breaker.upgrade() {
        Self::attempt_reset(&breaker);
      }
    });
    this.scheduler.schedule_once(delay, Arc::from(Box::new(task) as Box<dyn SchedulerTask>), this.executor()).map(drop)
  }

  /// Runs `settle`, a part of a call's settlement that Pekko runs as a timer
  /// task or as a completion callback on `parasitic` or the breaker's
  /// executor (`CircuitBreaker.scala:814-853`), and reports an `Err` it
  /// returns or a panic in it, as those report a callback that throws
  /// (`Promise.scala`, `Transformation.handleFailure`) and go on. What
  /// `settle` did before it failed stays done. A host that cannot catch a
  /// panic lets it unwind; an `Err` is reported on every host.
  pub(crate) fn settle_reported<R: IntoCallbackResult<()>>(&self, settle: impl FnOnce() -> R) {
    match catch_unwind(|| settle().into_callback_result()) {
      | Ok(Ok(())) => {},
      | Ok(Err(error)) => report_callback_failure(&*self.executor, error),
      | Err(payload) => self.report_settlement_panic(payload),
    }
  }

  /// Reports a call settlement that panicked. A report that panics in turn,
  /// or whose cause panics when dropped, ends the report and not the
  /// settlement that made it; a report that panics while it still holds a
  /// cause that panics when dropped panics twice and aborts.
  fn report_settlement_panic(&self, payload: PanicPayload) {
    let message = payload
      .downcast_ref::<&'static str>()
      .map(|text| String::from(*text))
      .or_else(|| payload.downcast_ref::<String>().cloned());
    ignore_unwind(|| {
      self.executor.report_failure_with_cause(message.as_deref(), any::type_name::<PanicPayload>(), Some(payload));
    });
  }

  /// Schedules `task` on the scheduler for the call timeout, running it on
  /// the scheduler's own thread as Pekko's `parasitic` context does.
  ///
  /// # Errors
  ///
  /// Returns the scheduler's refusal, which the call ends with.
  pub(crate) fn schedule_call_timeout(
    &self,
    task: Box<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.scheduler.schedule_once(self.settings.call_timeout(), Arc::from(task), executor)
  }

  pub(crate) fn add_transition_listener(&self, phase: CircuitBreakerPhase, listener: TransitionListener) {
    self.listeners.with(|listeners| listeners.add_transition(phase, listener));
  }

  pub(crate) fn add_breaker_open_listener(&self, listener: TransitionListener) {
    self.listeners.with(|listeners| listeners.add_breaker_open(listener));
  }

  pub(crate) fn add_call_success_listener(&self, listener: CallListener) {
    self.listeners.with(|listeners| listeners.add_call_success(listener));
  }

  pub(crate) fn add_call_failure_listener(&self, listener: CallListener) {
    self.listeners.with(|listeners| listeners.add_call_failure(listener));
  }

  pub(crate) fn add_call_timeout_listener(&self, listener: CallListener) {
    self.listeners.with(|listeners| listeners.add_call_timeout(listener));
  }

  fn notify_transition(&self, phase: CircuitBreakerPhase) {
    let listeners = self.listeners.with(|listeners| listeners.transition(phase));
    self.run_listeners(listeners);
  }

  fn notify_breaker_open(&self) {
    let listeners = self.listeners.with(|listeners| listeners.breaker_open());
    self.run_listeners(listeners);
  }

  fn run_listeners(&self, listeners: Vec<TransitionListener>) {
    for listener in listeners {
      self.execute_listener(move || listener.as_ref()());
    }
  }

  pub(crate) fn notify_call_success(&self, start: Duration) {
    let listeners = self.listeners.with(|listeners| listeners.call_success());
    self.run_call_listeners(listeners, start);
  }

  pub(crate) fn notify_call_failure(&self, start: Duration) {
    let listeners = self.listeners.with(|listeners| listeners.call_failure());
    self.run_call_listeners(listeners, start);
  }

  pub(crate) fn notify_call_timeout(&self, start: Duration) {
    let listeners = self.listeners.with(|listeners| listeners.call_timeout());
    self.run_call_listeners(listeners, start);
  }

  fn run_call_listeners(&self, listeners: Vec<CallListener>, start: Duration) {
    if listeners.is_empty() {
      return;
    }
    let elapsed = self.now().saturating_sub(start);
    for listener in listeners {
      self.execute_listener(move || listener(elapsed));
    }
  }

  /// Runs `listener` on the breaker's executor, which gets the `Err` it
  /// returns as it gets a listener's exception in Pekko. An executor that does not take
  /// the listener reports that, too, and the other listeners still get their turn. The task holds the
  /// executor weakly: a queued task that held it would keep an executor nobody
  /// drives alive through its own queue.
  ///
  /// # Panics
  ///
  /// Panics when the report of a refusal does. In Pekko the refusal itself leaves the
  /// notification for the same callers: `succeed` and `fail`, a call that an open breaker refuses,
  /// the task of the reset timer, and the settlement of a call (`CircuitBreaker.scala:679-718,791`).
  fn execute_listener(&self, listener: impl FnOnce() -> Result<(), ActorError> + Send + 'static) {
    let executor = Arc::downgrade(&self.executor);
    let handed_over = self.executor.execute(Box::new(move || {
      if let Err(error) = listener() {
        if let Some(executor) = executor.upgrade() {
          report_callback_failure(&*executor, error);
        }
      }
    }));
    if let Err(failure) = handed_over {
      SubmitFailure::Refused(failure).report_to(&self.executor);
    }
  }
}

/// Reports the failure a user callback returned, with the failure as its
/// cause. A report that panics ends the report and not what made it.
fn report_callback_failure(executor: &dyn TaskExecutor, error: ActorError) {
  ignore_unwind(|| {
    let message = error.text();
    let cause_type = error.cause_type();
    executor.report_failure_with_cause(message.as_deref(), cause_type, Some(Box::new(error)));
  });
}
