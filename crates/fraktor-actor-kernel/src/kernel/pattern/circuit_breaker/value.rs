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

//! The handle of a circuit breaker.

use alloc::boxed::Box;
use alloc::collections::BTreeSet;
use alloc::string::String;
use core::future::Future;
use core::time::Duration;

use fraktor_actor_kernel_domain::pattern::CircuitBreakerPhase;
use fraktor_actor_port::Clock;

use super::{
  run_sync, CallFn, CircuitBreakerCall, CircuitBreakerError, CircuitBreakerSettings, CircuitBreakerShared,
  CircuitBreakersRegistryId, DefineFailureFn, TransitionFn, WeakCircuitBreaker,
};
use crate::kernel::actor::extension::{ExtensionError, ExtensionId};
use crate::kernel::actor::scheduler::{Scheduler, TaskExecutor};
use crate::kernel::actor::ClassicActorSystemProvider;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "value_test.rs"]
mod tests;

/// A circuit breaker: it lets calls through while they succeed, fails them
/// fast once they keep failing, and lets one probe through after a while to
/// find out whether to close again.
///
/// Mirrors `org.apache.pekko.pattern.CircuitBreaker`. Clones share one
/// breaker. Its reset and call timers run on `scheduler`, and its listeners
/// run on `executor`, never while the breaker holds its lock, so a listener
/// may call back into the breaker. The breaker keeps its listeners for as long
/// as it lives, so a listener that holds a clone of the breaker keeps it alive;
/// a listener holds a [`WeakCircuitBreaker`] from [`downgrade`](Self::downgrade)
/// instead.
#[derive(Clone)]
pub struct CircuitBreaker {
  shared: Arc<CircuitBreakerShared>,
}

impl CircuitBreaker {
  /// Creates a closed breaker with `settings` that times its calls and its
  /// open state on `clock`, where Pekko reads `System.nanoTime`.
  ///
  /// The clock is required: the elapsed time each call listener receives and
  /// the time left that a refusal reports are read from it, and a host
  /// without a clock has no time to read them from.
  #[must_use]
  pub fn new(
    scheduler: Arc<dyn Scheduler>,
    executor: Arc<dyn TaskExecutor>,
    settings: CircuitBreakerSettings,
    clock: Arc<dyn Clock>,
  ) -> Self {
    Self::configured(scheduler, executor, settings, clock, BTreeSet::new())
  }

  /// Looks up an identified breaker in the classic system behind `system`,
  /// creating it from that system's configuration on first use. Lookups of
  /// the same ID in one system share state and listeners.
  ///
  /// # Errors
  ///
  /// Returns an extension error if the registry cannot be accessed or if
  /// creating the breaker requires a monotonic clock that the system lacks.
  /// The caller can install a clock and retry the same ID.
  ///
  /// # Panics
  ///
  /// Panics if the effective section contains an invalid duration or backoff
  /// factor, as Pekko's configuration and constructor require.
  pub fn lookup(id: &str, system: &mut dyn ClassicActorSystemProvider) -> Result<Self, ExtensionError> {
    let system = system.classic_system_mut();
    CircuitBreakersRegistryId.get(system)?.breaker(id, system)
  }

  pub(crate) fn configured(
    scheduler: Arc<dyn Scheduler>,
    executor: Arc<dyn TaskExecutor>,
    settings: CircuitBreakerSettings,
    clock: Arc<dyn Clock>,
    exception_allowlist: BTreeSet<String>,
  ) -> Self {
    Self { shared: Arc::new(CircuitBreakerShared::new(settings, scheduler, executor, clock, exception_allowlist)) }
  }

  pub(crate) const fn from_shared(shared: Arc<CircuitBreakerShared>) -> Self {
    Self { shared }
  }

  /// Returns a handle to this breaker that does not keep it alive.
  #[must_use]
  pub fn downgrade(&self) -> WeakCircuitBreaker {
    WeakCircuitBreaker::new(Arc::downgrade(&self.shared))
  }

  /// Returns the settings of the breaker.
  #[must_use]
  pub fn settings(&self) -> CircuitBreakerSettings {
    *self.shared.settings()
  }

  /// Returns a new closed breaker like this one, with an exponential backoff
  /// of factor 2.0 up to `max_reset_timeout` (Pekko's `withExponentialBackoff`).
  /// The new breaker has no listeners.
  #[must_use]
  pub fn with_exponential_backoff(&self, max_reset_timeout: Duration) -> Self {
    self.with_settings(self.settings().with_exponential_backoff(max_reset_timeout))
  }

  /// Returns a new closed breaker like this one, with `random_factor` (Pekko's
  /// `withRandomFactor`). The new breaker has no listeners.
  ///
  /// # Panics
  ///
  /// Panics when the factor is outside 0.0 to 1.0, as Pekko's constructor
  /// `require`s (`CircuitBreaker.scala:146`).
  #[must_use]
  pub fn with_random_factor(&self, random_factor: f64) -> Self {
    self.with_settings(self.settings().with_random_factor(random_factor))
  }

  fn with_settings(&self, settings: CircuitBreakerSettings) -> Self {
    Self::configured(
      self.shared.scheduler(),
      self.shared.executor(),
      settings,
      self.shared.clock(),
      self.shared.exception_allowlist().clone(),
    )
  }

  /// Calls `body` through the breaker (Pekko's `withCircuitBreaker`).
  /// With a call timeout an allowlisted exception is returned to the caller
  /// and counted as a success. Other failed bodies or timeouts count as
  /// failures. A zero call timeout counts all failed bodies as failures.
  pub fn call_with_circuit_breaker<T, E, F>(&self, body: impl FnOnce() -> F) -> CircuitBreakerCall<T, E>
  where
    T: Send + 'static,
    E: Send + 'static,
    F: Future<Output = Result<T, E>> + Send + 'static,
  {
    self.call(body, default_failure)
  }

  /// Calls `body` through the breaker, counting the outcomes for which
  /// `define_failure` answers `true` as failures (Pekko's `withCircuitBreaker`
  /// with `defineFailureFn`). With a call timeout, `define_failure` also
  /// judges the timeout; with a zero call timeout, the body's own success or
  /// failure decides, as in Pekko.
  ///
  /// When the scheduler refuses the call timer, the call ends with
  /// [`CircuitBreakerError::Unscheduled`] and `body` is never called, as
  /// Pekko's `scheduleOnce` throws before the body is evaluated
  /// (`CircuitBreaker.scala:837-843`). The breaker is left as the refused
  /// call found it: a half-open probe stays taken, as in Pekko, until
  /// [`succeed`](Self::succeed) or [`fail`](Self::fail) moves the breaker on.
  pub fn call_with_circuit_breaker_defining_failure<T, E, F>(
    &self,
    body: impl FnOnce() -> F,
    define_failure: impl Fn(&Result<T, CircuitBreakerError<E>>) -> bool + Send + Sync + 'static,
  ) -> CircuitBreakerCall<T, E>
  where
    T: Send + 'static,
    E: Send + 'static,
    F: Future<Output = Result<T, E>> + Send + 'static,
  {
    self.call(body, move |_, outcome| define_failure(outcome))
  }

  fn call<T, E, F>(
    &self,
    body: impl FnOnce() -> F,
    define_failure: impl Fn(&CircuitBreakerShared, &Result<T, CircuitBreakerError<E>>) -> bool + Send + Sync + 'static,
  ) -> CircuitBreakerCall<T, E>
  where
    T: Send + 'static,
    E: Send + 'static,
    F: Future<Output = Result<T, E>> + Send + 'static,
  {
    match self.shared.admit() {
      | Ok(origin) => CircuitBreakerCall::through(
        &self.shared,
        origin,
        body,
        Arc::from(Box::new(define_failure) as Box<DefineFailureFn<T, E>>),
      ),
      | Err(open) => CircuitBreakerCall::refused(open),
    }
  }

  /// Runs `body` on the calling thread through the breaker (Pekko's
  /// `withSyncCircuitBreaker`).
  ///
  /// The call ends with [`CircuitBreakerError::Timeout`] only when its call
  /// timer settles the call before the body's outcome does: the body and the
  /// timer race for the one completion, as Pekko's `Promise` does, so a timer
  /// that runs just after `body` returns and before its outcome is settled
  /// still wins. Taking longer than the call timeout is not enough on its
  /// own, since a scheduler fires the timer on its own tick, which may come
  /// after the outcome was settled (a scheduler with a 10 ms tick fires a
  /// 1 ms call timer only on its next tick).
  ///
  /// # Errors
  ///
  /// Returns the refusal of the breaker, the call timeout, the scheduler's
  /// refusal of the call timer, or the body's failure.
  pub fn call_with_sync_circuit_breaker<T, E>(
    &self,
    body: impl FnOnce() -> Result<T, E>,
  ) -> Result<T, CircuitBreakerError<E>>
  where
    T: 'static,
    E: 'static,
  {
    self.call_sync(body, default_failure)
  }

  /// Runs `body` on the calling thread through the breaker, counting the
  /// outcomes for which `define_failure` answers `true` as failures. With a
  /// call timeout, `define_failure` also judges the timeout; with a zero call
  /// timeout it is never called and the body's own success or failure
  /// decides, as in Pekko. The call timer races `body` as in
  /// [`call_with_sync_circuit_breaker`](Self::call_with_sync_circuit_breaker).
  ///
  /// # Errors
  ///
  /// Returns the refusal of the breaker, the call timeout, the scheduler's
  /// refusal of the call timer, or the body's failure.
  pub fn call_with_sync_circuit_breaker_defining_failure<T, E>(
    &self,
    body: impl FnOnce() -> Result<T, E>,
    define_failure: impl Fn(&Result<T, CircuitBreakerError<E>>) -> bool + Send + Sync + 'static,
  ) -> Result<T, CircuitBreakerError<E>>
  where
    T: 'static,
    E: 'static,
  {
    self.call_sync(body, move |_, outcome| define_failure(outcome))
  }

  fn call_sync<T: 'static, E: 'static>(
    &self,
    body: impl FnOnce() -> Result<T, E>,
    define_failure: impl Fn(&CircuitBreakerShared, &Result<T, CircuitBreakerError<E>>) -> bool + Send + Sync + 'static,
  ) -> Result<T, CircuitBreakerError<E>> {
    match self.shared.admit() {
      | Ok(origin) => {
        run_sync(&self.shared, origin, body, Arc::from(Box::new(define_failure) as Box<DefineFailureFn<T, E>>))
      },
      | Err(open) => Err(CircuitBreakerError::Open(open)),
    }
  }

  /// Counts a success in the current state, as a successful call would
  /// (Pekko's `succeed`).
  pub fn succeed(&self) {
    CircuitBreakerShared::succeed(&self.shared);
  }

  /// Counts a failure in the current state, as a failed call would (Pekko's `fail`).
  pub fn fail(&self) {
    CircuitBreakerShared::fail(&self.shared);
  }

  /// Returns whether the breaker is closed.
  #[must_use]
  pub fn is_closed(&self) -> bool {
    self.shared.phase() == CircuitBreakerPhase::Closed
  }

  /// Returns whether the breaker is open.
  #[must_use]
  pub fn is_open(&self) -> bool {
    self.shared.phase() == CircuitBreakerPhase::Open
  }

  /// Returns whether the breaker is half-open.
  #[must_use]
  pub fn is_half_open(&self) -> bool {
    self.shared.phase() == CircuitBreakerPhase::HalfOpen
  }

  /// Returns the failure count of the closed state. Opening keeps it; closing
  /// sets it to 0 (Pekko's `currentFailureCount`).
  #[must_use]
  pub fn current_failure_count(&self) -> u32 {
    self.shared.failure_count()
  }

  /// Runs `callback` each time the breaker opens, except when opening fails
  /// as Pekko's `Open._enter` throws (`CircuitBreaker.scala:1052-1065`,
  /// `:897-899`): the scheduler refuses the reset, or the backed-off reset
  /// timeout is a finite duration beyond range. The breaker is open all the
  /// same, and the failure goes to the executor's `report_failure`.
  pub fn on_open(&self, callback: impl Fn() + Send + Sync + 'static) -> &Self {
    self.shared.add_transition_listener(CircuitBreakerPhase::Open, Arc::from(Box::new(callback) as Box<TransitionFn>));
    self
  }

  /// Runs `callback` each time the breaker becomes half-open.
  pub fn on_half_open(&self, callback: impl Fn() + Send + Sync + 'static) -> &Self {
    self
      .shared
      .add_transition_listener(CircuitBreakerPhase::HalfOpen, Arc::from(Box::new(callback) as Box<TransitionFn>));
    self
  }

  /// Runs `callback` each time the breaker closes.
  pub fn on_close(&self, callback: impl Fn() + Send + Sync + 'static) -> &Self {
    self
      .shared
      .add_transition_listener(CircuitBreakerPhase::Closed, Arc::from(Box::new(callback) as Box<TransitionFn>));
    self
  }

  /// Runs `callback` with the elapsed time of each call that counts as a success.
  pub fn on_call_success(&self, callback: impl Fn(Duration) + Send + Sync + 'static) -> &Self {
    self.shared.add_call_success_listener(Arc::from(Box::new(callback) as Box<CallFn>));
    self
  }

  /// Runs `callback` with the elapsed time of each call whose body fails.
  pub fn on_call_failure(&self, callback: impl Fn(Duration) + Send + Sync + 'static) -> &Self {
    self.shared.add_call_failure_listener(Arc::from(Box::new(callback) as Box<CallFn>));
    self
  }

  /// Runs `callback` with the elapsed time of each call that times out.
  pub fn on_call_timeout(&self, callback: impl Fn(Duration) + Send + Sync + 'static) -> &Self {
    self.shared.add_call_timeout_listener(Arc::from(Box::new(callback) as Box<CallFn>));
    self
  }

  /// Runs `callback` each time the breaker refuses a call.
  pub fn on_call_breaker_open(&self, callback: impl Fn() + Send + Sync + 'static) -> &Self {
    self.shared.add_breaker_open_listener(Arc::from(Box::new(callback) as Box<TransitionFn>));
    self
  }
}

fn default_failure<T, E: 'static>(breaker: &CircuitBreakerShared, result: &Result<T, CircuitBreakerError<E>>) -> bool {
  result.as_ref().err().is_some_and(|error| !breaker.ignores_failure(error))
}
