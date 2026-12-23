// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `BehaviorInterceptor` implementing `SupervisorStrategy::restart` and
//! `SupervisorStrategy::restart_with_backoff`.

use alloc::{boxed::Box, collections::VecDeque, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  scheduler::Cancellable,
  supervision::{ActorError, FailureCause},
};
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  behavior::{
    AnyBehaviorInterceptor, BackoffSupervisorStrategy, Behavior, BehaviorInterceptor, Behaviors, PartialReceive,
    PreStartTarget, ReceiveTarget, RestartSupervisorStrategy, Signal, SignalTarget,
  },
  context::{ActorContext, EffectorRestartGate},
  internal::supervision::{FailureMatcher, StashedInput, SupervisorDecision, SupervisorSignal},
  logging::LogLevel,
  stash::UnstashException,
};

use crate::internal::context::erased::ErasedContextView;
use crate::internal::context::erased::RewrapBehaviorFn;
use core::mem;

#[cfg(test)]
#[path = "restart_supervisor_test.rs"]
mod tests;

static NEXT_SUPERVISOR_OWNER_ID: AtomicUsize = AtomicUsize::new(1);

#[derive(Clone, Debug)]
struct RestartConfig {
  is_backoff: bool,
  max_restarts: Option<u32>,
  within_time_range: Duration,
  min_backoff: Duration,
  max_backoff: Duration,
  random_factor: f64,
  reset_backoff_after: Duration,
  stop_children: bool,
  stash_capacity: Option<usize>,
  logging_enabled: bool,
  log_level: LogLevel,
  critical_log_level: LogLevel,
  critical_log_level_after: u32,
}

impl RestartConfig {
  fn from_restart(strategy: &RestartSupervisorStrategy) -> Self {
    Self {
      is_backoff: false,
      max_restarts: strategy.max_restarts(),
      within_time_range: strategy.within_time_range(),
      min_backoff: Duration::ZERO,
      max_backoff: Duration::ZERO,
      random_factor: 0.0,
      reset_backoff_after: Duration::ZERO,
      stop_children: strategy.stop_children(),
      stash_capacity: strategy.stash_capacity(),
      logging_enabled: strategy.logging_enabled(),
      log_level: strategy.log_level(),
      critical_log_level: strategy.log_level(),
      critical_log_level_after: u32::MAX,
    }
  }

  fn from_backoff(strategy: &BackoffSupervisorStrategy) -> Self {
    Self {
      is_backoff: true,
      max_restarts: strategy.max_restarts(),
      within_time_range: Duration::ZERO,
      min_backoff: strategy.min_backoff(),
      max_backoff: strategy.max_backoff(),
      random_factor: strategy.random_factor(),
      reset_backoff_after: strategy.reset_backoff_after(),
      stop_children: strategy.stop_children(),
      stash_capacity: strategy.stash_capacity(),
      logging_enabled: strategy.logging_enabled(),
      log_level: strategy.log_level(),
      critical_log_level: strategy.critical_log_level(),
      critical_log_level_after: strategy.critical_log_level_after(),
    }
  }
}

struct RestartInProgress<T: 'static> {
  stash: VecDeque<StashedInput<T>>,
  stash_capacity: usize,
  waiting_children: Vec<ActorRef<Infallible>>,
  got_scheduled_restart: bool,
}

struct RestartState<T: 'static> {
  restart_count: u32,
  deadline: Option<Duration>,
  in_progress: Option<RestartInProgress<T>>,
  reset_timer: Option<Arc<dyn Cancellable>>,
  jitter_state: u64,
}

impl<T: 'static> RestartState<T> {
  fn new(seed: u64) -> Self {
    Self {
      restart_count: 0,
      deadline: None,
      in_progress: None,
      reset_timer: None,
      jitter_state: seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1),
    }
  }

  fn deadline_has_time_left(&self, now: Duration, is_backoff: bool) -> bool {
    if is_backoff {
      true
    } else {
      // `deadlineHasTimeLeft` is true before the first restart sets a deadline
      // (`Supervision.scala:219-221`).
      match self.deadline {
        | Some(end) => now < end,
        | None => true,
      }
    }
  }

  fn next_unit_f64(&mut self) -> f64 {
    // SplitMix64 step for deterministic no_std jitter in [0.0, 1.0).
    self.jitter_state = self.jitter_state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.jitter_state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    let mantissa = z >> 11;
    (mantissa as f64) * (1.0 / ((1_u64 << 53) as f64))
  }
}

/// Restarts a supervised behavior immediately or after an exponential backoff
/// delay, optionally stopping children and stashing incoming messages.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.RestartSupervisor`.
pub(crate) struct RestartSupervisor<T: 'static> {
  initial: Behavior<T>,
  matcher: FailureMatcher,
  config: RestartConfig,
  owner_id: u64,
  state: Mutex<RestartState<T>>,
}

impl<T: Send + 'static> RestartSupervisor<T> {
  pub(crate) fn restart(initial: Behavior<T>, matcher: FailureMatcher, strategy: &RestartSupervisorStrategy) -> Self {
    let owner_id = NEXT_SUPERVISOR_OWNER_ID.fetch_add(1, Ordering::Relaxed) as u64;
    Self {
      initial,
      matcher,
      config: RestartConfig::from_restart(strategy),
      owner_id,
      state: Mutex::new(RestartState::new(owner_id)),
    }
  }

  pub(crate) fn backoff(initial: Behavior<T>, matcher: FailureMatcher, strategy: &BackoffSupervisorStrategy) -> Self {
    let owner_id = NEXT_SUPERVISOR_OWNER_ID.fetch_add(1, Ordering::Relaxed) as u64;
    Self {
      initial,
      matcher,
      config: RestartConfig::from_backoff(strategy),
      owner_id,
      state: Mutex::new(RestartState::new(owner_id)),
    }
  }

  fn log_level_to_u8(level: LogLevel) -> u8 {
    match level {
      | LogLevel::Error => 0,
      | LogLevel::Warn => 1,
      | LogLevel::Info => 2,
      | LogLevel::Debug => 3,
      | LogLevel::Trace => 4,
    }
  }

  fn u8_to_log_level(code: u8) -> LogLevel {
    match code {
      | 0 => LogLevel::Error,
      | 1 => LogLevel::Warn,
      | 2 => LogLevel::Info,
      | 3 => LogLevel::Debug,
      | _ => LogLevel::Trace,
    }
  }

  fn effective_log_level(&self, error_count: u32) -> LogLevel {
    if !self.config.is_backoff {
      return self.config.log_level;
    }
    let selected = SupervisorDecision::select_backoff_log_level(
      error_count,
      self.config.critical_log_level_after,
      Self::log_level_to_u8(self.config.log_level),
      Self::log_level_to_u8(self.config.critical_log_level),
    );
    Self::u8_to_log_level(selected)
  }

  fn is_restarting(&self) -> bool {
    let guard = self.state.lock();
    guard.in_progress.is_some()
  }

  fn stash_input(&self, ctx: &mut dyn ActorContext<T>, input: StashedInput<T>) {
    let dropped_input = {
      let mut guard = self.state.lock();
      if let Some(progress) = guard.in_progress.as_mut() {
        if progress.stash.len() < progress.stash_capacity {
          progress.stash.push_back(input);
          None
        } else {
          Some(input)
        }
      } else {
        Some(input)
      }
    };
    if let Some(dropped) = dropped_input {
      ctx.publish_dropped(dropped.into_dropped_message(), "Stash is full in [RestartSupervisor]");
    }
  }

  fn calculate_backoff_delay(&self, restart_count: u32, jitter_unit: f64) -> Duration {
    let min_nanos = u64::try_from(self.config.min_backoff.as_nanos()).unwrap_or(u64::MAX);
    let max_nanos = u64::try_from(self.config.max_backoff.as_nanos()).unwrap_or(u64::MAX);
    let base_nanos = SupervisorDecision::capped_exponential_backoff_nanos(restart_count, min_nanos, max_nanos);
    if self.config.random_factor <= 0.0 {
      return Duration::from_nanos(base_nanos);
    }
    let factor = 1.0 + jitter_unit * self.config.random_factor;
    let scaled = (base_nanos as f64) * factor;
    let nanos =
      if scaled.is_finite() && scaled >= 0.0 && scaled <= (u64::MAX as f64) { scaled as u64 } else { max_nanos };
    Duration::from_nanos(nanos)
  }

  /// Turns a restart that an effector refuses into the failure itself.
  ///
  /// It comes before anything that a restart does: no child stops, no timer starts, the behavior gets
  /// no `PreRestart`, and the restart does not count.
  fn unless_refused(ctx: &mut dyn ActorContext<T>, decision: SupervisorDecision) -> SupervisorDecision {
    match decision {
      | SupervisorDecision::PrepareRestart | SupervisorDecision::SignalPreRestartAndPrepare
        if !ctx.effector_restart_gate().is_none_or(EffectorRestartGate::admits) =>
      {
        SupervisorDecision::Propagate
      },
      | decision => decision,
    }
  }

  fn clear_in_progress(&self) {
    let cleared = {
      let mut guard = self.state.lock();
      guard.in_progress.take()
    };
    drop(cleared);
  }

  fn prepare_restart(
    &self,
    ctx: &mut dyn ActorContext<T>,
    reset_window_if_expired: bool,
  ) -> Result<Behavior<T>, ActorError> {
    let now = ctx.now_monotonic();
    let stash_capacity = self.config.stash_capacity.unwrap_or_else(|| ctx.restart_stash_capacity());
    let children_to_stop = if self.config.stop_children { ctx.children() } else { Vec::new() };
    for child in &children_to_stop {
      ctx.unwatch_ref(child);
      ctx.watch_ref(child);
      ctx.stop_child(child);
    }

    let (old_timer, schedule_delay) = {
      let mut guard = self.state.lock();
      let old_timer = guard.reset_timer.take();
      let has_time_left =
        if reset_window_if_expired { guard.deadline_has_time_left(now, self.config.is_backoff) } else { true };
      let next_count =
        SupervisorDecision::update_restart_count(self.config.is_backoff, guard.restart_count, has_time_left);
      let delay_count = guard.restart_count;
      guard.restart_count = next_count;
      if !self.config.is_backoff && (!has_time_left || guard.deadline.is_none()) {
        guard.deadline = Some(now.saturating_add(self.config.within_time_range));
      }

      let existing_stash = guard.in_progress.take().map(|p| p.stash).unwrap_or_default();
      let got_scheduled_restart = !self.config.is_backoff;
      guard.in_progress = Some(RestartInProgress {
        stash: existing_stash,
        stash_capacity,
        waiting_children: children_to_stop.clone(),
        got_scheduled_restart,
      });

      let schedule_delay = if self.config.is_backoff {
        let jitter = guard.next_unit_f64();
        Some(self.calculate_backoff_delay(delay_count, jitter))
      } else {
        None
      };
      (old_timer, schedule_delay)
    };

    if let Some(timer) = old_timer {
      timer.cancel();
    }

    if let Some(delay) = schedule_delay {
      let scheduled =
        ctx.schedule_supervisor_signal(delay, SupervisorSignal::ScheduledRestart { owner_id: self.owner_id });
      drop(scheduled);
      Ok(Behaviors::empty())
    } else if children_to_stop.is_empty() {
      self.restart_completed(ctx, true)
    } else {
      Ok(Behaviors::empty())
    }
  }

  /// Starts the behavior again and replays the stash.
  ///
  /// `synchronous` is true when the restart follows its failure in the same
  /// call, with no child to wait for and no backoff delay.
  fn restart_completed(&self, ctx: &mut dyn ActorContext<T>, synchronous: bool) -> Result<Behavior<T>, ActorError> {
    ctx.cancel_all_timers();

    let (reset_schedule, stashed_inputs) = {
      let mut guard = self.state.lock();
      let stashed = match guard.in_progress.as_mut() {
        | Some(progress) => mem::take(&mut progress.stash),
        | None => VecDeque::new(),
      };
      let reset = if self.config.is_backoff { Some(guard.restart_count) } else { None };
      (reset, stashed)
    };

    if let Some(current_count) = reset_schedule {
      let timer = ctx.schedule_supervisor_signal(
        self.config.reset_backoff_after,
        SupervisorSignal::ResetRestartCount { current: current_count, owner_id: self.owner_id },
      );
      let prev = {
        let mut guard = self.state.lock();
        guard.reset_timer.replace(timer)
      };
      if let Some(old) = prev {
        old.cancel();
      }
    }

    let started = match FailureMatcher::run_intercepted(|| self.initial.clone().start(ctx)) {
      | Ok(behavior) => behavior.validate_as_initial(),
      | Err(error) => {
        self.restore_stash_front(stashed_inputs);
        return self.handle_restart_start_failure(ctx, error, synchronous);
      },
    };

    self.replay_stashed(ctx, started, stashed_inputs)
  }

  fn restore_stash_front(&self, mut inputs: VecDeque<StashedInput<T>>) {
    if inputs.is_empty() {
      return;
    }
    let mut guard = self.state.lock();
    if let Some(progress) = guard.in_progress.as_mut() {
      while let Some(item) = inputs.pop_back() {
        progress.stash.push_front(item);
      }
    }
    drop(guard);
    drop(inputs);
  }

  /// Lets `started` handle the inputs that waited for the restart, oldest
  /// first, and returns the behavior that results.
  ///
  /// Mirrors the `stashBuffer.unstashAll` of `restartCompleted`
  /// (`Supervision.scala:407-416`), in the steps of
  /// `StashBufferImpl.interpretUnstashedMessages`: the inputs behind one that
  /// stops the actor go to the dead letters, and while a behavior handles an
  /// input the context keeps it, so that a failure, which gets the layer of an
  /// [`UnstashException`], signals `PreRestart` or `PostStop` to it. `StashBuffer` itself
  /// needs messages of one type that are `Clone`, which the inputs of a
  /// supervisor are not.
  fn replay_stashed(
    &self,
    ctx: &mut dyn ActorContext<T>,
    started: Behavior<T>,
    mut inputs: VecDeque<StashedInput<T>>,
  ) -> Result<Behavior<T>, ActorError> {
    let mut behavior = started;
    if !behavior.is_alive() {
      Self::send_to_dead_letters(ctx, mem::take(&mut inputs));
    }
    while let Some(input) = inputs.pop_front() {
      let current = behavior;
      let kept = ctx.keep_behavior_on_failure(&current);
      let next = match UnstashException::wrapping(ctx, &current, |ctx| input.interpret(ctx, &current)) {
        | Ok(next) => next,
        | Err(error) => {
          self.restore_stash_front(inputs);
          return self.handle_runtime_failure(ctx, error, None);
        },
      };
      if kept {
        ctx.forget_behavior_on_failure();
      }
      if !next.is_alive() {
        Self::send_to_dead_letters(ctx, mem::take(&mut inputs));
        behavior = next;
        break;
      }
      // The behavior that handled an input has started what it answered, so
      // this only resolves `same` and `unhandled`.
      behavior = next.canonicalize(&current, ctx)?;
    }
    self.clear_in_progress();
    Ok(behavior)
  }

  fn send_to_dead_letters(ctx: &mut dyn ActorContext<T>, inputs: VecDeque<StashedInput<T>>) {
    for input in inputs {
      input.send_to_dead_letters(ctx);
    }
  }

  /// Decides on a failure of the first start of the behavior, as
  /// `handleExceptionOnStart` does (`Supervision.scala:298-315`).
  fn handle_start_failure(&self, ctx: &mut dyn ActorContext<T>, error: ActorError) -> Result<Behavior<T>, ActorError> {
    if !self.matcher.matches(&error) {
      self.clear_in_progress();
      return Err(error);
    }
    ctx.cancel_all_timers();
    let now = ctx.now_monotonic();
    let (decision, count_for_log) = {
      let guard = self.state.lock();
      let has_time_left = guard.deadline_has_time_left(now, self.config.is_backoff);
      let decision = SupervisorDecision::decide_restart_on_start(
        self.config.is_backoff,
        self.config.max_restarts,
        guard.restart_count,
        has_time_left,
      );
      (decision, guard.restart_count.saturating_add(1))
    };

    match Self::unless_refused(ctx, decision) {
      | SupervisorDecision::Propagate => {
        self.clear_in_progress();
        Err(error)
      },
      | SupervisorDecision::FailStopped => {
        self.clear_in_progress();
        FailureMatcher::log_failure(
          ctx,
          self.config.logging_enabled,
          self.effective_log_level(count_for_log),
          "RestartSupervisor",
          self.config.is_backoff.then_some(count_for_log),
          &error,
        );
        Ok(Behavior::failed(error))
      },
      | SupervisorDecision::PrepareRestart | SupervisorDecision::SignalPreRestartAndPrepare => {
        FailureMatcher::log_failure(
          ctx,
          self.config.logging_enabled,
          self.effective_log_level(count_for_log),
          "RestartSupervisor",
          self.config.is_backoff.then_some(count_for_log),
          &error,
        );
        self.prepare_restart(ctx, true)
      },
    }
  }

  /// Decides on a failure to start the behavior again after a restart, as
  /// `handleException` does inside `restartCompleted`
  /// (`Supervision.scala:337-355,425-433`).
  ///
  /// Within a synchronous chain of `Restart` restarts the window stays open and
  /// unlimited restarts propagate: Pekko resets an expired window there and
  /// restarts without a limit, so a setup that keeps failing restarts on the
  /// same stack until a fatal `StackOverflowError`; fraktor stops the chain at
  /// the limit, or at once without one
  /// ([`SupervisorDecision::decide_restart_on_chained_start`]).
  fn handle_restart_start_failure(
    &self,
    ctx: &mut dyn ActorContext<T>,
    error: ActorError,
    synchronous: bool,
  ) -> Result<Behavior<T>, ActorError> {
    if !self.matcher.matches(&error) {
      self.clear_in_progress();
      return Err(error);
    }
    ctx.cancel_all_timers();
    let now = ctx.now_monotonic();
    let (decision, count_for_log) = {
      let guard = self.state.lock();
      let decision = if synchronous && !self.config.is_backoff {
        SupervisorDecision::decide_restart_on_chained_start(self.config.max_restarts, guard.restart_count)
      } else {
        SupervisorDecision::decide_restart_on_failure(
          self.config.is_backoff,
          self.config.max_restarts,
          guard.restart_count,
          guard.deadline_has_time_left(now, self.config.is_backoff),
        )
      };
      (decision, guard.restart_count.saturating_add(1))
    };

    match Self::unless_refused(ctx, decision) {
      | SupervisorDecision::Propagate => {
        self.clear_in_progress();
        Err(error)
      },
      | SupervisorDecision::FailStopped => {
        self.clear_in_progress();
        FailureMatcher::log_failure(
          ctx,
          self.config.logging_enabled,
          self.effective_log_level(count_for_log),
          "RestartSupervisor",
          self.config.is_backoff.then_some(count_for_log),
          &error,
        );
        Ok(Behavior::failed(error))
      },
      | SupervisorDecision::PrepareRestart | SupervisorDecision::SignalPreRestartAndPrepare => {
        FailureMatcher::log_failure(
          ctx,
          self.config.logging_enabled,
          self.effective_log_level(count_for_log),
          "RestartSupervisor",
          self.config.is_backoff.then_some(count_for_log),
          &error,
        );
        self.prepare_restart(ctx, !synchronous)
      },
    }
  }

  fn handle_runtime_failure(
    &self,
    ctx: &mut dyn ActorContext<T>,
    error: ActorError,
    failed_behavior: Option<&Behavior<T>>,
  ) -> Result<Behavior<T>, ActorError> {
    if !self.matcher.matches(&error) {
      self.clear_in_progress();
      return Err(error);
    }
    ctx.cancel_all_timers();
    let now = ctx.now_monotonic();
    let (decision, count_for_log) = {
      let guard = self.state.lock();
      let has_time_left = guard.deadline_has_time_left(now, self.config.is_backoff);
      let decision = SupervisorDecision::decide_restart_on_failure(
        self.config.is_backoff,
        self.config.max_restarts,
        guard.restart_count,
        has_time_left,
      );
      (decision, guard.restart_count.saturating_add(1))
    };

    match Self::unless_refused(ctx, decision) {
      | SupervisorDecision::Propagate => {
        self.clear_in_progress();
        Err(error)
      },
      | SupervisorDecision::FailStopped => {
        self.clear_in_progress();
        FailureMatcher::log_failure(
          ctx,
          self.config.logging_enabled,
          self.effective_log_level(count_for_log),
          "RestartSupervisor",
          self.config.is_backoff.then_some(count_for_log),
          &error,
        );
        Ok(Behavior::failed(error))
      },
      | SupervisorDecision::PrepareRestart | SupervisorDecision::SignalPreRestartAndPrepare => {
        FailureMatcher::log_failure(
          ctx,
          self.config.logging_enabled,
          self.effective_log_level(count_for_log),
          "RestartSupervisor",
          self.config.is_backoff.then_some(count_for_log),
          &error,
        );
        let pre_restart_target = ctx.take_behavior_on_failure().or_else(|| failed_behavior.cloned());
        if let Some(target_behavior) = pre_restart_target {
          if let Err(pre_err) =
            FailureMatcher::run_intercepted(|| target_behavior.interpret_signal(ctx, &Signal::PreRestart))
          {
            let logger = ctx.log();
            let pre_err = logger.describe_failure(&pre_err).unwrap_or(pre_err);
            logger.log(LogLevel::Error, "failure during PreRestart", Some(FailureCause::from(pre_err)), None);
          }
        }
        self.prepare_restart(ctx, true)
      },
    }
  }
}

impl<T: Send + 'static> BehaviorInterceptor<T> for RestartSupervisor<T> {
  fn around_start(
    &self,
    ctx: &mut dyn ActorContext<T>,
    target: &PreStartTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    match FailureMatcher::run_intercepted(|| target.start(ctx)) {
      | Ok(behavior) => Ok(behavior),
      | Err(error) => self.handle_start_failure(ctx, error),
    }
  }

  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    if self.is_restarting() {
      self.stash_input(ctx, StashedInput::Message(message));
      return Ok(PartialReceive::Handled(Behaviors::same()));
    }
    match FailureMatcher::run_intercepted(|| target.apply(ctx, message)) {
      | Ok(received) => Ok(received),
      | Err(error) => {
        let failed = target.behavior().clone();
        self.handle_runtime_failure(ctx, error, Some(&failed)).map(PartialReceive::Handled)
      },
    }
  }

  fn around_bypassed_message(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
    target: &Behavior<T>,
    rewrap: Option<RewrapBehaviorFn<'_, T>>,
  ) -> Result<Behavior<T>, ActorError> {
    if self.is_restarting() {
      self.stash_input(ctx, StashedInput::Bypassed(message));
      return Ok(Behaviors::same());
    }
    match FailureMatcher::run_intercepted(|| ErasedContextView::<T>::deliver_bypassed(ctx, target, rewrap, message)) {
      | Ok(behavior) => Ok(behavior),
      | Err(error) => self.handle_runtime_failure(ctx, error, Some(target)),
    }
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    if self.is_restarting() {
      if matches!(signal, Signal::PostStop | Signal::PreRestart) {
        return target.apply(ctx, signal);
      }
      if let Some(terminated) = signal.terminated() {
        let ready_to_restart = {
          let mut guard = self.state.lock();
          if let Some(progress) = guard.in_progress.as_mut() {
            if let Some(pos) = progress.waiting_children.iter().position(|c| c == terminated.actor_ref()) {
              progress.waiting_children.swap_remove(pos);
              Some(progress.waiting_children.is_empty() && progress.got_scheduled_restart)
            } else {
              None
            }
          } else {
            None
          }
        };
        if let Some(ready) = ready_to_restart {
          return if ready { self.restart_completed(ctx, false) } else { Ok(Behaviors::same()) };
        }
      }
      self.stash_input(ctx, StashedInput::Signal(signal.clone()));
      return Ok(Behaviors::same());
    }

    match FailureMatcher::run_intercepted(|| target.apply(ctx, signal)) {
      | Ok(behavior) => Ok(behavior),
      | Err(error) => self.handle_runtime_failure(ctx, error, Some(target.behavior())),
    }
  }

  fn around_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: SupervisorSignal,
    target: &Behavior<T>,
    rewrap: Option<RewrapBehaviorFn<'_, T>>,
  ) -> Result<Behavior<T>, ActorError> {
    match signal {
      | SupervisorSignal::ScheduledRestart { owner_id } if owner_id == self.owner_id => {
        let ready = {
          let mut guard = self.state.lock();
          if let Some(progress) = guard.in_progress.as_mut() {
            progress.got_scheduled_restart = true;
            progress.waiting_children.is_empty()
          } else {
            false
          }
        };
        if ready {
          self.restart_completed(ctx, false)
        } else {
          Ok(Behaviors::same())
        }
      },
      | SupervisorSignal::ResetRestartCount { current, owner_id } if owner_id == self.owner_id => {
        let old_timer = {
          let mut guard = self.state.lock();
          if guard.restart_count == current {
            guard.restart_count = 0;
            guard.reset_timer.take()
          } else {
            None
          }
        };
        drop(old_timer);
        Ok(Behaviors::same())
      },
      | other => {
        let result = if let Some(erased) = ctx.as_erased_context() {
          let mut view = ErasedContextView::<T>::with_nested(erased, target, rewrap, false);
          FailureMatcher::run_intercepted(|| target.interpret_supervisor_signal(&mut view, other))
        } else {
          FailureMatcher::run_intercepted(|| target.interpret_supervisor_signal(ctx, other))
        };
        match result {
          | Ok(behavior) => Ok(behavior),
          | Err(error) => self.handle_runtime_failure(ctx, error, Some(target)),
        }
      },
    }
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.supervisor_matcher() == Some(self.matcher.target())
  }

  fn supervisor_matcher(&self) -> Option<Option<TypeId>> {
    Some(self.matcher.target())
  }
}
