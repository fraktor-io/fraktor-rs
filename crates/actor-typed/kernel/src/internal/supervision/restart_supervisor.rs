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

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::supervision::{ActorError, FailureCause},
  drop_one_by_one::DropOneByOne,
  pattern::calculate_delay,
};
use fraktor_actor_typed_domain::supervision::SupervisorDecision;
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  behavior::{
    AnyBehaviorInterceptor, BackoffSupervisorStrategy, Behavior, BehaviorInterceptor, Behaviors, PartialReceive,
    PreStartTarget, ReceiveTarget, RestartSupervisorStrategy, Signal, SignalTarget,
  },
  context::{ActorContext, EffectorScope},
  internal::supervision::{CaughtFailure, FailureMatcher, RestartSupervisorError, StashedInput, SupervisorSignal},
  logging::LogLevel,
  stash::UnstashError,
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
  stash: DropOneByOne<VecDeque<StashedInput<T>>>,
  stash_capacity: usize,
  waiting_children: Vec<ActorRef<Infallible>>,
  got_scheduled_restart: bool,
}

struct RestartState<T: 'static> {
  restart_count: u32,
  deadline: Option<Duration>,
  in_progress: Option<RestartInProgress<T>>,
}

impl<T: 'static> RestartState<T> {
  fn new() -> Self {
    Self { restart_count: 0, deadline: None, in_progress: None }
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
      state: Mutex::new(RestartState::new()),
    }
  }

  pub(crate) fn backoff(initial: Behavior<T>, matcher: FailureMatcher, strategy: &BackoffSupervisorStrategy) -> Self {
    let owner_id = NEXT_SUPERVISOR_OWNER_ID.fetch_add(1, Ordering::Relaxed) as u64;
    Self {
      initial,
      matcher,
      config: RestartConfig::from_backoff(strategy),
      owner_id,
      state: Mutex::new(RestartState::new()),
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

  fn log_restart_failure(&self, ctx: &dyn ActorContext<T>, count_for_log: u32, failure: &CaughtFailure) {
    FailureMatcher::log_failure(
      ctx,
      self.config.logging_enabled,
      self.effective_log_level(count_for_log),
      "RestartSupervisor",
      self.config.is_backoff.then_some(count_for_log),
      failure,
    );
  }

  /// Sends `PreRestart` after `failure`, and logs `failure` after it. `nested` is the behavior below
  /// this supervisor, or `None` when the supervisor itself started a behavior or handed its stash out.
  ///
  /// `handleException` signals before `prepareRestart` logs
  /// (`Supervision.scala:348-361`), so a behavior gets `PreRestart` also when
  /// the logger panics.
  fn signal_pre_restart_and_log(
    &self,
    ctx: &mut dyn ActorContext<T>,
    nested: Option<&Behavior<T>>,
    count_for_log: u32,
    failure: &CaughtFailure,
  ) {
    if let Some((target, around)) = Self::take_pre_restart_target(ctx, failure.error(), nested) {
      let signal = || target.interpret_last_signal_below(around, ctx, &Signal::PreRestart);
      if let Err(pre_err) = FailureMatcher::run_intercepted(signal) {
        let pre_err = CaughtFailure::new(pre_err);
        let logger = ctx.log();
        let described = logger.describe_failure(pre_err.error()).unwrap_or_else(|| pre_err.error().clone());
        logger.log(LogLevel::Error, "failure during PreRestart", Some(FailureCause::from(described)), None);
      }
      // What an unstash at `PreRestart` keeps goes with its failure, which nobody handles.
      ctx.forget_behavior_on_failure();
    }
    self.log_restart_failure(ctx, count_for_log, failure);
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

  /// Turns a restart that an effector refuses into the failure itself.
  ///
  /// It comes before anything that a restart does: no child stops, no timer starts, the behavior gets
  /// no `PreRestart`, and the restart does not count.
  fn unless_refused(ctx: &mut dyn ActorContext<T>, decision: SupervisorDecision) -> SupervisorDecision {
    match decision {
      | SupervisorDecision::PrepareRestart | SupervisorDecision::SignalPreRestartAndPrepare
        if !ctx.effector_scope().is_none_or(EffectorScope::admits_restart) =>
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

    let schedule_delay = {
      let mut guard = self.state.lock();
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

      if self.config.is_backoff {
        Some(calculate_delay(delay_count, self.config.min_backoff, self.config.max_backoff, self.config.random_factor))
      } else {
        None
      }
    };

    if let Some(delay) = schedule_delay {
      // As in Pekko (`Supervision.scala:386`), nothing keeps the handle.
      drop(ctx.schedule_supervisor_signal(delay, SupervisorSignal::ScheduledRestart { owner_id: self.owner_id }));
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
        | None => DropOneByOne::default(),
      };
      let reset = if self.config.is_backoff { Some(guard.restart_count) } else { None };
      (reset, stashed)
    };

    if let Some(current_count) = reset_schedule {
      // An outdated reset arrives and does nothing (`Supervision.scala:245-250,403`).
      drop(ctx.schedule_supervisor_signal(
        self.config.reset_backoff_after,
        SupervisorSignal::ResetRestartCount { current: current_count, owner_id: self.owner_id },
      ));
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

  fn restore_stash_front(&self, mut inputs: DropOneByOne<VecDeque<StashedInput<T>>>) {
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

  /// Lets `started` handle the inputs that waited for the restart, and returns
  /// the behavior that results.
  ///
  /// Mirrors the `stashBuffer.unstashAll` of `restartCompleted`
  /// (`Supervision.scala:407-416`).
  fn replay_stashed(
    &self,
    ctx: &mut dyn ActorContext<T>,
    started: Behavior<T>,
    mut inputs: DropOneByOne<VecDeque<StashedInput<T>>>,
  ) -> Result<Behavior<T>, ActorError> {
    match StashedInput::unstash_all(ctx, started, &mut inputs) {
      | Ok(behavior) => {
        self.clear_in_progress();
        Ok(behavior)
      },
      | Err(error) => {
        self.restore_stash_front(inputs);
        self.handle_runtime_failure(ctx, error, None)
      },
    }
  }

  /// Decides on a failure of the first start of the behavior, as
  /// `handleExceptionOnStart` does (`Supervision.scala:298-315`).
  fn handle_start_failure(&self, ctx: &mut dyn ActorContext<T>, error: ActorError) -> Result<Behavior<T>, ActorError> {
    let failure = CaughtFailure::new(error);
    if !self.matcher.matches(failure.error()) {
      self.clear_in_progress();
      return Err(failure.into_error());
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
        Err(failure.into_error())
      },
      | SupervisorDecision::FailStopped => {
        self.clear_in_progress();
        self.log_restart_failure(ctx, count_for_log, &failure);
        Ok(Behavior::failed(failure.into_error()))
      },
      | SupervisorDecision::PrepareRestart | SupervisorDecision::SignalPreRestartAndPrepare => {
        self.log_restart_failure(ctx, count_for_log, &failure);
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
    let failure = CaughtFailure::new(error);
    if !self.matcher.matches(failure.error()) {
      self.clear_in_progress();
      return Err(failure.into_error());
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
        Err(failure.into_error())
      },
      | SupervisorDecision::FailStopped => {
        self.clear_in_progress();
        self.log_restart_failure(ctx, count_for_log, &failure);
        Ok(Behavior::failed(failure.into_error()))
      },
      | SupervisorDecision::PrepareRestart | SupervisorDecision::SignalPreRestartAndPrepare => {
        self.signal_pre_restart_and_log(ctx, None, count_for_log, &failure);
        self.prepare_restart(ctx, !synchronous)
      },
    }
  }

  /// Takes the behavior that gets `PreRestart` after `error`, and the number of interceptors around it
  /// that the signal goes past.
  ///
  /// Mirrors the `signalRestart` of `handleSignalException`, `handleReceiveException` and
  /// `restartCompleted` (`Supervision.scala:317-334, 417-422`). They signal the behavior of an
  /// `UnstashException`, which has no interceptor and no supervisor of the stack around it
  /// (`StashBufferImpl.scala:204-212`). After any other failure the signal goes to `nested`, through
  /// what is in there, and to nobody when this supervisor itself ran the behavior.
  fn take_pre_restart_target(
    ctx: &mut dyn ActorContext<T>,
    error: &ActorError,
    nested: Option<&Behavior<T>>,
  ) -> Option<(Behavior<T>, usize)> {
    let unstashed = if UnstashError::is_around(error) { Self::take_unstashed(ctx, nested.is_some()) } else { None };
    let Some(nested) = nested else {
      return unstashed;
    };
    // What an unstash outside this supervisor keeps is not the target, and must not stay behind.
    ctx.forget_behavior_on_failure();
    unstashed.or_else(|| Some((nested.clone(), 0)))
  }

  /// Takes the kept behavior that an unstash ran `is_nested` in the behavior below this supervisor or in
  /// `ctx` itself, and the number of interceptors around it.
  ///
  /// An unstash keeps its behavior once for each interceptor around it. This takes the one of this
  /// supervisor's message type with the fewest of them, which the signal then goes past. It answers
  /// `None` for what an unstash further out keeps.
  fn take_unstashed(ctx: &mut dyn ActorContext<T>, is_nested: bool) -> Option<(Behavior<T>, usize)> {
    let erased = ctx.as_erased_context()?;
    let depth = erased.nesting_depth() + usize::from(is_nested);
    let around = erased.kept_behavior_depth()?.checked_sub(depth)?;
    let kept = if is_nested {
      let kept = erased.take_nested_behavior_on_failure_erased(TypeId::of::<Behavior<T>>(), depth)?;
      *kept.downcast::<Behavior<T>>().ok()?
    } else {
      ctx.take_behavior_on_failure()?
    };
    Some((kept, around))
  }

  fn handle_runtime_failure(
    &self,
    ctx: &mut dyn ActorContext<T>,
    error: ActorError,
    failed_behavior: Option<&Behavior<T>>,
  ) -> Result<Behavior<T>, ActorError> {
    let failure = CaughtFailure::new(error);
    if !self.matcher.matches(failure.error()) {
      self.clear_in_progress();
      return Err(failure.into_error());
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
        Err(failure.into_error())
      },
      | SupervisorDecision::FailStopped => {
        self.clear_in_progress();
        self.log_restart_failure(ctx, count_for_log, &failure);
        Ok(Behavior::failed(failure.into_error()))
      },
      | SupervisorDecision::PrepareRestart | SupervisorDecision::SignalPreRestartAndPrepare => {
        self.signal_pre_restart_and_log(ctx, failed_behavior, count_for_log, &failure);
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
    let mut slot = Some(message);
    let mut declined = None;
    let next = self.around_receive_in_place(ctx, &mut slot, target, &mut declined)?;
    Ok(PartialReceive::from_slot(next, declined.or(slot), |untaken| ctx.discard_message(untaken)))
  }

  fn around_receive_in_place(
    &self,
    ctx: &mut dyn ActorContext<T>,
    slot: &mut Option<T>,
    target: &ReceiveTarget<'_, T>,
    declined: &mut Option<T>,
  ) -> Result<Behavior<T>, ActorError> {
    if self.is_restarting() {
      if let Some(message) = slot.take() {
        self.stash_input(ctx, StashedInput::Message(message));
      }
      return Ok(Behaviors::same());
    }
    match FailureMatcher::run_intercepted(|| target.apply_in_place(ctx, slot)) {
      | Ok(next) => {
        if next.is_unhandled() {
          *declined = slot.take();
        }
        Ok(next)
      },
      | Err(error) => {
        let failed = target.behavior().clone();
        self.handle_runtime_failure(ctx, error, Some(&failed))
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
            Some(progress.waiting_children.is_empty())
          } else {
            None
          }
        };
        match ready {
          | Some(true) => self.restart_completed(ctx, false),
          | Some(false) => Ok(Behaviors::same()),
          | None => Err(ActorError::from(RestartSupervisorError::UnexpectedScheduledRestart)),
        }
      },
      | SupervisorSignal::ResetRestartCount { current, owner_id } if owner_id == self.owner_id => {
        let mut guard = self.state.lock();
        if guard.restart_count == current {
          guard.restart_count = 0;
        }
        drop(guard);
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
