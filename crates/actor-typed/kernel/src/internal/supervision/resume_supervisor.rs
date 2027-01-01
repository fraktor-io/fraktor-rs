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

//! `BehaviorInterceptor` implementing `SupervisorStrategy::resume`.

use alloc::boxed::Box;
use core::{
  any::{Any, TypeId},
  marker::PhantomData,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{
    AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, Behaviors, PartialReceive, PreStartTarget, ReceiveTarget,
    Signal, SignalTarget,
  },
  context::ActorContext,
  internal::supervision::{CaughtFailure, FailureMatcher, SupervisorSignal},
  logging::LogLevel,
  stash::UnstashError,
};

/// Resumes message processing with the current behavior (or the stashed
/// behavior captured on unstash failure) when a matching failure occurs.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.ResumeSupervisor`.
use crate::internal::context::erased::ErasedContextView;
use crate::internal::context::erased::RewrapBehaviorFn;
pub(crate) struct ResumeSupervisor<T: 'static> {
  matcher: FailureMatcher,
  logging_enabled: bool,
  log_level: LogLevel,
  _marker: PhantomData<fn() -> T>,
}

impl<T: 'static> ResumeSupervisor<T> {
  pub(crate) const fn new(matcher: FailureMatcher, logging_enabled: bool, log_level: LogLevel) -> Self {
    Self { matcher, logging_enabled, log_level, _marker: PhantomData }
  }

  /// Goes on with the behavior that an unstash ran if `error` is the failure of that unstash, and with
  /// the current one after any other failure (`Supervision.scala:173-182`).
  fn handle_error(&self, ctx: &mut dyn ActorContext<T>, error: ActorError) -> Result<Behavior<T>, ActorError> {
    let failure = CaughtFailure::new(error);
    if self.matcher.matches(failure.error()) {
      FailureMatcher::log_failure(ctx, self.logging_enabled, self.log_level, "ResumeSupervisor", None, &failure);
      let unstashed =
        if UnstashError::recall_behavior(ctx, failure.error()) { ctx.take_behavior_on_failure() } else { None };
      Ok(unstashed.unwrap_or_else(Behaviors::same))
    } else {
      Err(failure.into_error())
    }
  }
}

impl<T: Send + 'static> BehaviorInterceptor<T> for ResumeSupervisor<T> {
  fn around_start(
    &self,
    ctx: &mut dyn ActorContext<T>,
    target: &PreStartTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    match FailureMatcher::run_intercepted(|| target.start(ctx)) {
      | Ok(behavior) => Ok(behavior),
      | Err(error) => self.handle_error(ctx, error),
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
    match FailureMatcher::run_intercepted(|| target.apply_in_place(ctx, slot)) {
      | Ok(next) => {
        if next.is_unhandled() {
          *declined = slot.take();
        }
        Ok(next)
      },
      | Err(error) => self.handle_error(ctx, error),
    }
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    match FailureMatcher::run_intercepted(|| target.apply(ctx, signal)) {
      | Ok(behavior) => Ok(behavior),
      | Err(error) => self.handle_error(ctx, error),
    }
  }

  fn around_bypassed_message(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
    target: &Behavior<T>,
    rewrap: Option<RewrapBehaviorFn<'_, T>>,
  ) -> Result<Behavior<T>, ActorError> {
    match FailureMatcher::run_intercepted(|| ErasedContextView::<T>::deliver_bypassed(ctx, target, rewrap, message)) {
      | Ok(behavior) => Ok(behavior),
      | Err(error) => self.handle_error(ctx, error),
    }
  }

  fn around_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: SupervisorSignal,
    target: &Behavior<T>,
    rewrap: Option<RewrapBehaviorFn<'_, T>>,
  ) -> Result<Behavior<T>, ActorError> {
    let result = if let Some(erased) = ctx.as_erased_context() {
      let mut view = ErasedContextView::<T>::with_nested(erased, target, rewrap, false);
      FailureMatcher::run_intercepted(|| target.interpret_supervisor_signal(&mut view, signal))
    } else {
      FailureMatcher::run_intercepted(|| target.interpret_supervisor_signal(ctx, signal))
    };
    match result {
      | Ok(behavior) => Ok(behavior),
      | Err(error) => self.handle_error(ctx, error),
    }
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.supervisor_matcher() == Some(self.matcher.target())
  }

  fn supervisor_matcher(&self) -> Option<Option<TypeId>> {
    Some(self.matcher.target())
  }
}
