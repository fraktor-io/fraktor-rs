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

//! The interceptor that lets a system end in order when its guardian stops.

use alloc::boxed::Box;
use core::{any::Any, marker::PhantomData};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, BehaviorInterceptor, PartialReceive, ReceiveTarget, Signal, SignalTarget},
  context::ActorContext,
  internal::{
    context::erased::{ErasedContextView, RewrapBehaviorFn},
    supervision::SupervisorSignal,
  },
};

/// Terminates the system when an input stops the guardian.
///
/// Mirrors `GuardianStopInterceptor` (`GuardianStartupBehavior.scala:57-90`).
/// The system ends anyway once its guardian has stopped, but the coordinated
/// shutdown is part of [`ActorSystem::terminate`] alone. Pekko intercepts `Any`,
/// so this one also looks at a message of another type than `T`, and at the
/// timers of a supervisor.
///
/// [`ActorSystem::terminate`]: crate::actor_system::ActorSystem::terminate
pub(crate) struct GuardianStopInterceptor<T> {
  _message: PhantomData<fn(T)>,
}

impl<T: Send + 'static> GuardianStopInterceptor<T> {
  pub(crate) const fn new() -> Self {
    Self { _message: PhantomData }
  }

  /// Terminates the system if `next` has stopped. Only the stubbed system of a
  /// test kit has no typed system to terminate.
  ///
  /// Returns `next`, so that the actor can still send `PostStop` to the
  /// behavior it ran before.
  fn intercept_stopped(ctx: &dyn ActorContext<T>, next: Behavior<T>) -> Behavior<T> {
    if !next.is_alive() {
      if let Some(system) = ctx.system().as_typed_system() {
        system.terminate();
      }
    }
    next
  }
}

impl<T: Send + 'static> BehaviorInterceptor<T> for GuardianStopInterceptor<T> {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    Ok(match target.apply(ctx, message)? {
      | PartialReceive::Handled(next) => PartialReceive::Handled(Self::intercept_stopped(ctx, next)),
      | unhandled => unhandled,
    })
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    let next = target.apply(ctx, signal)?;
    Ok(Self::intercept_stopped(ctx, next))
  }

  fn around_bypassed_message(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
    target: &Behavior<T>,
    rewrap: Option<RewrapBehaviorFn<'_, T>>,
  ) -> Result<Behavior<T>, ActorError> {
    let next = ErasedContextView::<T>::deliver_bypassed(ctx, target, rewrap, message)?;
    Ok(Self::intercept_stopped(ctx, next))
  }

  fn around_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: SupervisorSignal,
    target: &Behavior<T>,
    rewrap: Option<RewrapBehaviorFn<'_, T>>,
  ) -> Result<Behavior<T>, ActorError> {
    let next = if let Some(erased) = ctx.as_erased_context() {
      let mut view = ErasedContextView::with_nested(erased, target, rewrap, false);
      target.interpret_supervisor_signal(&mut view, signal)
    } else {
      target.interpret_supervisor_signal(ctx, signal)
    };
    Ok(Self::intercept_stopped(ctx, next?))
  }
}
