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

//! A wrapper that sees the inputs of a behavior first.

use alloc::boxed::Box;
use core::{
  any::{Any, TypeId},
  panic::Location,
  ptr,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{AnyBehaviorInterceptor, Behavior, PartialReceive, PreStartTarget, ReceiveTarget, Signal, SignalTarget},
  context::ActorContext,
  internal::{
    context::erased::{ErasedContextView, RewrapBehaviorFn},
    supervision::SupervisorSignal,
  },
};

/// Sees the start, the messages and the signals of a behavior before it does.
///
/// Mirrors `org.apache.pekko.actor.typed.BehaviorInterceptor[Outer, Inner]`.
/// The outer message type `O` and inner message type `I` may differ; `I`
/// defaults to `O` for same-type interceptors. One interceptor instance stays
/// with the behavior stack it was made for across every message, so state an
/// interceptor keeps lives in the interceptor itself. Only one interceptor
/// that [`is_same`](Self::is_same) as another stays in one behavior stack.
pub trait BehaviorInterceptor<O: Send + 'static, I: Send + 'static = O>: Any + Send + Sync {
  /// Intercepts the start of the behavior.
  ///
  /// Mirrors `aroundStart`. The default starts the intercepted behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when starting the intercepted behavior fails.
  fn around_start(
    &self,
    ctx: &mut dyn ActorContext<O>,
    target: &PreStartTarget<'_, I>,
  ) -> Result<Behavior<I>, ActorError> {
    target.start(ctx)
  }

  /// Intercepts a message. Pass it on with `target`, or handle it here.
  ///
  /// Mirrors `aroundReceive`. On typed delivery with the same outer and inner
  /// type, [`PartialReceive::Unhandled`] returns the declined value for
  /// publication in `UnhandledMessage`. A type conversion cannot recover
  /// the original outer message.
  ///
  /// When migrating an interceptor that returned `Result<Behavior<I>, ActorError>`,
  /// return `target.apply(ctx, message)` directly on delegation. Wrap a local
  /// behavior in [`PartialReceive::Handled`] when the interceptor took the message.
  ///
  /// ```
  /// use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  /// use fraktor_actor_typed_kernel::{
  ///   behavior::{BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  ///   context::ActorContext,
  /// };
  ///
  /// struct Filter;
  ///
  /// impl BehaviorInterceptor<String> for Filter {
  ///   fn around_receive(
  ///     &self,
  ///     ctx: &mut dyn ActorContext<String>,
  ///     message: String,
  ///     target: &ReceiveTarget<'_, String>,
  ///   ) -> Result<PartialReceive<String>, ActorError> {
  ///     if message.is_empty() {
  ///       return Ok(PartialReceive::Handled(Behaviors::same()));
  ///     }
  ///     target.apply(ctx, message)
  ///   }
  /// }
  /// ```
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when message interception or delegation fails.
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<O>,
    message: O,
    target: &ReceiveTarget<'_, I>,
  ) -> Result<PartialReceive<I>, ActorError>;

  /// Intercepts the message in `slot` as [`Self::around_receive`] does, and puts
  /// a message that the intercepted behavior gives back into `declined`.
  ///
  /// Not for applications. An interceptor of this crate that only passes the
  /// message on leaves it in the slot, as each call that takes it by value
  /// copies it.
  #[doc(hidden)]
  fn around_receive_in_place(
    &self,
    ctx: &mut dyn ActorContext<O>,
    slot: &mut Option<O>,
    target: &ReceiveTarget<'_, I>,
    declined: &mut Option<I>,
  ) -> Result<Behavior<I>, ActorError> {
    let message = slot.take().expect("an interceptor is handed a message");
    Ok(self.around_receive(ctx, message, target)?.into_behavior_returning(declined))
  }

  /// Intercepts a signal.
  ///
  /// Mirrors `aroundSignal`. The default passes the signal on.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when signal interception or delegation fails.
  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<O>,
    signal: &Signal,
    target: &SignalTarget<'_, I>,
  ) -> Result<Behavior<I>, ActorError> {
    target.apply(ctx, signal)
  }

  /// Returns whether `other` stands for this interceptor, so that a behavior
  /// stack keeps only one of them.
  ///
  /// Mirrors `isSame`. The default is identity.
  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    ptr::addr_eq(self as *const Self, other.as_any() as *const dyn Any)
  }

  /// Delivers `message`, whose type is not `O`, to `target`, the behavior
  /// this interceptor wraps.
  ///
  /// Pekko's supervisors intercept messages of any class
  /// (`AbstractSupervisor` is a `BehaviorInterceptor[Any, I]`), so a
  /// supervisor overrides this to handle the failures of such a message. The
  /// default hands the message on, as `InterceptorImpl.receive` does for a
  /// message its interceptor does not intercept.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when `target` fails with the message.
  #[doc(hidden)]
  fn around_bypassed_message(
    &self,
    ctx: &mut dyn ActorContext<O>,
    message: Box<dyn Any + Send>,
    target: &Behavior<I>,
    rewrap: Option<RewrapBehaviorFn<'_, I>>,
  ) -> Result<Behavior<I>, ActorError> {
    ErasedContextView::<I>::deliver_bypassed(ctx, target, rewrap, message)
  }

  /// Delivers an internal supervision timer signal through the interceptor stack.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when restarting or replaying stashed inputs fails.
  #[doc(hidden)]
  fn around_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<O>,
    signal: SupervisorSignal,
    target: &Behavior<I>,
    rewrap: Option<RewrapBehaviorFn<'_, I>>,
  ) -> Result<Behavior<I>, ActorError> {
    if let Some(erased) = ctx.as_erased_context() {
      let mut view =
        ErasedContextView::<I>::with_nested(erased, target, rewrap, TypeId::of::<O>() != TypeId::of::<I>());
      return target.interpret_supervisor_signal(&mut view, signal);
    }
    if TypeId::of::<O>() == TypeId::of::<I>() {
      let nested: Behavior<O> =
        *(Box::new(target.clone()) as Box<dyn Any>).downcast::<Behavior<O>>().expect("O equals I");
      let next = nested.interpret_supervisor_signal(ctx, signal)?;
      return Ok(*(Box::new(next) as Box<dyn Any>).downcast::<Behavior<I>>().expect("O equals I"));
    }
    Ok(Behavior::same())
  }

  /// Returns the target error matcher when this interceptor is a typed supervisor.
  #[doc(hidden)]
  fn supervisor_matcher(&self) -> Option<Option<TypeId>> {
    None
  }

  /// Returns the matcher identity and definition location when this interceptor
  /// is a `transform_messages` interceptor.
  #[doc(hidden)]
  fn transform_messages_info(&self) -> Option<(u64, &'static Location<'static>)> {
    None
  }

  /// Returns whether this interceptor is a
  /// [`PoisonPillInterceptor`](crate::behavior::poison_pill::PoisonPillInterceptor).
  #[doc(hidden)]
  fn is_poison_pill_interceptor(&self) -> bool {
    false
  }

  /// Returns whether this interceptor is a `WithMdcBehaviorInterceptor`.
  #[doc(hidden)]
  fn is_with_mdc_interceptor(&self) -> bool {
    false
  }
}
