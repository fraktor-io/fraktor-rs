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

//! A behavior wrapped in an interceptor.

#[cfg(test)]
#[path = "interceptor_behavior_test.rs"]
mod tests;

use alloc::{boxed::Box, sync::Arc};
use core::{
  any::{type_name, Any, TypeId},
  fmt,
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::PanicPayload;
use fraktor_actor_typed_domain::behavior::InterceptorDecision;

use crate::{
  behavior::{
    error::BehaviorProtocolError, AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, PartialReceive,
    PreStartTarget, ReceiveTarget, Signal, SignalTarget,
  },
  context::{ActorContext, EffectorTurn},
  internal::{
    adapter::{actor::TypeMismatchMessage, carried::CarriedMessage},
    behavior::ErasedInterceptorBehavior,
    context::erased::ErasedContextView,
    supervision::SupervisorSignal,
    UserValue,
  },
};

/// Moves `value` from `A` to `B` without heap allocation when `A` and `B` are
/// the same concrete type.
fn cast_same_type<A: 'static, B: 'static>(value: A) -> B {
  let mut src = Some(value);
  let mut dst: Option<B> = None;
  if let Some(src_ref) = (&mut src as &mut dyn Any).downcast_mut::<Option<B>>() {
    dst = src_ref.take();
  }
  dst.expect("O equals I")
}

/// An interceptor and the behavior it intercepts.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.InterceptorImpl[O, I]`. Each
/// result is started and then de-duplicated: when the started behavior
/// already holds an interceptor that is the same as this one, it is returned
/// as it is; otherwise this interceptor wraps it again.
pub(crate) struct InterceptorBehavior<O: Send + 'static, I: Send + 'static = O> {
  interceptor: UserValue<Arc<dyn BehaviorInterceptor<O, I>>>,
  nested: UserValue<Behavior<I>>,
}

impl<O: Send + 'static, I: Send + 'static> InterceptorBehavior<O, I> {
  pub(crate) fn new(interceptor: Arc<dyn BehaviorInterceptor<O, I>>, nested: Behavior<I>) -> Self {
    Self { interceptor: UserValue::new(interceptor), nested: UserValue::new(nested) }
  }

  /// Returns this interceptor over `nested`.
  pub(crate) fn replace_nested(&self, nested: Behavior<I>) -> Self {
    Self::new(self.interceptor.clone(), nested)
  }

  fn view(&self) -> AnyBehaviorInterceptor<'_> {
    AnyBehaviorInterceptor::new(
      self.interceptor.as_ref(),
      self.interceptor.supervisor_matcher(),
      self.interceptor.transform_messages_info(),
      self.interceptor.is_poison_pill_interceptor(),
      self.interceptor.is_with_mdc_interceptor(),
    )
  }

  fn rewrap_boxed(&self, nested: &Behavior<I>) -> Box<dyn Any + Send> {
    Box::new(Behavior::intercepted(Arc::new(self.replace_nested(nested.clone()))))
  }

  /// Starts the intercepted behavior through the interceptor.
  ///
  /// Mirrors `InterceptorImpl.preStart`.
  pub(crate) fn pre_start(&self, ctx: &mut dyn ActorContext<O>) -> Result<Behavior<O>, ActorError> {
    let rewrap = |nested: &Behavior<I>| self.rewrap_boxed(nested);
    let started = self.interceptor.around_start(ctx, &PreStartTarget::new(&self.nested, Some(&rewrap)))?;
    self.deduplicate(started, ctx)
  }

  /// Returns whether `other` stands for this interceptor.
  ///
  /// Mirrors the `isSame` of `TransformMessagesInterceptor`
  /// (`InterceptorImpl.scala:226-236`), which throws for another matcher.
  /// [`BehaviorInterceptor::is_same`] has no failure, so the conflict is found
  /// here, where the start of the behavior returns it.
  fn is_duplicate(&self, other: &AnyBehaviorInterceptor<'_>) -> Result<bool, BehaviorProtocolError> {
    if let (Some((id, outer)), Some((other_id, inner))) =
      (self.interceptor.transform_messages_info(), other.transform_messages_info())
    {
      if matches!(
        InterceptorDecision::decide_transform_is_same(id, true, other_id),
        InterceptorDecision::TransformConflict
      ) {
        return Err(BehaviorProtocolError::TransformMessagesConflict { outer, inner });
      }
    }
    Ok(self.interceptor.is_same(other))
  }

  fn deduplicate(&self, result: Behavior<I>, ctx: &mut dyn ActorContext<O>) -> Result<Behavior<O>, ActorError> {
    if matches!(
      InterceptorDecision::decide_deduplicate(result.is_unhandled(), result.is_same(), result.is_alive(), false),
      InterceptorDecision::ReturnUnwrapped
    ) {
      return Ok(result.into_special_or_terminal::<O>());
    }
    if !result.needs_start() {
      return Ok(Behavior::intercepted(Arc::new(self.replace_nested(result))));
    }
    let started = if let Some(erased) = ctx.as_erased_context() {
      let rewrap = |nested: &Behavior<I>| self.rewrap_boxed(nested);
      let mut view = ErasedContextView::<I>::with_nested(
        erased,
        &self.nested,
        Some(&rewrap),
        TypeId::of::<O>() != TypeId::of::<I>(),
      );
      result.start(&mut view)?
    } else if TypeId::of::<O>() == TypeId::of::<I>() {
      let same_typed: Behavior<O> = cast_same_type(result);
      let started_o = same_typed.start(ctx)?;
      cast_same_type(started_o)
    } else {
      return Err(BehaviorProtocolError::MissingErasedContext.into());
    };
    if matches!(
      InterceptorDecision::decide_deduplicate(started.is_unhandled(), started.is_same(), started.is_alive(), false),
      InterceptorDecision::ReturnUnwrapped
    ) {
      return Ok(started.into_special_or_terminal::<O>());
    }
    let duplicate = started.exists_interceptor_in_stack(&|other| self.is_duplicate(other))?;
    match InterceptorDecision::decide_deduplicate(false, false, true, duplicate) {
      | InterceptorDecision::ReturnUnwrapped => {
        if TypeId::of::<O>() == TypeId::of::<I>() {
          Ok(cast_same_type(started))
        } else {
          Err(BehaviorProtocolError::IncompatibleDuplicate { outer: type_name::<O>(), inner: type_name::<I>() }.into())
        }
      },
      | _ => Ok(Behavior::intercepted(Arc::new(self.replace_nested(started)))),
    }
  }
}

impl<O: Send + 'static, I: Send + 'static> ErasedInterceptorBehavior<O> for InterceptorBehavior<O, I> {
  fn start_nested(&self, ctx: &mut dyn ActorContext<O>) -> Result<Option<Behavior<O>>, ActorError> {
    if !self.nested.needs_start() {
      return Ok(None);
    }
    let started = if let Some(erased) = ctx.as_erased_context() {
      let rewrap = |nested: &Behavior<I>| self.rewrap_boxed(nested);
      let mut view = ErasedContextView::<I>::with_nested(
        erased,
        &self.nested,
        Some(&rewrap),
        TypeId::of::<O>() != TypeId::of::<I>(),
      );
      self.nested.clone().start(&mut view)?
    } else if TypeId::of::<O>() == TypeId::of::<I>() {
      let same_typed: Behavior<O> = cast_same_type(self.nested.clone());
      let started_o = same_typed.start(ctx)?;
      cast_same_type(started_o)
    } else {
      return Err(BehaviorProtocolError::MissingErasedContext.into());
    };
    if started.is_instance(&self.nested) {
      Ok(None)
    } else {
      Ok(Some(Behavior::intercepted(Arc::new(self.replace_nested(started)))))
    }
  }

  fn receive_in_place(&self, ctx: &mut dyn ActorContext<O>, slot: &mut Option<O>) -> Result<Behavior<O>, ActorError> {
    let rewrap = |nested: &Behavior<I>| self.rewrap_boxed(nested);
    let target = ReceiveTarget::new(&self.nested, Some(&rewrap));
    let mut declined = None;
    let result = self.interceptor.around_receive_in_place(ctx, slot, &target, &mut declined)?;
    if let Some(declined) = declined {
      if TypeId::of::<O>() == TypeId::of::<I>() {
        *slot = Some(cast_same_type(declined));
      } else if let Some(erased) = ctx.as_erased_context() {
        erased.discard(CarriedMessage::new(declined).into_message());
      }
      return Ok(Behavior::unhandled());
    }
    self.deduplicate(result, ctx)
  }

  fn receive_any(
    &self,
    ctx: &mut dyn ActorContext<O>,
    message: Box<dyn Any + Send>,
  ) -> Result<PartialReceive<O>, ActorError> {
    let accepts_any = TypeId::of::<O>() == TypeId::of::<Box<dyn Any + Send>>()
      && !message.is::<EffectorTurn>()
      && !message.is::<TypeMismatchMessage>();
    let type_matches = (*message).type_id() == TypeId::of::<O>();
    match InterceptorDecision::decide_message_routing(accepts_any, type_matches) {
      | InterceptorDecision::Intercept => {
        let typed_message = if accepts_any {
          let wrapped: Box<dyn Any + Send> = Box::new(message);
          *wrapped.downcast::<O>().expect("O is Box<dyn Any + Send>")
        } else {
          *message.downcast::<O>().expect("message type matched O")
        };
        let mut slot = Some(typed_message);
        let next = self.receive_in_place(ctx, &mut slot)?;
        Ok(PartialReceive::from_slot(next, slot, |untaken| ctx.discard_message(untaken)))
      },
      | _ => {
        let rewrap = |nested: &Behavior<I>| self.rewrap_boxed(nested);
        let result = self.interceptor.around_bypassed_message(ctx, message, &self.nested, Some(&rewrap))?;
        self.deduplicate(result, ctx).map(PartialReceive::Handled)
      },
    }
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<O>, signal: &Signal) -> Result<Behavior<O>, ActorError> {
    let rewrap = |nested: &Behavior<I>| self.rewrap_boxed(nested);
    let result = self.interceptor.around_signal(ctx, signal, &SignalTarget::new(&self.nested, Some(&rewrap)))?;
    self.deduplicate(result, ctx)
  }

  fn receive_last_signal_below(
    &self,
    depth: usize,
    ctx: &mut dyn ActorContext<O>,
    signal: &Signal,
  ) -> Result<(), ActorError> {
    let Some(erased) = ctx.as_erased_context() else {
      return Err(BehaviorProtocolError::MissingErasedContext.into());
    };
    let rewrap = |nested: &Behavior<I>| self.rewrap_boxed(nested);
    let changes_type = TypeId::of::<O>() != TypeId::of::<I>();
    let mut view = ErasedContextView::<I>::with_nested(erased, &self.nested, Some(&rewrap), changes_type);
    self.nested.interpret_last_signal_below(depth, &mut view, signal)
  }

  fn receive_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<O>,
    signal: SupervisorSignal,
  ) -> Result<Behavior<O>, ActorError> {
    let rewrap = |nested: &Behavior<I>| self.rewrap_boxed(nested);
    let result = self.interceptor.around_supervisor_signal(ctx, signal, &self.nested, Some(&rewrap))?;
    self.deduplicate(result, ctx)
  }

  fn exists_interceptor_in_stack(
    &self,
    predicate: &dyn Fn(&AnyBehaviorInterceptor<'_>) -> Result<bool, BehaviorProtocolError>,
  ) -> Result<bool, BehaviorProtocolError> {
    Ok(predicate(&self.view())? || self.nested.exists_interceptor_in_stack(predicate)?)
  }

  fn without_interceptors(&self, predicate: &dyn Fn(&AnyBehaviorInterceptor<'_>) -> bool) -> Option<Behavior<O>> {
    let inner = self.nested.without_interceptors(predicate);
    if predicate(&self.view()) {
      let nested: Box<dyn Any> = Box::new(inner.unwrap_or_else(|| self.nested.clone()));
      return nested.downcast::<Behavior<O>>().ok().map(|nested| *nested);
    }
    inner.map(|inner| Behavior::intercepted(Arc::new(self.replace_nested(inner))))
  }

  fn map_innermost(&self, map: &mut dyn FnMut(Behavior<O>) -> Behavior<O>) -> Option<Behavior<O>> {
    let nested: Box<dyn Any> = Box::new(self.nested.clone());
    let mapped: Box<dyn Any> = Box::new(nested.downcast::<Behavior<O>>().ok()?.map_innermost(map));
    let nested = mapped.downcast::<Behavior<I>>().ok()?;
    Some(Behavior::intercepted(Arc::new(self.replace_nested(*nested))))
  }

  fn map_nested(&self, depth: usize, map: &mut dyn FnMut(Box<dyn Any>) -> Box<dyn Any>) -> Behavior<O> {
    Behavior::intercepted(Arc::new(self.replace_nested(self.nested.map_nested(depth, map))))
  }

  fn release(self: Arc<Self>, lost: &mut dyn FnMut(PanicPayload)) {
    if let Some(Self { interceptor, nested }) = Arc::into_inner(self) {
      interceptor.release(lost);
      nested.into_inner().release(lost);
    }
  }

  fn fmt_debug(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Interceptor({:?})", *self.nested)
  }
}
