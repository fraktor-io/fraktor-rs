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

//! Mutable behavior corresponding to Pekko's scaladsl AbstractBehavior.

use alloc::sync::Arc;
use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::PanicPayload;

use super::{ErasedStatefulBehavior, ExclusiveBorrowCell, OwnedBehaviorState};
use crate::{
  behavior::{Behavior, ExtensibleBehavior, Signal},
  context::ActorContext,
  internal::UserValue,
};

/// The callbacks live alongside the one instance they both operate on.
pub(crate) struct StatefulBehavior<T: 'static, S, F, G> {
  state: UserValue<ExclusiveBorrowCell<OwnedBehaviorState<S>>>,
  on_message: UserValue<F>,
  on_signal: UserValue<Option<G>>,
  marker: PhantomData<fn(T) -> Behavior<T>>,
}

impl<T: 'static, S, F, G> StatefulBehavior<T, S, F, G> {
  pub(crate) const fn new(state: S, on_message: F, on_signal: Option<G>) -> Self {
    Self {
      state: UserValue::new(ExclusiveBorrowCell::new(OwnedBehaviorState::new(state))),
      on_message: UserValue::new(on_message),
      on_signal: UserValue::new(on_signal),
      marker: PhantomData,
    }
  }
}

impl<T: 'static, S, F, G> ErasedStatefulBehavior<T> for StatefulBehavior<T, S, F, G>
where
  S: Send,
  F: Fn(&mut S, &mut dyn ActorContext<T>, T) -> Result<Behavior<T>, ActorError> + Send + Sync,
  G: Fn(&mut S, &mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync,
{
  fn receive_in_place(&self, ctx: &mut dyn ActorContext<T>, slot: &mut Option<T>) -> Result<Behavior<T>, ActorError> {
    let mut state = self.state.try_borrow_mut()?;
    let value = state.for_context(ctx)?;
    (self.on_message)(value, ctx, slot.take().expect("a behavior is handed a message"))
  }

  fn release(self: Arc<Self>, lost: &mut dyn FnMut(PanicPayload)) {
    if let Some(Self { state, on_message, on_signal, .. }) = Arc::into_inner(self) {
      state.release(lost);
      on_message.release(lost);
      on_signal.release(lost);
    }
  }
}

impl<T: 'static, S, F, G> ExtensibleBehavior<T> for StatefulBehavior<T, S, F, G>
where
  S: Send,
  F: Fn(&mut S, &mut dyn ActorContext<T>, T) -> Result<Behavior<T>, ActorError> + Send + Sync,
  G: Fn(&mut S, &mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync,
{
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    self.receive_in_place(ctx, &mut Some(message))
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    let mut state = self.state.try_borrow_mut()?;
    let value = state.for_context(ctx)?;
    let next = match &*self.on_signal {
      | Some(handler) => handler(value, ctx, signal)?,
      | None => Behavior::unhandled(),
    };
    match signal {
      | Signal::MessageAdaptionFailure(failure) if next.is_unhandled() => Err(failure.exception().clone()),
      | _ => Ok(next),
    }
  }
}
