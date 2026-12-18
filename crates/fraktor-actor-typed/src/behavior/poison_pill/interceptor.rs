// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Interceptor that stops a behavior on an unhandled `Signal::PoisonPill`.

use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{
    AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget, Signal,
    SignalTarget,
  },
  context::ActorContext,
};

/// Returns [`Behaviors::stopped`] for [`Signal::PoisonPill`] unless the target
/// behavior handles it.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.PoisonPillInterceptor`.
pub struct PoisonPillInterceptor<M: Send + 'static> {
  _marker: PhantomData<fn(M)>,
}

impl<M: Send + 'static> PoisonPillInterceptor<M> {
  /// Creates a new `PoisonPillInterceptor`.
  #[must_use]
  pub const fn new() -> Self {
    Self { _marker: PhantomData }
  }
}

impl<M: Send + 'static> Default for PoisonPillInterceptor<M> {
  fn default() -> Self {
    Self::new()
  }
}

impl<M: Send + 'static> BehaviorInterceptor<M, M> for PoisonPillInterceptor<M> {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<M>,
    message: M,
    target: &ReceiveTarget<'_, M>,
  ) -> Result<PartialReceive<M>, ActorError> {
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<M>,
    signal: &Signal,
    target: &SignalTarget<'_, M>,
  ) -> Result<Behavior<M>, ActorError> {
    if matches!(signal, Signal::PoisonPill) {
      let next = target.apply(ctx, signal)?;
      return Ok(if next.is_unhandled() { Behaviors::stopped() } else { next });
    }
    target.apply(ctx, signal)
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.is_poison_pill_interceptor()
  }

  fn is_poison_pill_interceptor(&self) -> bool {
    true
  }
}
