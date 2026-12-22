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

//! Interceptor that applies static and per-message MDC entries to the actor logger.

use alloc::{collections::BTreeMap, string::String, sync::Arc};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{
    AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, PartialReceive, PreStartTarget, ReceiveTarget, Signal,
    SignalTarget,
  },
  context::ActorContext,
};

/// Per-message MDC extractor function.
type MdcForMessage<T> = Arc<dyn Fn(&T) -> BTreeMap<String, String> + Send + Sync>;

/// Interceptor that populates the actor logger's MDC before starting,
/// receiving messages, or handling signals, and clears it afterwards.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.WithMdcBehaviorInterceptor`.
pub(crate) struct WithMdcBehaviorInterceptor<T: Send + 'static> {
  static_mdc: BTreeMap<String, String>,
  mdc_for_message: MdcForMessage<T>,
}

impl<T: Send + 'static> WithMdcBehaviorInterceptor<T> {
  pub(crate) fn new<F>(static_mdc: BTreeMap<String, String>, mdc_for_message: Arc<F>) -> Self
  where
    F: Fn(&T) -> BTreeMap<String, String> + Send + Sync + 'static,
  {
    Self { static_mdc, mdc_for_message }
  }

  fn merged_mdc(&self, dynamic: BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut merged = self.static_mdc.clone();
    merged.extend(dynamic);
    merged
  }
}

/// Clears the MDC of the context's logger when dropped, also on unwinding.
struct MdcScope<'a, T: 'static> {
  ctx: &'a mut dyn ActorContext<T>,
}

impl<T: 'static> Drop for MdcScope<'_, T> {
  fn drop(&mut self) {
    self.ctx.log().clear_mdc();
  }
}

impl<T: Send + 'static> BehaviorInterceptor<T, T> for WithMdcBehaviorInterceptor<T> {
  fn around_start(
    &self,
    ctx: &mut dyn ActorContext<T>,
    target: &PreStartTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    ctx.log().set_mdc(&self.static_mdc);
    let scope = MdcScope { ctx };
    // Mirrors `aroundStart`: the outermost MDC wins, so nested ones are removed.
    let started = target.start(scope.ctx)?;
    Ok(started.without_interceptors(&|other| self.is_same(other)).unwrap_or(started))
  }

  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    // The guard comes first: `mdcForMessage` runs inside Pekko's try/finally.
    let scope = MdcScope { ctx };
    let merged = self.merged_mdc((self.mdc_for_message)(&message));
    scope.ctx.log().set_mdc(&merged);
    target.apply(scope.ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    ctx.log().set_mdc(&self.static_mdc);
    let scope = MdcScope { ctx };
    target.apply(scope.ctx, signal)
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.is_with_mdc_interceptor()
  }

  fn is_with_mdc_interceptor(&self) -> bool {
    true
  }
}
