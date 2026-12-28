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

//! The behavior that runs the post-persist side-effect callback inside the aggregate's interceptors.

use alloc::{boxed::Box, string::ToString, sync::Arc};
use core::any::Any;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::execution_host;
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::{ActorContext, EffectorScope, EffectorTurn},
};
use spin::Mutex;

use crate::EffectorError;

/// The side-effect callback of a write with its stored events and updated state.
pub(crate) type StoredContinuation<M> =
  Box<dyn FnOnce(&mut dyn ActorContext<M>) -> Result<Behavior<M>, ActorError> + Send>;

/// Stands for the innermost behavior of an aggregate while the post-persist callback runs.
///
/// State updates have already been applied to the host's state before this callback runs
/// (`Running.scala:558-566,797-833,1009-1041`), so if a supervisor resumes after the callback
/// fails, the aggregate continues with the updated state intact.
pub(crate) struct ContinuationBehavior<M: 'static> {
  inner: Behavior<M>,
  continuation: Arc<Mutex<Option<StoredContinuation<M>>>>,
}

impl<M: Send + 'static> ContinuationBehavior<M> {
  /// Runs `continuation` inside the interceptors of `current`, and returns the behavior that
  /// follows, never `same`.
  ///
  /// # Errors
  ///
  /// Returns [`EffectorError::CallbackNotInvoked`] when an interceptor drops the turn, or the
  /// callback's error if no supervisor inside `current` handled it.
  pub(crate) fn run(
    ctx: &mut dyn ActorContext<M>,
    current: &Behavior<M>,
    continuation: StoredContinuation<M>,
  ) -> Result<Behavior<M>, ActorError> {
    let slot = Arc::new(Mutex::new(Some(continuation)));
    let due = current
      .map_innermost(&mut |inner| Behavior::from_extensible(Arc::new(Self { inner, continuation: slot.clone() })));
    let next = due.interpret_any_message(ctx, Box::new(EffectorTurn))?.canonicalize(current, ctx)?;
    if slot.lock().take().is_some() {
      return Err(EffectorError::CallbackNotInvoked("an interceptor kept it back".to_string()).into());
    }
    Ok(next)
  }

  fn fire(&self, ctx: &mut dyn ActorContext<M>) -> Option<Result<Behavior<M>, ActorError>> {
    let mut continuation = Some(self.continuation.lock().take()?);
    let mut outcome = Ok(Behaviors::same());
    let caught = execution_host().catch(&mut || {
      if let Some(continuation) = continuation.take() {
        outcome = EffectorScope::with_current(ctx, &self.inner, |ctx| continuation(ctx)?.start(ctx));
      }
    });
    let outcome = caught.map_err(ActorError::from_panic_payload).and(outcome);
    Some(outcome.map(|next| if next.is_same() || next.is_unhandled() { self.inner.clone() } else { next }))
  }
}

impl<M: Send + 'static> ExtensibleBehavior<M> for ContinuationBehavior<M> {
  fn receive(&self, ctx: &mut dyn ActorContext<M>, message: M) -> Result<Behavior<M>, ActorError> {
    self.fire(ctx).unwrap_or_else(|| ctx.try_delegate(self.inner.clone(), message))
  }

  fn receive_any(
    &self,
    ctx: &mut dyn ActorContext<M>,
    message: Box<dyn Any + Send>,
  ) -> Result<Behavior<M>, ActorError> {
    self.fire(ctx).unwrap_or_else(|| self.inner.interpret_any_message(ctx, message))
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    self.inner.interpret_signal(ctx, signal)
  }
}
