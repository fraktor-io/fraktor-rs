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

//! The behavior that runs the callback of a write inside the aggregate's interceptors.

use alloc::{boxed::Box, sync::Arc};
use core::any::Any;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_port::execution_host;
use fraktor_actor_typed::{
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::ActorContext,
};
use spin::Mutex;

use crate::{
  internal::{failure_text, innermost},
  EffectorError,
};

/// The callback of a write with its events.
pub(crate) type StoredContinuation<M> =
  Box<dyn FnOnce(&mut dyn ActorContext<M>) -> Result<Behavior<M>, ActorError> + Send>;

/// The message that starts the callback.
struct Stored;

/// A callback that waits to run, and how it failed.
struct Callback<M: 'static> {
  continuation: Option<StoredContinuation<M>>,
  failure: Option<ActorError>,
}

/// Stands for the innermost behavior of an aggregate while the callback of a write runs.
///
/// The interceptors around it treat the callback as they treat a command: they wrap the behavior
/// that it returns, and a supervisor handles its failure.
pub(crate) struct ContinuationBehavior<M: 'static> {
  inner: Behavior<M>,
  callback: Arc<Mutex<Callback<M>>>,
}

impl<M: Send + 'static> ContinuationBehavior<M> {
  /// Runs `continuation` inside the interceptors of `current`, and returns the behavior that
  /// follows, never `same`.
  ///
  /// # Errors
  ///
  /// Returns [`EffectorError::CallbackFailed`] when a supervisor resumes after the callback failed
  /// and `current` stays. It does not know the stored events, whereas Pekko applies them to the state
  /// before it runs a side effect (`Running.scala:797-833, 1009-1041`).
  pub(crate) fn run(
    ctx: &mut dyn ActorContext<M>,
    current: &Behavior<M>,
    continuation: StoredContinuation<M>,
  ) -> Result<Behavior<M>, ActorError> {
    let callback = Arc::new(Mutex::new(Callback { continuation: Some(continuation), failure: None }));
    let due = current
      .map_innermost(&mut |inner| Behavior::from_extensible(Arc::new(Self { inner, callback: callback.clone() })));
    let next = due.interpret_any_message(ctx, Box::new(Stored))?.canonicalize(current, ctx)?;
    let (kept_back, failure) = {
      let mut callback = callback.lock();
      (callback.continuation.take(), callback.failure.take())
    };
    match (kept_back, failure) {
      | (Some(continuation), _) => Self::run_kept_back(ctx, next, continuation),
      | (None, Some(failure)) if next.is_alive() && Self::stays(&next, current, &due) => {
        Err(EffectorError::CallbackFailed(failure_text(ctx, &failure)).into())
      },
      | (None, _) => Ok(next),
    }
  }

  /// Returns whether `next` still runs the behavior of `current`. A failed unstash in the callback
  /// leaves another one, which the callback made after the write (`StashBufferImpl.scala:211`).
  fn stays(next: &Behavior<M>, current: &Behavior<M>, due: &Behavior<M>) -> bool {
    let next = innermost(next);
    next.is_instance(&innermost(current)) || next.is_instance(&innermost(due))
  }

  /// Runs a callback that an interceptor kept back. The events are stored, so the callback still has
  /// to run once.
  fn run_kept_back(
    ctx: &mut dyn ActorContext<M>,
    current: Behavior<M>,
    continuation: StoredContinuation<M>,
  ) -> Result<Behavior<M>, ActorError> {
    let next = continuation(ctx)?.start(ctx)?;
    if next.is_same() || next.is_unhandled() {
      return Ok(current);
    }
    if !next.is_alive() {
      return Ok(next);
    }
    Ok(current.map_innermost(&mut |_| next.clone()))
  }

  fn fire(&self, ctx: &mut dyn ActorContext<M>) -> Option<Result<Behavior<M>, ActorError>> {
    let mut continuation = Some(self.callback.lock().continuation.take()?);
    let mut outcome = Ok(Behaviors::same());
    let caught = execution_host().catch(&mut || {
      if let Some(continuation) = continuation.take() {
        outcome = continuation(ctx).and_then(|next| next.start(ctx));
      }
    });
    let outcome = caught.map_err(ActorError::from_panic_payload).and(outcome);
    if let Err(failure) = &outcome {
      self.callback.lock().failure = Some(failure.clone());
    }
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
