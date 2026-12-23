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

//! The behavior that watches what a signal handler returns.

use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  behavior::{Behavior, ExtensibleBehavior, Signal},
  context::ActorContext,
};

/// Stands for the innermost behavior of an aggregate while the aggregate handles one signal.
///
/// Only a guard inside the interceptors can tell a behavior that the handler returned from one that
/// a supervisor installed.
pub(crate) struct SignalGuard<M: 'static> {
  inner: Behavior<M>,
  changed: Arc<AtomicBool>,
}

impl<M: Send + 'static> SignalGuard<M> {
  /// Lets `behavior` handle `signal`. Returns the next behavior, and whether the handler itself
  /// returned another one.
  pub(crate) fn interpret(
    behavior: &Behavior<M>,
    ctx: &mut dyn ActorContext<M>,
    signal: &Signal,
  ) -> Result<(Behavior<M>, bool), ActorError> {
    let changed = Arc::new(AtomicBool::new(false));
    let guarded = behavior
      .map_innermost(&mut |inner| Behavior::from_extensible(Arc::new(Self { inner, changed: changed.clone() })));
    let next = guarded.interpret_signal(ctx, signal)?;
    Ok((next, changed.load(Ordering::Relaxed)))
  }
}

impl<M: Send + 'static> ExtensibleBehavior<M> for SignalGuard<M> {
  fn receive(&self, ctx: &mut dyn ActorContext<M>, message: M) -> Result<Behavior<M>, ActorError> {
    ctx.try_delegate(self.inner.clone(), message)
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<M>, signal: &Signal) -> Result<Behavior<M>, ActorError> {
    let next = self.inner.interpret_signal(ctx, signal)?;
    let keeps = next.is_same() || next.is_unhandled() || !next.is_alive() || contains_whole_actor(ctx, &next);
    self.changed.fetch_or(!keeps, Ordering::Relaxed);
    Ok(next)
  }
}

/// Returns whether `behavior` contains the behavior of the whole actor, and with it the effector's
/// host.
///
/// A stash that unstashes to `same` returns such a behavior (`StashBufferImpl.scala:233-241`).
pub(crate) fn contains_whole_actor<M: 'static>(ctx: &dyn ActorContext<M>, behavior: &Behavior<M>) -> bool {
  innermost(behavior).is_instance(&innermost(&ctx.current_behavior()))
}

/// Returns the behavior inside the interceptors of `behavior`.
pub(crate) fn innermost<M: 'static>(behavior: &Behavior<M>) -> Behavior<M> {
  let mut found = behavior.clone();
  behavior.map_innermost(&mut |inner| {
    found = inner.clone();
    inner
  });
  found
}
