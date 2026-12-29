// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The behavior that watches what a signal handler returns.

use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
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
    let keeps = next.is_same() || next.is_unhandled() || !next.is_alive();
    self.changed.fetch_or(!keeps, Ordering::Relaxed);
    Ok(next)
  }
}
