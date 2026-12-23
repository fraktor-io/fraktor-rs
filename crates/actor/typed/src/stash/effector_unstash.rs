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

//! An unstash that an effector carries out one message at a time.

use alloc::{boxed::Box, sync::Arc};
use core::{
  any::Any,
  ptr,
  sync::atomic::{AtomicBool, Ordering},
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, ExtensibleBehavior, Signal},
  context::{ActorContext, EffectorScope},
  internal::context::erased::{ErasedActorContext, ErasedContextView},
  stash::StashBuffer,
};

/// The messages of a stash that an aggregate asked its effector to handle.
///
/// Only for `EventSourcedEffector` of `fraktor-persistence-typed`. It counts the messages, as Pekko's
/// `unstashAllInProgress` does (`StashManagement.scala:142-163`). The messages stay in the stash until
/// their turn, so they keep their order and count against its capacity.
#[doc(hidden)]
#[derive(Clone)]
pub struct EffectorUnstash {
  source: Arc<dyn Source>,
  remaining: usize,
  /// The number of messages in the stash when the aggregate asked.
  size: usize,
  /// The number of interceptors around the code that asked.
  depth: usize,
}

impl EffectorUnstash {
  pub(crate) fn new<T: Clone + Send + 'static>(
    buffer: StashBuffer<T>,
    wrap: impl Fn(T) -> T + Send + Sync + 'static,
    count: usize,
    size: usize,
    depth: usize,
  ) -> Self {
    Self { source: Arc::new(Wrapped { buffer, wrap: Arc::new(wrap) }), remaining: count, size, depth }
  }

  /// Limits those of `unstashes` that ask for the same stash to the messages that it held when the
  /// aggregate asked for this one. The first ones keep the most.
  ///
  /// So a message that is stashed again waits for the next request (`StashManagement.scala:93-97,
  /// 162-163`).
  pub fn limit(&self, unstashes: &mut [Self]) {
    let mut left = self.size;
    for unstash in unstashes {
      if ptr::addr_eq(self.source.address(), unstash.source.address()) {
        unstash.remaining = unstash.remaining.min(left);
        left -= unstash.remaining;
      }
    }
  }

  /// Counts one message, and returns whether the stash holds it.
  pub fn begin_turn(&mut self) -> bool {
    if self.remaining == 0 || self.source.is_empty() {
      return false;
    }
    self.remaining -= 1;
    true
  }

  /// Lets `current` handle the oldest message, and returns the behavior that it returns.
  ///
  /// The interceptors around the code that asked have seen the message when it arrived, so they only
  /// see what the handler returns. A supervisor among them also handles its failure.
  ///
  /// # Errors
  ///
  /// Returns the [`ActorError`] that `current` fails with. Returns another one, and leaves the message
  /// in the stash, when `current` has no behavior of its type where the aggregate asked, or an
  /// interceptor does not pass the turn on.
  pub fn handle_next<M: Send + 'static>(
    &self,
    ctx: &mut dyn ActorContext<M>,
    current: &Behavior<M>,
  ) -> Result<Behavior<M>, ActorError> {
    let outside = ctx.as_erased_context().map_or(0, |erased| erased.nesting_depth());
    let inside = self.depth.saturating_sub(outside);
    let taken = Arc::new(AtomicBool::new(false));
    let mut is_reachable = false;
    let due = current.map_nested(inside, &mut |nested| {
      let led = self.source.lead_to(nested, &taken);
      is_reachable = led.is_ok();
      led.unwrap_or_else(|other| other)
    });
    if is_reachable {
      let next = due.interpret_any_message(ctx, Box::new(Turn))?;
      if taken.load(Ordering::Relaxed) {
        return Ok(next);
      }
    }
    Err(ActorError::message(
      "an unstashed message did not reach the behavior that asked for it, and stays in the stash: the interceptors \
       around that behavior changed, or one of them kept the message back",
    ))
  }

  /// Sends the oldest message to the dead letters.
  pub fn discard_next<M: 'static>(&self, ctx: &mut dyn ActorContext<M>) {
    if let Some(erased) = ctx.as_erased_context() {
      self.source.discard_head(erased);
    }
  }
}

/// A stash of any message type.
trait Source: Send + Sync {
  fn address(&self) -> *const ();

  fn is_empty(&self) -> bool;

  /// Puts a [`StashTurn`] around `nested`, or gives it back when it is not a behavior of the stash's
  /// message type.
  fn lead_to(&self, nested: Box<dyn Any>, taken: &Arc<AtomicBool>) -> Result<Box<dyn Any>, Box<dyn Any>>;

  fn discard_head(&self, ctx: &mut dyn ErasedActorContext);
}

type Wrap<T> = Arc<dyn Fn(T) -> T + Send + Sync>;

/// A stash, and what its messages pass through when they leave it.
struct Wrapped<T: 'static> {
  buffer: StashBuffer<T>,
  wrap: Wrap<T>,
}

impl<T: Clone + Send + 'static> Source for Wrapped<T> {
  fn address(&self) -> *const () {
    self.buffer.address()
  }

  fn is_empty(&self) -> bool {
    self.buffer.is_empty()
  }

  fn lead_to(&self, nested: Box<dyn Any>, taken: &Arc<AtomicBool>) -> Result<Box<dyn Any>, Box<dyn Any>> {
    let inner = *nested.downcast::<Behavior<T>>()?;
    let turn = StashTurn { inner, buffer: self.buffer.clone(), wrap: self.wrap.clone(), taken: taken.clone() };
    Ok(Box::new(Behavior::from_extensible(Arc::new(turn))))
  }

  fn discard_head(&self, ctx: &mut dyn ErasedActorContext) {
    if let Some(stashed) = self.buffer.take_head() {
      ActorContext::send_to_dead_letters(&mut ErasedContextView::<T>::new(ctx), (self.wrap)(stashed));
    }
  }
}

/// The message that starts a turn. No interceptor intercepts its type.
struct Turn;

/// Stands for a behavior while it handles the oldest message of a stash.
struct StashTurn<T: 'static> {
  inner: Behavior<T>,
  buffer: StashBuffer<T>,
  wrap: Wrap<T>,
  taken: Arc<AtomicBool>,
}

impl<T: Clone + Send + 'static> ExtensibleBehavior<T> for StashTurn<T> {
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError> {
    ctx.try_delegate(self.inner.clone(), message)
  }

  fn receive_any(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
  ) -> Result<Behavior<T>, ActorError> {
    if message.is::<Turn>() && !self.taken.swap(true, Ordering::Relaxed) {
      return EffectorScope::with_current(ctx, &self.inner, |ctx| {
        self.buffer.hand_head_to(ctx, &self.inner, self.wrap.as_ref())
      });
    }
    self.inner.interpret_any_message(ctx, message)
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    self.inner.interpret_signal(ctx, signal)
  }
}
