// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Stopping guard installed by `ActorAdapter::next` when a behavior stops.

use alloc::{boxed::Box, format, string::String, sync::Arc};
use core::any::Any;

use fraktor_actor_kernel::kernel::actor::{error::IllegalStateException, supervision::ActorError};

use crate::{
  behavior::{Behavior, Behaviors, ExtensibleBehavior, Signal},
  context::ActorContext,
};

type PostStopCallback = Arc<dyn Fn() + Send + Sync>;

#[cfg(test)]
#[path = "composed_stopping_behavior_test.rs"]
mod tests;

/// Guards an actor that has returned `Behaviors::stopped()` until `PostStop`
/// completes.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.adapter.ComposedStoppingBehavior`
/// (`ActorAdapter.scala:344-366`): receiving any message fails with
/// `IllegalStateException`, receiving any signal other than `PostStop` fails
/// with an `IllegalArgumentException`-equivalent error, and receiving
/// `PostStop` forwards the signal to the previous non-deferred behavior before
/// running the optional stop callback.
pub(crate) struct ComposedStoppingBehavior<T: 'static> {
  last_behavior: Behavior<T>,
  stop_callback: Option<PostStopCallback>,
}

impl<T: 'static> ComposedStoppingBehavior<T> {
  pub(crate) const fn new(last_behavior: Behavior<T>, stop_callback: Option<PostStopCallback>) -> Self {
    Self { last_behavior, stop_callback }
  }
}

impl<T: Send + 'static> ExtensibleBehavior<T> for ComposedStoppingBehavior<T> {
  fn receive(&self, _ctx: &mut dyn ActorContext<T>, _message: T) -> Result<Behavior<T>, ActorError> {
    Err(ActorError::from(IllegalStateException::new(String::from("Stopping, should never receive a message"))))
  }

  fn receive_any(
    &self,
    _ctx: &mut dyn ActorContext<T>,
    _message: Box<dyn Any + Send>,
  ) -> Result<Behavior<T>, ActorError> {
    Err(ActorError::from(IllegalStateException::new(String::from("Stopping, should never receive a message"))))
  }

  fn receive_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    if !matches!(signal, Signal::PostStop) {
      return Err(ActorError::message(format!(
        "The ComposedStoppingBehavior should only ever receive a PostStop signal, but received {signal:?}"
      )));
    }
    if !self.last_behavior.is_deferred() {
      drop(self.last_behavior.interpret_signal(ctx, &Signal::PostStop)?);
    }
    if let Some(callback) = &self.stop_callback {
      callback();
    }
    Ok(Behaviors::empty())
  }
}
