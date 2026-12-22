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

//! A classic system actor that forwards kernel event-stream events to a typed
//! probe.

use std::sync::{
  atomic::{AtomicU64, Ordering},
  Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext as ClassicActorContext, Props, Terminated},
  message::Message,
};
use fraktor_actor_typed::actor_ref::ActorRef;

static EVENT_BRIDGE_ID: AtomicU64 = AtomicU64::new(0);

/// Forwards kernel events of type `C` published on the system event stream to a
/// typed [`ActorRef<M>`].
pub(crate) struct EventStreamBridge<C, M> {
  target: ActorRef<M>,
  wrap: Arc<dyn Fn(C) -> M + Send + Sync>,
}

impl<C, M> EventStreamBridge<C, M>
where
  C: Clone + Send + Sync + 'static,
  M: Send + 'static,
{
  /// Returns a unique system actor name prefixed with `prefix`.
  pub(crate) fn next_name(prefix: &str) -> String {
    format!("{prefix}-{}", EVENT_BRIDGE_ID.fetch_add(1, Ordering::Relaxed) + 1)
  }

  /// Builds [`Props`] for a bridge forwarding `C` events to `target` via `wrap`.
  pub(crate) fn props(target: ActorRef<M>, wrap: impl Fn(C) -> M + Send + Sync + 'static) -> Props {
    let wrap: Arc<dyn Fn(C) -> M + Send + Sync> = Arc::new(wrap);
    Props::new(move || Self { target: target.clone(), wrap: Arc::clone(&wrap) })
  }
}

impl<C, M> Actor for EventStreamBridge<C, M>
where
  C: Clone + Send + Sync + 'static,
  M: Send + 'static,
{
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    if let Some(target_classic) = self.target.classic_ref() {
      context.watch(&target_classic);
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message
      .downcast_ref::<Terminated>()
      .is_some_and(|terminated| self.target.classic_ref().as_ref() == Some(terminated.target()))
    {
      context.stop(&context.self_ref());
      return Ok(());
    }
    if let Some(event) = message.downcast_ref::<C>() {
      self.target.tell((self.wrap)(event.clone()));
    }
    Ok(())
  }
}
