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

//! Continuations for a command that has not chosen a reply.

use alloc::boxed::Box;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_typed_domain::event_sourcing::effect_bridge::SideEffectKind;

use super::{Effect, ReplyEffectWithStop};

/// A primary effect on which more steps may be scheduled.
#[must_use]
pub struct EffectBuilder<E, S>(pub(super) Effect<E, S>);

impl<E, S> EffectBuilder<E, S> {
  /// Events in journal order.
  #[must_use]
  pub fn events(&self) -> &[E] {
    &self.0.events
  }
  /// Run a callback on committed state.
  pub fn then_run(mut self, callback: impl FnOnce(&S) + Send + 'static) -> Self {
    self.0.steps.push(SideEffectKind::Callback(Box::new(callback)));
    self
  }
  /// Stop after the continuations have run.
  pub fn then_stop(mut self) -> Self {
    self.0.steps.push(SideEffectKind::Stop);
    self
  }
  /// Release the commands currently waiting in the user stash.
  pub fn then_unstash_all(mut self) -> Effect<E, S> {
    self.0.steps.push(SideEffectKind::UnstashAll);
    self.0
  }
  /// Compute and send a response from committed state.
  pub fn then_reply<R: 'static>(
    mut self,
    to: ActorRef<R>,
    reply: impl FnOnce(&S) -> R + Send + 'static,
  ) -> ReplyEffectWithStop<E, S> {
    self.0.steps.push(SideEffectKind::Reply(Box::new(move |s| to.tell(reply(s)))));
    self.then_no_reply()
  }
  /// Finish the chain with no further reply.
  pub fn then_no_reply(self) -> ReplyEffectWithStop<E, S> {
    ReplyEffectWithStop(self.0)
  }
}

impl<E, S> From<EffectBuilder<E, S>> for Effect<E, S> {
  fn from(value: EffectBuilder<E, S>) -> Self {
    value.0
  }
}
