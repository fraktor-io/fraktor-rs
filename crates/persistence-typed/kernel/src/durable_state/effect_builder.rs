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

//! Adds side effects to an effect (`Effect.scala:137-180`).

use alloc::boxed::Box;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_typed_domain::{durable_state::PrimaryEffect, event_sourcing::effect_bridge::SideEffectKind};

use super::{Effect, ReplyEffectWithStop};

/// An effect that takes more side effects. They run in the order of the calls, also those behind a
/// [`then_stop`](Self::then_stop).
#[must_use]
pub struct EffectBuilder<S>(pub(super) Effect<S>);

impl<S> EffectBuilder<S> {
  /// Returns the state that this effect stores, if it stores one.
  #[must_use]
  pub const fn state(&self) -> Option<&S> {
    match &self.0.primary {
      | PrimaryEffect::Persist(state) => Some(state),
      | _ => None,
    }
  }

  /// Runs `callback` with the state after the write.
  pub fn then_run(mut self, callback: impl FnOnce(&S) + Send + 'static) -> Self {
    self.0.steps.push(SideEffectKind::Callback(Box::new(callback)));
    self
  }

  /// Stops the aggregate after all side effects.
  pub fn then_stop(mut self) -> Self {
    self.0.steps.push(SideEffectKind::Stop);
    self
  }

  /// Gives the commands in the stash their turns.
  pub fn then_unstash_all(mut self) -> Effect<S> {
    self.0.steps.push(SideEffectKind::UnstashAll);
    self.0
  }

  /// Sends what `reply` makes of the state after the write to `to`.
  pub fn then_reply<R: 'static>(
    mut self,
    to: ActorRef<R>,
    reply: impl FnOnce(&S) -> R + Send + 'static,
  ) -> ReplyEffectWithStop<S> {
    self.0.steps.push(SideEffectKind::Reply(Box::new(move |state| to.tell(reply(state)))));
    self.then_no_reply()
  }

  /// Decides to send no reply, or to send it later.
  pub fn then_no_reply(self) -> ReplyEffectWithStop<S> {
    ReplyEffectWithStop(self.0)
  }
}

impl<S> From<EffectBuilder<S>> for Effect<S> {
  fn from(value: EffectBuilder<S>) -> Self {
    value.0
  }
}
