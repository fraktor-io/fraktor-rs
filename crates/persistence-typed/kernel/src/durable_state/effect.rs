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

//! Effects that a durable state command handler returns (`Effect.scala:29-125`).

use alloc::{boxed::Box, vec::Vec};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_typed_domain::{durable_state::PrimaryEffect, event_sourcing::effect_bridge::SideEffectKind};

use super::{EffectBuilder, ReplyEffect, ReplyEffectWithStop};

pub(super) type SideEffect<S> = SideEffectKind<Box<dyn FnOnce(&S) + Send>>;

/// What a command handler decides, with the side effects that follow in order.
///
/// The side effects of [`persist`](Self::persist) and [`delete`](Self::delete) wait until the store
/// has confirmed the write.
#[must_use]
pub struct Effect<S> {
  pub(super) primary: PrimaryEffect<S>,
  pub(super) steps: DropOneByOne<Vec<SideEffect<S>>>,
}

impl<S> Effect<S> {
  const fn start(primary: PrimaryEffect<S>) -> EffectBuilder<S> {
    EffectBuilder(Self { primary, steps: DropOneByOne(Vec::new()) })
  }

  /// Stores `state` in place of the current one.
  pub const fn persist(state: S) -> EffectBuilder<S> {
    Self::start(PrimaryEffect::Persist(state))
  }

  /// Deletes the stored state. The aggregate goes on with the empty one.
  pub const fn delete() -> EffectBuilder<S> {
    Self::start(PrimaryEffect::Delete)
  }

  /// Stores nothing.
  pub const fn none() -> EffectBuilder<S> {
    Self::start(PrimaryEffect::PersistNothing)
  }

  /// Reports the command as unhandled, which is no error.
  pub const fn unhandled() -> EffectBuilder<S> {
    Self::start(PrimaryEffect::Unhandled)
  }

  /// Stops the aggregate.
  pub fn stop() -> EffectBuilder<S> {
    Self::none().then_stop()
  }

  /// Keeps the command until a later effect unstashes it.
  ///
  /// The stash is in memory. It survives the restarts of
  /// [`on_persist_failure`](super::DurableStateBehavior::on_persist_failure), and no other end of the
  /// actor. A stashed command cannot stop the aggregate:
  ///
  /// ```
  /// # use fraktor_persistence_testkit as _;
  /// use fraktor_persistence_typed_kernel::durable_state::{Effect, ReplyEffect};
  /// let _effect: ReplyEffect<i32> = Effect::stash().then_unstash_all();
  /// ```
  /// ```compile_fail,E0599
  /// use fraktor_persistence_typed_kernel::durable_state::Effect;
  /// Effect::<i32>::stash().then_stop();
  /// ```
  /// ```compile_fail,E0599
  /// use fraktor_persistence_typed_kernel::durable_state::Effect;
  /// Effect::<i32>::stash().then_unstash_all().then_stop();
  /// ```
  pub fn stash() -> ReplyEffect<S> {
    ReplyEffect(Self::start(PrimaryEffect::Stash).0)
  }

  /// Gives the commands that are in the stash now their turns, oldest first. One that is stashed
  /// again waits for the next unstash.
  pub fn unstash_all() -> Self {
    Self::none().then_unstash_all()
  }

  /// Sends `message` to `to` without a write.
  pub fn reply<R: Send + 'static>(to: ActorRef<R>, message: R) -> ReplyEffectWithStop<S> {
    Self::none().then_reply(to, move |_| message)
  }

  /// Decides to send no reply, or to send it later.
  pub fn no_reply() -> ReplyEffectWithStop<S> {
    Self::none().then_no_reply()
  }
}
