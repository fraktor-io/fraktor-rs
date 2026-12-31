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

//! Command handler results.

use super::{EffectBuilder, ReplyEffect, ReplyEffectWithStop};
use alloc::{boxed::Box, vec, vec::Vec};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_typed_domain::event_sourcing::effect_bridge::{EffectKind, SideEffectKind};

pub(super) type SideEffect<S> = SideEffectKind<Box<dyn FnOnce(&S) + Send>>;

/// A primary operation with ordered continuations. Use the factories to begin a chain.
#[must_use]
pub struct Effect<E, S> {
  pub(super) kind: EffectKind,
  pub(super) events: DropOneByOne<Vec<E>>,
  pub(super) single: bool,
  pub(super) steps: DropOneByOne<Vec<SideEffect<S>>>,
}

impl<E, S> Effect<E, S> {
  fn start(kind: EffectKind, events: Vec<E>, single: bool) -> Self {
    Self { kind, events: DropOneByOne(events), single, steps: DropOneByOne::default() }
  }
  /// Persist one event. Snapshot predicates see the updated state.
  pub fn persist(event: E) -> EffectBuilder<E, S> {
    EffectBuilder(Self::start(EffectKind::Persist { event_count: 1 }, vec![event], true))
  }
  /// Persist a batch atomically. Empty batches run their continuations immediately.
  pub fn persist_all(events: Vec<E>) -> EffectBuilder<E, S> {
    EffectBuilder(Self::start(EffectKind::Persist { event_count: events.len() }, events, false))
  }
  /// Handle a command without writing.
  pub fn none() -> EffectBuilder<E, S> {
    EffectBuilder(Self::start(EffectKind::PersistNothing, Vec::new(), false))
  }
  /// Publish an unhandled command and still execute its continuations.
  pub fn unhandled() -> EffectBuilder<E, S> {
    EffectBuilder(Self::start(EffectKind::Unhandled, Vec::new(), false))
  }
  /// Stop without writing.
  pub fn stop() -> EffectBuilder<E, S> {
    Self::none().then_stop()
  }
  /// Retain this command for a later turn. Stashed commands cannot request termination.
  ///
  /// ```compile_fail,E0599
  /// use fraktor_persistence_typed_kernel::behavior::Effect;
  /// Effect::<i32,i32>::stash().then_stop();
  /// ```
  /// ```compile_fail,E0599
  /// use fraktor_persistence_typed_kernel::behavior::Effect;
  /// Effect::<i32,i32>::stash().then_unstash_all().then_stop();
  /// ```
  pub fn stash() -> ReplyEffect<E, S> {
    ReplyEffect(Self::start(EffectKind::Stash, Vec::new(), false))
  }
  /// Drain commands waiting in the user stash.
  pub fn unstash_all() -> Self {
    Self::none().then_unstash_all()
  }
  /// Send a response without writing.
  pub fn reply<R: Send + 'static>(to: ActorRef<R>, message: R) -> ReplyEffectWithStop<E, S> {
    Self::none().then_reply(to, move |_| message)
  }
  /// Explicitly decline to send a response.
  pub fn no_reply() -> ReplyEffectWithStop<E, S> {
    Self::none().then_no_reply()
  }
}
