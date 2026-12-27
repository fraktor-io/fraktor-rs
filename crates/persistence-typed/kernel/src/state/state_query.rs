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

//! What a test kit asks a state-sourced aggregate (`DurableStateBehaviorImpl.scala:43-69`).

use alloc::{string::String, sync::Arc};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef as ClassicActorRef, message::Message};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::typed::TypedActorRefOps};

/// Not for applications. A question to a state-sourced aggregate with state `S`, which answers it
/// by itself. No handler sees the question.
///
/// It waits its turn behind the commands, so the answer shows what they did
/// (`Running.scala:116-118,299-301`, `Recovering.scala:101-103`). This is Pekko's internal protocol
/// `GetPersistenceIdForTestKit` and `GetStateWithReply`.
#[doc(hidden)]
#[derive(Clone)]
pub enum StateQuery<S> {
  /// Asks for the persistence ID.
  PersistenceId(ActorRef<String>),
  /// Lends the state to the closure.
  State(Arc<dyn Fn(&S) + Send + Sync>),
}

impl<S: Send + 'static> StateQuery<S> {
  /// Asks for a copy of the state.
  pub fn state(reply_to: ActorRef<S>) -> Self
  where
    S: Clone,
  {
    Self::State(Arc::new(move |state| reply_to.tell(state.clone())))
  }

  /// Sends the question to `aggregate`, whatever its commands are.
  ///
  /// Returns whether `aggregate` is an actor of a running system. An actor that is no such
  /// aggregate does not answer.
  pub fn ask<M: 'static>(self, aggregate: &ActorRef<M>) -> bool {
    let classic: Option<ClassicActorRef> = aggregate.to_classic();
    classic.map(|classic| classic.tell(self, classic.no_sender())).is_some()
  }

  /// Returns whether `message` is a question to an aggregate with state `S`.
  pub(super) fn is_in(message: &Message) -> bool {
    message.is::<Self>()
  }

  /// Answers with the ID and the state of the aggregate.
  pub(super) fn answer(&self, persistence_id: &str, state: &S) {
    match self {
      | Self::PersistenceId(reply_to) => reply_to.tell(persistence_id.into()),
      | Self::State(read) => read(state),
    }
  }
}
