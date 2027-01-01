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

//! An unhandled message event carrying a typed or classic message.

use core::fmt;

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef, actor::UnhandledMessage as ClassicUnhandledMessage,
};

use crate::internal::adapter::carried::{CarriedMessage, ErasedCarriedMessage, LentMessage};

/// An unhandled message observed on the system event stream, with typed payload
/// inspection.
///
/// Mirrors `org.apache.pekko.actor.UnhandledMessage` as received by typed test
/// probes (`ActorTestKit.createUnhandledMessageProbe`).
#[derive(Clone)]
pub struct UnhandledMessage {
  classic: ClassicUnhandledMessage,
}

impl UnhandledMessage {
  /// Wraps a kernel [`ClassicUnhandledMessage`].
  pub fn from_classic(classic: ClassicUnhandledMessage) -> Self {
    Self { classic }
  }

  /// Returns the underlying kernel unhandled message event.
  pub fn classic(&self) -> &ClassicUnhandledMessage {
    &self.classic
  }

  /// Returns the sender recorded on the event.
  pub fn sender(&self) -> &ClassicActorRef {
    self.classic.sender()
  }

  /// Returns the recipient that left the message unhandled.
  pub fn recipient(&self) -> &ClassicActorRef {
    self.classic.recipient()
  }

  /// Borrows the payload as `&T` — whether stored directly as `T`, wrapped in
  /// a typed actor's envelope, or boxed in that envelope on a type-erased
  /// delivery path — and invokes `f` with no lock held.
  ///
  /// When a regular typed actor or
  /// [`ActorContext::delegate`](crate::context::ActorContext)
  /// consumes a message by value and returns `Behaviors::unhandled()`, or an
  /// interceptor declines without returning the message, an empty
  /// `CarriedMessage` is published, so this returns `None` even when `T`
  /// matches. Unhandled messages returned unconsumed from `StashBuffer`,
  /// `Behaviors::empty()`, partial handlers that decline on either the typed
  /// or type-erased delivery path, or `Signal` delegation
  /// still carry the value and return `Some`.
  ///
  /// Every subscriber of the same event reads the message, as in Pekko, even
  /// at once from several threads: a typed message only has to be `Send`, so
  /// the readers of one event take turns, and a reader waits with no lock
  /// held while another one runs `f`. When an erased delivery keeps the
  /// payload in a `Box<dyn Any + Send>`, both the concrete payload type
  /// and the box type can read it. A request for the box returns the
  /// whole protocol value, including any nested boxes. Concrete lookup
  /// examines only the immediate contents. Either read waits while the other has
  /// the value. An unrelated type returns `None` even during that loan.
  /// A payload that a serializer keeps after the check of `serialize-messages`, and
  /// that nobody can clone, is unhandled because the actor cannot take it. It can be
  /// read by its concrete type, and a request for the box returns `None`, as no box
  /// can own it (`docs/pekko-differences/3708-kept-message-without-clone.yaml`).
  /// While `f` runs, the event counts as locked: waiting inside `f` for
  /// another reading of the same event to end never returns. That covers
  /// calling `with_message` again on the same event from inside `f`, waiting
  /// inside `f` for another thread that reads the same event, and two threads
  /// that each read one event inside a reading of another, in opposite
  /// orders (an environment difference, `docs/pekko-differences/2476.yaml`).
  pub fn with_message<T: 'static, R>(&self, f: impl FnOnce(&T) -> R) -> Option<R> {
    let raw = self.classic.message();
    if let Some(direct) = raw.downcast_ref::<T>() {
      return Some(f(direct));
    }
    if let Some(carried) = raw.downcast_ref::<CarriedMessage<T>>() {
      let lent = LentMessage::lend_carrying::<T>(carried)?;
      return lent.message().map(f);
    }
    let boxed = raw.downcast_ref::<ErasedCarriedMessage>()?;
    let lent = boxed.lend_for::<T>()?;
    lent.read::<T, R>(f)
  }
}

impl fmt::Debug for UnhandledMessage {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("UnhandledMessage")
      .field("sender", self.classic.sender())
      .field("recipient", self.classic.recipient())
      .finish()
  }
}
