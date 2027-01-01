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

//! A dead letter event carrying a typed or classic message.

use core::fmt;

use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef, actor::dead_letter::DeadLetter as ClassicDeadLetter,
};

use crate::internal::adapter::carried::{CarriedMessage, ErasedCarriedMessage, LentMessage};

/// A dead letter observed on the system event stream, with typed payload
/// inspection.
///
/// Mirrors `org.apache.pekko.actor.DeadLetter` as received by typed test probes
/// (`ActorTestKit.createDeadLetterProbe`). Typed actors send undeliverable
/// messages wrapped in an internal `CarriedMessage` envelope;
/// [`with_message`](Self::with_message) unwraps that envelope with no lock
/// held.
#[derive(Clone)]
pub struct DeadLetter {
  classic: ClassicDeadLetter,
}

impl DeadLetter {
  /// Wraps a kernel [`ClassicDeadLetter`].
  pub fn from_classic(classic: ClassicDeadLetter) -> Self {
    Self { classic }
  }

  /// Returns the underlying kernel dead letter.
  pub fn classic(&self) -> &ClassicDeadLetter {
    &self.classic
  }

  /// Returns the sender recorded on the dead letter.
  pub fn sender(&self) -> &ClassicActorRef {
    self.classic.sender()
  }

  /// Returns the recipient recorded on the dead letter.
  pub fn recipient(&self) -> &ClassicActorRef {
    self.classic.recipient()
  }

  /// Borrows the payload as `&T` — whether stored directly as `T` or wrapped in
  /// a typed actor's envelope — and invokes `f` with no lock held.
  ///
  /// Every subscriber of the same event reads the message, as in Pekko, even
  /// at once from several threads: a typed message only has to be `Send`, so
  /// the readers of one event take turns, and a reader waits with no lock
  /// held while another one runs `f`.
  /// While a serializer keeps a boxed message after the check of
  /// `serialize-messages`, a request for the `Box<dyn Any + Send>` gets a clone
  /// of it, or `None` if its type is not registered with
  /// `SerializableTypes::register_cloneable`.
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
    let carried = raw.downcast_ref::<ErasedCarriedMessage>()?;
    let lent = carried.lend_for::<T>()?;
    lent.read::<T, R>(f)
  }
}

impl fmt::Debug for DeadLetter {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("DeadLetter")
      .field("sender", self.classic.sender())
      .field("recipient", self.classic.recipient())
      .finish()
  }
}
