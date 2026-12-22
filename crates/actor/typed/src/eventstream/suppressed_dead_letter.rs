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

//! A suppressed dead-letter event carrying a typed or classic message.

use alloc::boxed::Box;
use core::{any::Any, fmt};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef as ClassicActorRef, dead_letter::SuppressedDeadLetter as ClassicSuppressedDeadLetter,
};

use crate::internal::adapter::{carried::CarriedMessage, carried::LentMessage};

/// A suppressed dead letter observed on the system event stream, with typed
/// payload inspection.
///
/// Mirrors `org.apache.pekko.actor.SuppressedDeadLetter` as received by typed
/// subscribers of `SuppressedDeadLetter` or [`AllDeadLetters`](super::AllDeadLetters).
/// Typed actors send undeliverable messages wrapped in an internal
/// `CarriedMessage` envelope; [`with_message`](Self::with_message) unwraps
/// that envelope with no lock held.
#[derive(Clone)]
pub struct SuppressedDeadLetter {
  classic: ClassicSuppressedDeadLetter,
}

impl SuppressedDeadLetter {
  /// Wraps a kernel [`ClassicSuppressedDeadLetter`].
  pub fn from_classic(classic: ClassicSuppressedDeadLetter) -> Self {
    Self { classic }
  }

  /// Returns the underlying kernel suppressed dead letter.
  pub fn classic(&self) -> &ClassicSuppressedDeadLetter {
    &self.classic
  }

  /// Returns the sender recorded on the suppressed dead letter.
  pub fn sender(&self) -> &ClassicActorRef {
    self.classic.sender()
  }

  /// Returns the recipient recorded on the suppressed dead letter.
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
  pub fn with_message<T: 'static, R>(&self, f: impl FnOnce(&T) -> R) -> Option<R> {
    let raw = self.classic.message();
    if let Some(direct) = raw.downcast_ref::<T>() {
      return Some(f(direct));
    }
    if let Some(carried) = raw.downcast_ref::<CarriedMessage<T>>() {
      let lent = LentMessage::lend(carried);
      return lent.message().map(f);
    }
    let carried = raw.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>()?;
    if !carried.carries::<T>() {
      return None;
    }
    let lent = LentMessage::lend(carried);
    lent.message().and_then(|boxed| boxed.downcast_ref::<T>()).map(f)
  }
}

impl fmt::Debug for SuppressedDeadLetter {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("SuppressedDeadLetter")
      .field("sender", self.classic.sender())
      .field("recipient", self.classic.recipient())
      .finish()
  }
}
