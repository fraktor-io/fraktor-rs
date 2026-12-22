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

//! A dropped-message event carrying a typed or classic message.

use alloc::boxed::Box;
use core::{any::Any, fmt};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef as ClassicActorRef, Dropped as ClassicDropped};

use crate::internal::adapter::{carried::CarriedMessage, carried::LentMessage};

/// A message an actor discarded, observed on the system event stream, with
/// typed payload inspection.
///
/// Mirrors `org.apache.pekko.actor.Dropped` as received by typed test probes
/// (`ActorTestKit.createDroppedMessageProbe`). A typed supervisor publishes the
/// message its full restart stash discards wrapped in the envelope a typed
/// message travels in; [`with_message`](Self::with_message) unwraps that
/// envelope with no lock held.
#[derive(Clone)]
pub struct Dropped {
  classic: ClassicDropped,
}

impl Dropped {
  /// Wraps a kernel [`ClassicDropped`].
  pub fn from_classic(classic: ClassicDropped) -> Self {
    Self { classic }
  }

  /// Returns the underlying kernel event.
  pub fn classic(&self) -> &ClassicDropped {
    &self.classic
  }

  /// Returns why the message was dropped.
  pub fn reason(&self) -> &str {
    self.classic.reason()
  }

  /// Returns the sender recorded on the event, if any.
  pub fn sender(&self) -> Option<&ClassicActorRef> {
    self.classic.sender()
  }

  /// Returns the actor that dropped the message.
  pub fn recipient(&self) -> &ClassicActorRef {
    self.classic.recipient()
  }

  /// Borrows the payload as `&T` — whether stored directly as `T`, wrapped in
  /// a typed actor's envelope, or, for a message of another type than the
  /// actor's that a supervisor discarded, boxed in that envelope — and invokes
  /// `f` with no lock held.
  ///
  /// Every subscriber of the same event reads the message, as in Pekko, even
  /// at once from several threads: a typed message only has to be `Send`, so
  /// the readers of one event take turns, and a reader waits with no lock
  /// held while another one runs `f`. Asking for another type than the
  /// message's returns `None` at once, even while the message is lent out.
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
      let lent = LentMessage::lend(carried);
      return lent.message().map(f);
    }
    let boxed = raw.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>()?;
    let lent = LentMessage::lend_carrying::<T>(boxed)?;
    lent.message().and_then(|message| message.downcast_ref::<T>()).map(f)
  }
}

impl fmt::Debug for Dropped {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("Dropped")
      .field("reason", &self.classic.reason())
      .field("recipient", self.classic.recipient())
      .finish()
  }
}
