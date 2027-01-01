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

//! A message that its holder may have to drop.

use core::any::Any;

use super::Message;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::executor::SharedTables;
use crate::kernel::sync::Arc;

/// A message on its way to a receiver that may not exist.
///
/// Pekko leaves a message that nobody takes to the garbage collector, which fails nobody
/// (`ActorRef.scala:656-692`). Rust drops it on the thread of its holder, and the `Drop` of a user
/// may panic. So this holder drops what nobody has taken through [`SharedTables::drop_untaken`],
/// whichever way the holder is left, also while another panic unwinds.
///
/// `S` finds the system. A holder that waits for another turn owns it, and the others borrow it.
pub(crate) struct UntakenMessage<S: Fn() -> Option<Arc<SharedTables>>> {
  message: Option<Message>,
  system: S,
}

/// What finds the system of a message that goes on from one function to the next.
pub(crate) type SystemOf<'a> = &'a dyn Fn() -> Option<Arc<SharedTables>>;

impl<S: Fn() -> Option<Arc<SharedTables>>> UntakenMessage<S> {
  /// Holds `message`. `system` finds the system that logs a panic of its drop, while it is there.
  pub(crate) const fn new(message: Message, system: S) -> Self {
    Self { message: Some(message), system }
  }

  /// Returns a second handle of the same message, which has to find its own receiver.
  pub(crate) fn share(&self) -> Self
  where
    S: Copy,
  {
    Self { message: self.message.clone(), system: self.system }
  }

  /// Lends the message to `body`, and drops it behind it.
  pub(crate) fn lend(self, body: impl FnOnce(&Message)) {
    if let Some(message) = &self.message {
      body(message);
    }
  }

  /// Returns the payload, when it is a `T`.
  pub(crate) fn downcast_ref<T: Any>(&self) -> Option<&T> {
    self.message.as_ref()?.downcast_ref()
  }

  /// Gives the message to `receiver`, who owns its drop from here on.
  pub(crate) fn give_to(mut self, receiver: impl FnOnce(Message)) {
    if let Some(message) = self.message.take() {
      receiver(message);
    }
  }

  /// Sends the message from `sender` to `target`.
  pub(crate) fn send_to(self, target: &ActorRef, sender: ActorRef) {
    self.give_to(|message| target.send_message(message, sender));
  }
}

impl<S: Fn() -> Option<Arc<SharedTables>>> Drop for UntakenMessage<S> {
  fn drop(&mut self) {
    if let Some(message) = self.message.take() {
      SharedTables::drop_untaken(message, &self.system);
    }
  }
}
