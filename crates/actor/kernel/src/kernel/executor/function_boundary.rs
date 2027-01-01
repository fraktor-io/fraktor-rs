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

//! The function that takes what a handle without a mailbox is sent.

use alloc::boxed::Box;
use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::executor::{ArrivalNotice, SharedTables};
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

/// The handler that a [`FunctionBoundary`] runs for each delivered envelope.
pub(crate) type Handler = Arc<dyn Fn(Envelope) + Send + Sync>;

/// Where a handle sends that has neither a cell nor a mailbox, as a
/// `MinimalActorRef` in Pekko: a message to it runs a handler at once, on the
/// thread of the sender.
///
/// Pekko's `FunctionRef` calls `messageHandler(sender, message)` out of its `!`
/// (`ActorRef.scala:868-873`), and so does every other `MinimalActorRef` with
/// its own code. Nothing ever waits here.
///
/// [`tell`](Self::tell) reads `open` and, while it is set, clones the handler
/// under the lock of `handler`. It then runs the clone to its end without the
/// lock. A send that has its clone before the close still delivers, which is what
/// Pekko does when a message is already being handled while the actor stops: the
/// message in flight is finished, and its effect stays. [`close`](Self::close)
/// clears `open`, and a function with `drop_handler_on_close` then takes the
/// handler out under the same lock. A send that saw `open` set but comes to the
/// lock after that finds no handler and goes the way of a send to a closed
/// function.
pub(crate) struct FunctionBoundary {
  handler: LockCell<Option<Handler>>,
  open: AtomicBool,
  dead_letters: Option<ActorRef>,
  name_recipient: bool,
  drop_handler_on_close: bool,
  arrivals: Option<Arc<ArrivalNotice>>,
}

impl FunctionBoundary {
  fn with_handler(handler: Option<Handler>, dead_letters: Option<ActorRef>) -> Self {
    Self {
      handler: LockCell::new(SpinLockFactory.new_lock(), "FunctionBoundary::handler", handler),
      open: AtomicBool::new(true),
      dead_letters,
      name_recipient: false,
      drop_handler_on_close: false,
      arrivals: None,
    }
  }

  /// Makes the handler that hands the sender and the message to `function`.
  pub(crate) fn sender_handler<H>(function: H) -> Handler
  where
    H: Fn(&ActorRef, Message) + Send + Sync + 'static,
  {
    Arc::from(Box::new(move |envelope: Envelope| {
      let (_, message, sender) = envelope.into_parts();
      function(&sender, message);
    }) as Box<dyn Fn(Envelope) + Send + Sync>)
  }

  /// Makes the handler of a function reference, whose function takes its sender
  /// as an `Option` as Pekko's `FunctionRef` takes a sender that may be `null`.
  pub(crate) fn function_handler<H>(function: H) -> Handler
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    Self::sender_handler(move |sender, message| function(sender.as_sender(), message))
  }

  /// Creates a function that runs `function` with the sender and the message.
  pub(crate) fn new<H>(function: H) -> Self
  where
    H: Fn(&ActorRef, Message) + Send + Sync + 'static,
  {
    Self::with_handler(Some(Self::sender_handler(function)), None)
  }

  /// Creates a function that takes each envelope whole, for a handler that needs
  /// to know which handle the message was sent to.
  pub(crate) fn taking_envelopes<H>(function: H) -> Self
  where
    H: Fn(Envelope) + Send + Sync + 'static,
  {
    let handler = Arc::from(Box::new(function) as Box<dyn Fn(Envelope) + Send + Sync>);
    Self::with_handler(Some(handler), None)
  }

  /// Creates a function that ignores every message and never answers.
  ///
  /// A stopped or no-op reference carries one of these, mirroring Pekko's
  /// `EvilCollidingActorRef`: it keeps the identity of the actor it was detached
  /// from. It is what makes `watch` on that reference silent instead of an
  /// immediate `Terminated`.
  pub(crate) fn ignoring() -> Self {
    Self::with_handler(None, None)
  }

  /// Returns the function that tells `arrivals` each time its handler has
  /// run, so a caller waiting for a test actor wakes.
  pub(crate) fn with_arrivals(self, arrivals: Arc<ArrivalNotice>) -> Self {
    Self { arrivals: Some(arrivals), ..self }
  }

  /// Creates a function that, once closed, hands every later message to
  /// the `dead_letters` handle as it is, so the dead letters route
  /// wraps it naming the handle itself as the recipient, as Pekko's
  /// `deadLetterMessageHandler` receives the messages of a stopped
  /// function reference. The route is fixed at creation and read
  /// without a lock. A send to the open function takes the lock of `handler`
  /// once, to clone the handler, and `close` drops the handler.
  pub(crate) fn new_with_dead_letters(handler: Handler, dead_letters: ActorRef) -> Self {
    Self { drop_handler_on_close: true, ..Self::with_handler(Some(handler), Some(dead_letters)) }
  }

  /// Creates a function that, once closed, hands every later message to
  /// `dead_letters` as a [`DeadLetter`] naming the reference the message
  /// was addressed to. A top-level function reference is addressed
  /// directly, so its path and `uid` stand in as the recipient; a function
  /// reference owned by an actor hands the raw message over instead, and
  /// the dead letters handle names itself.
  pub(crate) fn new_naming_recipient(handler: Handler, dead_letters: ActorRef) -> Self {
    Self { name_recipient: true, ..Self::with_handler(Some(handler), Some(dead_letters)) }
  }

  /// Runs the handler with `envelope` on this thread, the sender's.
  ///
  /// A function without a handler drops what it does not pass on. That fails nobody, as in Pekko, where
  /// `MinimalActorRef.!` does nothing (`ActorRef.scala:487`). The system of the dead letters logs a panic
  /// of that drop. A function without dead letters, such as that of [`ActorRef::ignore`] or of a missing
  /// sender, belongs to no system, so there it stays inside.
  pub(crate) fn tell(&self, envelope: Envelope) {
    let handler =
      if self.open.load(Ordering::Acquire) { self.handler.with(|slot| slot.as_ref().map(Arc::clone)) } else { None };
    let Some(handler) = handler else {
      let (recipient, message, sender) = envelope.into_parts();
      // A dead letter that cannot be delivered is dropped, as the
      // dead letters route itself drops one: wrapping it again and
      // handing it back would make a stopped subscriber of
      // AllDeadLetters receive its own dead letter forever.
      if message.downcast_ref::<DeadLetter>().is_some() || message.downcast_ref::<SuppressedDeadLetter>().is_some() {
        return self.drop_message(message);
      }
      let Some(dead_letters) = &self.dead_letters else {
        return self.drop_message(message);
      };
      // Pekko's `deadLetterMessageHandler` tells `deadLetters` the `null`
      // sender, and the dead letter then names `deadLetters` as its sender.
      let sender = sender.or_dead_letters(|| dead_letters.clone());
      match (self.name_recipient, recipient) {
        | (true, Some(recipient)) => {
          // A top-level function reference names itself, so the letter keeps
          // the path and `uid` the sender addressed.
          let letter = Message::new(DeadLetter::from_message(message, sender.clone(), recipient));
          dead_letters.send_message(letter, sender);
        },
        | _ => {
          // Otherwise the raw message goes to the dead letters handle, as
          // Pekko's `deadLetterMessageHandler` tells `system.deadLetters` the
          // message itself: the dead letters route then wraps it naming
          // the handle itself as the recipient, not the stopped function
          // reference.
          dead_letters.send_message(message, sender);
        },
      }
      return;
    };
    handler(envelope);
    drop(handler);
    if let Some(arrivals) = &self.arrivals {
      arrivals.notify();
    }
  }

  fn drop_message(&self, message: Message) {
    SharedTables::drop_untaken(message, || self.dead_letters.as_ref().and_then(ActorRef::system_tables));
  }

  /// Stops the function from running its handler for what comes later.
  pub(crate) fn close(&self) {
    self.open.store(false, Ordering::Release);
    if self.drop_handler_on_close {
      let dropped = self.handler.with(Option::take);
      drop(dropped);
    }
  }

  /// Returns whether the function has stopped for good, so that a handle to it
  /// can report its recipient as terminated.
  pub(crate) fn is_closed(&self) -> bool {
    !self.open.load(Ordering::Acquire)
  }
}
