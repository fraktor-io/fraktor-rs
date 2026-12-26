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

//! A boundary that hands each envelope to a function right away.

use alloc::boxed::Box;
use core::time::Duration;
use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::dead_letter::SuppressedDeadLetter;
use crate::kernel::executor::ArrivalNotice;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory};
use fraktor_actor_port::sync::LockFactory;

/// The handler that a function reference runs for each delivered message.
pub(crate) type Handler = Arc<dyn Fn(&ActorRef, Message) + Send + Sync>;

/// A boundary whose shard holds no actors: a message posted to it runs a
/// handler on the spot.
///
/// Pekko's `TestActor` runs on the calling-thread dispatcher, so a message
/// handed to a test actor lands in its queue before the sender returns. The
/// port models that with a function reference: the reference shares this
/// boundary, and posting to it calls the handler instead of queueing. Nothing
/// is ever waiting here, so `poll` and `has_pending` report emptiness and the
/// handler alone decides what the message does.
///
/// `post` reads `open` and, while it is set, clones the handler under the lock
/// of `handler`. It then runs the clone to its end without the lock. A post that
/// has its clone before the close still delivers, which is what Pekko does when
/// a message is already being handled while the actor stops: the message in
/// flight is finished, and its effect on the test actor's queue stays. `close`
/// clears `open`, and a boundary with `drop_handler_on_close` then takes the
/// handler out under the same lock. A post that saw `open` set but comes to the
/// lock after that finds no handler and goes the way of a post to a closed
/// boundary. `ChannelBoundary` likewise accepts a post that takes the lock
/// first.
pub(crate) struct FunctionBoundary {
  handler: LockCell<Option<Handler>>,
  open: AtomicBool,
  dead_letters: Option<ActorRef>,
  name_recipient: bool,
  drop_handler_on_close: bool,
  arrivals: Option<Arc<ArrivalNotice>>,
}

impl FunctionBoundary {
  fn handler_cell(handler: Handler) -> LockCell<Option<Handler>> {
    LockCell::new(SpinLockFactory.new_lock(), "FunctionBoundary::handler", Some(handler))
  }

  /// Wraps the function of a function reference, which takes its sender as
  /// an `Option` as Pekko's `FunctionRef` takes a sender that may be `null`.
  pub(crate) fn function_handler<H>(handler: H) -> Handler
  where
    H: Fn(Option<&ActorRef>, Message) + Send + Sync + 'static,
  {
    Arc::from(Box::new(move |sender: &ActorRef, message: Message| handler(sender.as_sender(), message))
      as Box<dyn Fn(&ActorRef, Message) + Send + Sync>)
  }

  pub(crate) fn new(handler: Handler) -> Self {
    Self {
      handler: Self::handler_cell(handler),
      open: AtomicBool::new(true),
      dead_letters: None,
      name_recipient: false,
      drop_handler_on_close: false,
      arrivals: None,
    }
  }

  /// Returns the boundary that tells `arrivals` each time its handler has
  /// run, so a caller waiting for a test actor wakes.
  pub(crate) fn with_arrivals(self, arrivals: Arc<ArrivalNotice>) -> Self {
    Self { arrivals: Some(arrivals), ..self }
  }

  /// Creates a boundary that, once closed, hands every later post to
  /// the `dead_letters` handle as it is, so the dead letters route
  /// wraps it naming the handle itself as the recipient, as Pekko's
  /// `deadLetterMessageHandler` receives the messages of a stopped
  /// function reference. The route is fixed at creation and read
  /// without a lock. A post to the open boundary takes the lock of `handler`
  /// once, to clone the handler, and `close` drops the handler.
  pub(crate) fn new_with_dead_letters(handler: Handler, dead_letters: ActorRef) -> Self {
    Self {
      handler: Self::handler_cell(handler),
      open: AtomicBool::new(true),
      dead_letters: Some(dead_letters),
      name_recipient: false,
      drop_handler_on_close: true,
      arrivals: None,
    }
  }

  /// Creates a boundary that, once closed, hands every later post to
  /// `dead_letters` as a [`DeadLetter`] naming the reference the message
  /// was addressed to. A top-level function reference is addressed
  /// directly, so its path and `uid` stand in as the recipient; a function
  /// reference owned by an actor hands the raw message over instead, and
  /// the dead letters handle names itself.
  pub(crate) fn new_naming_recipient(handler: Handler, dead_letters: ActorRef) -> Self {
    Self {
      handler: Self::handler_cell(handler),
      open: AtomicBool::new(true),
      dead_letters: Some(dead_letters),
      name_recipient: true,
      drop_handler_on_close: false,
      arrivals: None,
    }
  }
}

impl ShardBoundary for FunctionBoundary {
  fn post(&self, envelope: Envelope) {
    let handler =
      if self.open.load(Ordering::Acquire) { self.handler.with(|slot| slot.as_ref().map(Arc::clone)) } else { None };
    let Some(handler) = handler else {
      let (recipient, message, sender) = envelope.into_parts();
      // A dead letter that cannot be delivered is dropped, as the
      // dead letters route itself drops one: wrapping it again and
      // handing it back would make a stopped subscriber of
      // AllDeadLetters receive its own dead letter forever.
      if message.downcast_ref::<DeadLetter>().is_some() || message.downcast_ref::<SuppressedDeadLetter>().is_some() {
        return;
      }
      let Some(dead_letters) = &self.dead_letters else {
        return;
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
    let (_, message, sender) = envelope.into_parts();
    handler(&sender, message);
    drop(handler);
    if let Some(arrivals) = &self.arrivals {
      arrivals.notify();
    }
  }

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {
    self.open.store(false, Ordering::Release);
    if self.drop_handler_on_close {
      let dropped = self.handler.with(Option::take);
      drop(dropped);
    }
  }

  fn is_closed(&self) -> bool {
    !self.open.load(Ordering::Acquire)
  }
}
