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

//! What the subscription table of an event stream holds of one subscriber.

use alloc::boxed::Box;

use fraktor_actor_port::supervision::RunOutcome;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

/// Makes the message that a subscriber reads of an event.
type Convert = dyn Fn(&Message) -> Option<Message> + Send + Sync;

/// How one subscriber gets an event in a form of its own.
struct Delivery {
  convert: Box<Convert>,
  system: WeakActorSystem,
}

/// An actor that listens to a channel, and how an event reaches it.
///
/// Mirrors the `Subscriber` of `EventStream`, an `ActorRef` that `publish`
/// tells the event (`event/EventStream.scala:51-54`).
///
/// One actor may be [told](Self::told) the events of a channel and be
/// [handed](Self::handed) them as well, which are two entries of the table. They
/// are one subscriber all the same: a publication picks the actor once, and
/// hands it the event when one of its entries does.
///
/// The delivery never changes. A publication that has picked its recipients
/// therefore reaches them as they had subscribed, whatever the table says by
/// the time it gets to them (`event/EventBus.scala:174-186`).
#[derive(Clone)]
pub(super) struct Subscriber {
  actor: ActorRef,
  delivery: Option<Arc<Delivery>>,
}

impl Subscriber {
  /// An actor that is told each event as it is.
  pub(super) const fn told(actor: ActorRef) -> Self {
    Self { actor, delivery: None }
  }

  /// An actor of `system` that is told what `convert` makes of each event.
  pub(super) fn handed(
    actor: ActorRef,
    system: WeakActorSystem,
    convert: impl Fn(&Message) -> Option<Message> + Send + Sync + 'static,
  ) -> Self {
    Self { actor, delivery: Some(Arc::new(Delivery { convert: Box::new(convert), system })) }
  }

  pub(super) const fn actor(&self) -> &ActorRef {
    &self.actor
  }

  /// Whether the actor gets the event in a form of its own.
  pub(super) const fn is_handed(&self) -> bool {
    self.delivery.is_some()
  }

  /// Sends the event in `message` to the actor, from no sender.
  pub(super) fn publish(&self, message: &Message) {
    match &self.delivery {
      | Some(delivery) => delivery.run(&self.actor, message),
      | None => self.actor.tell(message.clone(), self.actor.no_sender()),
    }
  }
}

/// Whether two entries are of one actor and reach it in the same way.
impl PartialEq for Subscriber {
  fn eq(&self, other: &Self) -> bool {
    self.actor == other.actor && self.is_handed() == other.is_handed()
  }
}

/// Whether the entry is one of the actor.
impl PartialEq<ActorRef> for Subscriber {
  fn eq(&self, other: &ActorRef) -> bool {
    self.actor == *other
  }
}

impl Delivery {
  /// Tells `actor` the event in `message` in its own form, and logs a panic of the conversion as
  /// one of the send.
  ///
  /// Pekko's cell catches what a send to its actor throws
  /// (`actor/dungeon/Dispatch.scala:136-179`), so neither the publisher nor the
  /// next subscriber sees it. The same send checks the message of a `DeadLetter` when the system verifies
  /// its messages, before the conversion hides it.
  fn run(&self, actor: &ActorRef, message: &Message) {
    if !message.is::<DeadLetter>() {
      return self.send(actor, message);
    }
    if let Some(letter) = actor.verified_letter(message) {
      self.send(actor, &letter);
    }
  }

  /// The send reports its own failure. What a log handler throws at that report goes on to the
  /// publisher, so only the conversion is caught here (`event/EventStream.scala:51-54`,
  /// `actor/dungeon/Dispatch.scala:136-148`, #3991).
  fn send(&self, actor: &ActorRef, message: &Message) {
    if let Some(converted) = self.converted(actor, message) {
      actor.tell(converted, actor.no_sender());
    }
  }

  fn converted(&self, actor: &ActorRef, message: &Message) -> Option<Message> {
    let system = self.system.upgrade_optional();
    let Some((system, catcher)) = system.as_ref().and_then(|system| Some((system, system.failure_catcher()?))) else {
      return (self.convert)(message);
    };
    let mut converted = None;
    let outcome = catcher.run(&mut || converted = (self.convert)(message));
    if matches!(outcome, RunOutcome::Failed { .. }) {
      system.report_failed_send(actor, outcome);
    }
    converted
  }
}
