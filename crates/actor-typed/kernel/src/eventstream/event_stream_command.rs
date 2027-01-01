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

//! Public command protocol of the typed event stream, and the messages
//! behind it.

use alloc::sync::Arc;
use core::{any::Any, convert::Infallible, fmt};

use fraktor_actor_kernel::kernel::{
  event::{EventClass, EventStream as ClassicEventStream},
  message::Message,
};

use crate::{
  actor_ref::ActorRef,
  eventstream::{EventConversions, SharedConversions},
  internal::adapter::carried::CarriedMessage,
};

/// A command created by a publish, subscribe or unsubscribe factory on
/// [`EventStream`](crate::eventstream::EventStream).
///
/// Mirrors `org.apache.pekko.actor.typed.eventstream.EventStream.Command`.
#[derive(Clone)]
pub struct EventStreamCommand(pub(crate) CommandKind);

/// Renders the concrete message, as Pekko renders its case classes.
impl fmt::Debug for EventStreamCommand {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.0 {
      | CommandKind::Publish(event) => write!(f, "Publish({})", event.payload_type_name()),
      | CommandKind::Subscribe(sub) => write!(f, "Subscribe({:?}, {})", sub.subscriber, sub.topic),
      | CommandKind::Unsubscribe(subscriber) => write!(f, "Unsubscribe({subscriber:?})"),
      | CommandKind::DeclareSubclass(_) => f.write_str("DeclareSubclass"),
    }
  }
}

/// Declares one subclass link on the kernel stream and in the conversions.
pub(crate) type DeclareLink = fn(&ClassicEventStream, &SharedConversions);

#[derive(Clone)]
pub(crate) enum CommandKind {
  Publish(Message),
  Subscribe(Subscription),
  Unsubscribe(ActorRef<Infallible>),
  DeclareSubclass(DeclareLink),
}

type Deliver = Arc<dyn Fn(&dyn Any, Option<Message>, &EventConversions) + Send + Sync>;

/// A typed subscriber, the event class it listens to, and the delivery that
/// turns a published event of that class into the subscriber's message.
///
/// Mirrors the `subscriber` and `topic` of Pekko's `EventStream.Subscribe`.
/// The topic is the kernel channel a typed publication of the subscribed
/// type travels on.
#[derive(Clone)]
pub(crate) struct Subscription {
  subscriber: ActorRef<Infallible>,
  topic: EventClass,
  carried: fn(&mut EventConversions),
  deliver: Deliver,
}

impl Subscription {
  /// Subscribes `subscriber` to `E` and the declared subclasses of `E`.
  pub(crate) fn new<E: Clone + Send + 'static>(subscriber: ActorRef<E>) -> Self {
    let key = subscriber.to_nothing();
    let deliver: Deliver = Arc::new(move |event: &dyn Any, dead_letter, conversions: &EventConversions| {
      let event = event.downcast_ref::<E>().cloned().or_else(|| conversions.convert::<E>(event));
      match (event, dead_letter) {
        | (Some(event), Some(dead_letter)) => subscriber.tell_made_from(event, dead_letter),
        | (Some(event), None) => subscriber.tell(event),
        | (None, _) => {},
      }
    });
    let topic = EventClass::of::<CarriedMessage<E>>();
    Self { subscriber: key, topic, carried: EventConversions::carried::<E>, deliver }
  }

  pub(crate) fn subscriber(&self) -> &ActorRef<Infallible> {
    &self.subscriber
  }

  pub(crate) fn topic(&self) -> EventClass {
    self.topic
  }

  /// Lets `conversions` read the subscribed type out of its envelope.
  pub(crate) fn register(&self, conversions: &mut EventConversions) {
    (self.carried)(conversions);
  }

  /// Hands `event`, which is of the subscribed type or of a declared subclass,
  /// to the subscriber. `dead_letter` is the kernel event that `event` stands for, when it is a
  /// dead letter or a suppressed one.
  pub(crate) fn deliver(&self, event: &dyn Any, dead_letter: Option<Message>, conversions: &EventConversions) {
    (self.deliver)(event, dead_letter, conversions);
  }
}
