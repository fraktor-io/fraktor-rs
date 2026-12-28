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

//! The system actor behind the typed event stream.

use alloc::vec::Vec;
use core::convert::Infallible;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::{DeadLetter as ClassicDeadLetter, SuppressedDeadLetter as ClassicSuppressedDeadLetter},
    supervision::ActorError,
    Actor, ActorContext as ClassicActorContext, Dropped as ClassicDropped, Props as ClassicProps, Terminated,
    UnhandledMessage as ClassicUnhandledMessage,
  },
  event::EventStream as ClassicEventStream,
  message::Message,
};

use crate::{
  actor_ref::ActorRef,
  eventstream::{
    AllDeadLetters, ClearSubscriptions, CommandKind, DeadLetter, Dropped, EventConversions, EventStreamBridge,
    EventStreamCommand, Subscription, SuppressedDeadLetter, UnhandledMessage,
  },
  internal::adapter::carried::CarriedMessage,
};

/// Carries out the commands of the typed event stream on the kernel stream.
///
/// Mirrors `EventStreamAdapter`, which publishes, subscribes and
/// unsubscribes on the classic stream. Each typed subscriber is represented
/// on the kernel stream by one [`EventStreamBridge`] for its lifetime, so the
/// events it receives keep one order across `Unsubscribe` and a later
/// `Subscribe`.
pub(crate) struct EventStreamAdapter {
  conversions: EventConversions,
  bridges: Vec<(ActorRef<Infallible>, ClassicActorRef)>,
}

impl EventStreamAdapter {
  pub(crate) fn props() -> ClassicProps {
    ClassicProps::new(|| Self { conversions: EventConversions::default(), bridges: Vec::new() })
  }

  /// Declares that a typed publication of `Child` reaches the subscribers of
  /// `Parent`, as `convert` makes it.
  pub(crate) fn declare_carried<Child, Parent>(
    stream: &ClassicEventStream,
    conversions: &mut EventConversions,
    convert: fn(&Child) -> Parent,
  ) where
    Child: Send + 'static,
    Parent: Send + 'static,
  {
    stream.declare_subclass::<CarriedMessage<Child>, CarriedMessage<Parent>>();
    conversions.carried::<Child>();
    conversions.declare(convert);
  }

  /// Declares that a kernel event reaches the subscribers of its typed view.
  fn declare_view<Classic: 'static, View: Send + 'static>(
    stream: &ClassicEventStream,
    conversions: &mut EventConversions,
    convert: fn(&Classic) -> View,
  ) {
    stream.declare_subclass::<Classic, CarriedMessage<View>>();
    conversions.declare(convert);
  }

  fn declare_views(&mut self, stream: &ClassicEventStream) {
    let conversions = &mut self.conversions;
    Self::declare_view(stream, conversions, |event: &ClassicDeadLetter| DeadLetter::from_classic(event.clone()));
    Self::declare_view(stream, conversions, |event: &ClassicDropped| Dropped::from_classic(event.clone()));
    Self::declare_view(stream, conversions, |event: &ClassicSuppressedDeadLetter| {
      SuppressedDeadLetter::from_classic(event.clone())
    });
    Self::declare_view(stream, conversions, |event: &ClassicUnhandledMessage| {
      UnhandledMessage::from_classic(event.clone())
    });
    Self::declare_carried::<DeadLetter, AllDeadLetters>(stream, conversions, |event| {
      AllDeadLetters::DeadLetter(event.clone())
    });
    Self::declare_carried::<Dropped, AllDeadLetters>(stream, conversions, |event| {
      AllDeadLetters::Dropped(event.clone())
    });
    Self::declare_carried::<SuppressedDeadLetter, AllDeadLetters>(stream, conversions, |event| {
      AllDeadLetters::SuppressedDeadLetter(event.clone())
    });
    Self::declare_carried::<UnhandledMessage, AllDeadLetters>(stream, conversions, |event| {
      AllDeadLetters::UnhandledMessage(event.clone())
    });
  }

  fn subscribe(&mut self, ctx: &mut ClassicActorContext<'_>, stream: &ClassicEventStream, subscription: Subscription) {
    let known = self.bridges.iter().find(|(subscriber, _)| subscriber == subscription.subscriber());
    let bridge = match known {
      | Some((_, bridge)) => bridge.clone(),
      | None => {
        let bridge = ctx.actor_of_anonymous(EventStreamBridge::props(subscription.subscriber().clone()));
        ctx.watch(&bridge).unwrap_or_else(|error| panic!("{error}"));
        self.bridges.push((subscription.subscriber().clone(), bridge.clone()));
        bridge
      },
    };
    subscription.register(&mut self.conversions);
    let topic = subscription.topic();
    bridge.tell(Message::new(self.conversions.clone()), bridge.no_sender());
    bridge.tell(Message::new(subscription), bridge.no_sender());
    stream.subscribe(Some(bridge), topic);
  }

  fn unsubscribe(&self, stream: &ClassicEventStream, subscriber: &ActorRef<Infallible>) {
    if let Some((_, bridge)) = self.bridges.iter().find(|(known, _)| known == subscriber) {
      stream.unsubscribe_all(Some(bridge.clone()));
      // The bridge clears its subscriptions after the events already queued for it.
      bridge.tell(Message::new(ClearSubscriptions), bridge.no_sender());
    }
  }
}

impl Actor for EventStreamAdapter {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    if let Some(stream) = context.event_stream() {
      self.declare_views(&stream);
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.bridges.retain(|(_, bridge)| bridge != terminated.target());
      return Ok(());
    }
    let command = message.downcast_ref::<CarriedMessage<EventStreamCommand>>().and_then(CarriedMessage::take);
    let (Some(EventStreamCommand(command)), Some(stream)) = (command, context.event_stream()) else {
      return Ok(());
    };
    match command {
      | CommandKind::Publish(event) => stream.publish(event),
      | CommandKind::Subscribe(subscription) => self.subscribe(context, &stream, subscription),
      | CommandKind::Unsubscribe(subscriber) => self.unsubscribe(&stream, &subscriber),
      | CommandKind::DeclareSubclass(declare) => {
        declare(&stream, &mut self.conversions);
        for (_, bridge) in &self.bridges {
          bridge.tell(Message::new(self.conversions.clone()), bridge.no_sender());
        }
      },
    }
    Ok(())
  }
}
