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

use alloc::format;
use core::convert::Infallible;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    dead_letter::{DeadLetter as ClassicDeadLetter, SuppressedDeadLetter as ClassicSuppressedDeadLetter},
    supervision::ActorError,
    Actor, ActorContext as ClassicActorContext, Dropped as ClassicDropped, Props as ClassicProps,
    UnhandledMessage as ClassicUnhandledMessage,
  },
  event::EventStream as ClassicEventStream,
  message::Message,
};

use crate::{
  actor_ref::ActorRef,
  eventstream::{
    AllDeadLetters, CommandKind, DeadLetter, Dropped, EventStreamCommand, SharedConversions, Subscription,
    SuppressedDeadLetter, UnhandledMessage,
  },
  internal::adapter::carried::CarriedMessage,
};

/// Carries out the commands of the typed event stream on the kernel stream.
///
/// Mirrors `EventStreamAdapter` (`EventStreamAdapter.scala:35-45`), which
/// publishes, subscribes and unsubscribes on the classic stream. The kernel
/// stream holds the typed subscriber itself, and hands it each event on the
/// thread of the publisher. So no actor stands between the two, and an event
/// that the stream has picked a subscriber for reaches it also when it
/// unsubscribes before its turn.
///
/// Pekko tells a typed actor the event object. A typed actor of the port takes
/// what its typed references send, so its subscription converts the event and
/// sends it (#570).
pub(crate) struct EventStreamAdapter {
  conversions: SharedConversions,
}

impl EventStreamAdapter {
  /// Every incarnation shares the conversions, as those of Pekko share the
  /// class hierarchy: a restart keeps the subscriptions and the declared links.
  pub(crate) fn props() -> ClassicProps {
    let conversions = SharedConversions::default();
    ClassicProps::new(move || Self { conversions: conversions.clone() })
  }

  /// Declares that a typed publication of `Child` reaches the subscribers of
  /// `Parent`, as `convert` makes it.
  ///
  /// The conversion comes first: from the link on, the stream may pick a
  /// subscriber that needs it.
  pub(crate) fn declare_carried<Child, Parent>(
    stream: &ClassicEventStream,
    conversions: &SharedConversions,
    convert: fn(&Child) -> Parent,
  ) where
    Child: Send + 'static,
    Parent: Send + 'static,
  {
    conversions.extend(|conversions| {
      conversions.carried::<Child>();
      conversions.declare(convert);
    });
    stream.declare_subclass::<CarriedMessage<Child>, CarriedMessage<Parent>>();
  }

  /// Declares that a kernel event reaches the subscribers of its typed view.
  fn declare_view<Classic: 'static, View: Send + 'static>(
    stream: &ClassicEventStream,
    conversions: &SharedConversions,
    convert: fn(&Classic) -> View,
  ) {
    conversions.extend(|conversions| conversions.declare(convert));
    stream.declare_subclass::<Classic, CarriedMessage<View>>();
  }

  fn declare_views(&self, stream: &ClassicEventStream) {
    let conversions = &self.conversions;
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

  /// `eventStream.subscribe(subscriber.toClassic, s.topic)`.
  ///
  /// The message of the subscriber keeps the dead letter that it was made from, so that its
  /// mailbox turns away the dead letter and not a new message: a closed one drops it, and a full one
  /// makes another dead letter of it.
  fn subscribe(&self, stream: &ClassicEventStream, subscription: Subscription) -> Result<(), ActorError> {
    let subscriber = to_classic(subscription.subscriber())?;
    self.conversions.extend(|conversions| subscription.register(conversions));
    let conversions = self.conversions.clone();
    stream.subscribe_handing_over(subscriber, subscription.topic(), move |event| {
      let conversions = conversions.current();
      let dead_letter = event.dead_letter_event();
      let mut converted = None;
      event.inspect_payload(|payload| {
        conversions.with_event(payload, &mut |event| {
          let dead_letter = dead_letter.clone().or_else(|| AllDeadLetters::kernel_dead_letter(event));
          converted = subscription.convert(event, &conversions).map(|message| message.made_from(dead_letter));
        });
      });
      converted
    });
    Ok(())
  }
}

/// Returns the kernel's reference to `subscriber`.
///
/// Mirrors `ActorRefAdapter.toClassic` (`ActorRefAdapter.scala:60-68`), which
/// throws for a reference that stands for no actor of a system.
fn to_classic(subscriber: &ActorRef<Infallible>) -> Result<ClassicActorRef, ActorError> {
  subscriber
    .classic_ref()
    .ok_or_else(|| ActorError::message(format!("Only adapted classic ActorRefs permissible ({subscriber:?})")))
}

impl Actor for EventStreamAdapter {
  fn pre_start(&mut self, context: &mut ClassicActorContext<'_>) -> Result<(), ActorError> {
    if let Some(stream) = context.event_stream() {
      self.declare_views(&stream);
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let command = message.downcast_ref::<CarriedMessage<EventStreamCommand>>().and_then(CarriedMessage::take);
    let (Some(EventStreamCommand(command)), Some(stream)) = (command, context.event_stream()) else {
      return Ok(());
    };
    match command {
      | CommandKind::Publish(event) => stream.publish(event),
      | CommandKind::Subscribe(subscription) => self.subscribe(&stream, subscription)?,
      | CommandKind::Unsubscribe(subscriber) => stream.unsubscribe_all(Some(to_classic(&subscriber)?)),
      | CommandKind::DeclareSubclass(declare) => declare(&stream, &self.conversions),
    }
    Ok(())
  }
}
