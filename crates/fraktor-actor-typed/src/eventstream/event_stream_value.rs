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

//! The typed event stream extension and the constructors for its commands.

use alloc::{string::ToString, sync::Arc};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::{ActorSystem as ClassicActorSystem, WeakActorSystem},
  extension::{Extension, ExtensionError, ExtensionId},
  ClassicActorSystemProvider,
};

use crate::{
  actor_ref::ActorRef,
  eventstream::{CommandKind, EventStreamAdapter, EventStreamCommand, Subscription},
  internal::adapter::{carried::CarriedMessage, classic::ClassicRef},
};

/// The typed front of a system's event stream.
///
/// Mirrors `EventStreamExtension`, whose actor accepts the commands of
/// `org.apache.pekko.actor.typed.eventstream.EventStream`, and the
/// `EventStream` object whose case classes build them.
pub struct EventStream {
  actor: ActorRef<EventStreamCommand>,
}

impl Extension for EventStream {}

/// Type identity of the typed event stream extension.
struct EventStreamId;

impl ExtensionId for EventStreamId {
  type Ext = EventStream;

  fn create_extension(&self, system: &mut ClassicActorSystem) -> Result<Self::Ext, ExtensionError> {
    EventStream::create(&system.downgrade())
  }
}

impl EventStream {
  /// Returns the event stream extension of `system`, starting its actor on
  /// the first call.
  ///
  /// # Panics
  ///
  /// Panics when the kernel cannot start the actor.
  pub fn get(system: &(impl ClassicActorSystemProvider + ?Sized)) -> Arc<Self> {
    Self::for_system(&system.classic_system().downgrade())
  }

  pub(crate) fn for_system(system: &WeakActorSystem) -> Arc<Self> {
    system.register_typed_extension_with(&EventStreamId, Self::create).unwrap_or_else(|error| panic!("{error}"))
  }

  /// Starts the actor below `/system` named `eventstream`, as
  /// `EventStreamExtension` does.
  fn create(system: &WeakActorSystem) -> Result<Self, ExtensionError> {
    let actor = system
      .system_actor_of(EventStreamAdapter::props(), "eventstream")
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    Ok(Self { actor: ActorRef::new(Arc::new(ClassicRef::new(actor, system.dead_letters()))) })
  }

  /// Returns the actor that handles this system's event stream commands.
  pub fn actor_ref(&self) -> &ActorRef<EventStreamCommand> {
    &self.actor
  }

  /// Publishes `event` to every subscriber of its type or of a declared
  /// superclass.
  ///
  /// Mirrors `EventStream.Publish`. The event travels in the envelope typed
  /// messages travel in, and each subscriber receives its own clone.
  pub fn publish<E: Send + 'static>(event: E) -> EventStreamCommand {
    EventStreamCommand(CommandKind::Publish(CarriedMessage::new(event).into_message()))
  }

  /// Subscribes `subscriber` to the events of type `E` and of its declared
  /// subclasses.
  ///
  /// Mirrors `EventStream.Subscribe(subscriber)`. The same actor can
  /// subscribe to several types; to subscribe an actor of a wider message
  /// type, as Pekko's `Subscribe[E](ref)` accepts, subscribe
  /// [`ActorRef::narrow`] of it.
  pub fn subscribe<E: Clone + Send + 'static>(subscriber: ActorRef<E>) -> EventStreamCommand {
    EventStreamCommand(CommandKind::Subscribe(Subscription::new(subscriber)))
  }

  /// Removes every subscription of `subscriber`.
  ///
  /// Mirrors `EventStream.Unsubscribe`. An event published before it still
  /// reaches the subscriber.
  pub fn unsubscribe<M: 'static>(subscriber: ActorRef<M>) -> EventStreamCommand {
    EventStreamCommand(CommandKind::Unsubscribe(subscriber.to_nothing()))
  }

  /// Declares that `Child` is a subclass of `Parent`: a subscriber of
  /// `Parent` also receives each published `Child`, as `Parent::from(child)`.
  ///
  /// Pekko reads the class hierarchy from the JVM. Rust has none, so a
  /// subtype link is declared once per system before it is relied on, the
  /// way [`declare_subclass`](fraktor_actor_kernel::kernel::event::EventStream::declare_subclass)
  /// declares one on the kernel stream (an environment difference,
  /// `docs/pekko-differences/570-event-stream-declare-subclass.yaml`, #570).
  /// Links chain: after `C -> B` and `B -> A`, a subscriber of `A` receives
  /// each `C`. The kernel's dead letter events reach subscribers of their typed
  /// views and `AllDeadLetters` without a declaration.
  pub fn declare_subclass<Child, Parent>() -> EventStreamCommand
  where
    Child: Clone + Send + 'static,
    Parent: From<Child> + Send + 'static,
  {
    EventStreamCommand(CommandKind::DeclareSubclass(|stream, conversions| {
      EventStreamAdapter::declare_carried::<Child, Parent>(stream, conversions, |child| Parent::from(child.clone()));
    }))
  }
}
