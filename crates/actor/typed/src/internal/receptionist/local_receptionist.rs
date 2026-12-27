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

//! The actor that owns registrations and subscriptions in one system.

use alloc::{format, string::String, vec::Vec};
use core::convert::Infallible;

use fraktor_actor_typed_domain::receptionist::Registry;

use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  receptionist::{
    erased::ServiceInstance, CommandKind, Deregistered, Listing, ReceptionistCommand, Registered, ServiceKeyId,
  },
};

/// Owns the local registry and publishes listings as it handles commands.
///
/// Mirrors Pekko's `LocalReceptionist`. Only the actor that owns the
/// registry can replace it. Each role of an actor is watched with its own
/// termination message, as `watchWith` registers it; an actor that takes
/// the other role as well fails the receptionist, as Pekko's
/// `checkWatchingSame` does.
#[derive(Default)]
pub struct LocalReceptionist {
  registry: Registry<ServiceKeyId, ActorRef<Infallible>, ServiceInstance, ActorRef<Listing>>,
}

impl LocalReceptionist {
  /// Returns a fresh behavior for a local receptionist.
  pub fn behavior() -> Behavior<ReceptionistCommand> {
    Behaviors::setup(|ctx| {
      ctx.set_logger_name("org.apache.pekko.actor.typed.internal.receptionist.LocalReceptionist");
      Behaviors::receive_mut(Self::default(), Self::on_message)
    })
  }

  fn listing(&self, key: &ServiceKeyId) -> Listing {
    Listing::local(key.clone(), self.registry.services(key).cloned().collect())
  }

  fn publish(&self, key: &ServiceKeyId) {
    let mut recipients = self.registry.subscribers(key).peekable();
    if recipients.peek().is_none() {
      return;
    }
    let listing = self.listing(key);
    for subscriber in recipients {
      subscriber.tell(listing.clone());
    }
  }

  fn register(
    &mut self,
    ctx: &mut dyn ActorContext<ReceptionistCommand>,
    registered: Registered,
    reply_to: Option<ActorRef<Registered>>,
  ) -> Behavior<ReceptionistCommand> {
    let instance = registered.instance();
    let actor = instance.actor().clone();
    ctx.log().debug(&format!("Actor was registered: {} {actor:?}", key_text(registered.key())));
    // A watch that conflicts fails the actor, and must leave the registry as it was.
    if self.registry.services_of(&actor).is_empty() {
      ctx.watch_with_debug(&actor, ReceptionistCommand(CommandKind::RegisteredActorTerminated(actor.clone())));
    }
    self.registry.register(registered.key(), actor, instance.clone());
    let key = registered.key().clone();
    if let Some(reply_to) = reply_to {
      reply_to.tell(registered);
    }
    self.publish(&key);
    Behavior::same()
  }

  fn deregister(
    &mut self,
    ctx: &mut dyn ActorContext<ReceptionistCommand>,
    deregistered: Deregistered,
    reply_to: Option<ActorRef<Deregistered>>,
  ) -> Behavior<ReceptionistCommand> {
    let actor = deregistered.instance().actor();
    let Some(unwatch) = self.registry.deregister(deregistered.key(), actor) else {
      return Behavior::same();
    };
    ctx.log().debug(&format!("Actor was deregistered: {} {actor:?}", key_text(deregistered.key())));
    if unwatch {
      ctx.unwatch(actor);
    }
    let key = deregistered.key().clone();
    if let Some(reply_to) = reply_to {
      reply_to.tell(deregistered);
    }
    self.publish(&key);
    Behavior::same()
  }

  fn subscribe(
    &mut self,
    ctx: &mut dyn ActorContext<ReceptionistCommand>,
    key: &ServiceKeyId,
    subscriber: ActorRef<Listing>,
  ) -> Behavior<ReceptionistCommand> {
    let actor = subscriber.to_nothing();
    // A watch that conflicts fails the actor, and must leave the registry as it was.
    if self.registry.subscriptions_of(&actor).is_empty() {
      ctx.watch_with_debug(&actor, ReceptionistCommand(CommandKind::SubscriberTerminated(actor.clone())));
    }
    self.registry.subscribe(key, actor, subscriber.clone());
    subscriber.tell(self.listing(key));
    Behavior::same()
  }

  fn service_terminated(
    &mut self,
    ctx: &mut dyn ActorContext<ReceptionistCommand>,
    actor: &ActorRef<Infallible>,
  ) -> Behavior<ReceptionistCommand> {
    let keys = self.registry.services_of(actor);
    if keys.is_empty() {
      return Behavior::same();
    }
    ctx.log().debug(&format!("Registered actor terminated: [{}] {actor:?}", keys_text(&keys)));
    for key in self.registry.service_terminated(actor) {
      self.publish(&key);
    }
    Behavior::same()
  }

  fn subscriber_terminated(
    &mut self,
    ctx: &mut dyn ActorContext<ReceptionistCommand>,
    actor: &ActorRef<Infallible>,
  ) -> Behavior<ReceptionistCommand> {
    ctx.log().debug(&format!(
      "Subscribed actor terminated: [{}] {actor:?}",
      keys_text(&self.registry.subscriptions_of(actor))
    ));
    self.registry.subscriber_terminated(actor);
    Behavior::same()
  }

  fn on_message(
    &mut self,
    ctx: &mut dyn ActorContext<ReceptionistCommand>,
    command: ReceptionistCommand,
  ) -> Behavior<ReceptionistCommand> {
    match command.0 {
      | CommandKind::Register(registered, reply_to) => self.register(ctx, registered, reply_to),
      | CommandKind::Deregister(deregistered, reply_to) => self.deregister(ctx, deregistered, reply_to),
      | CommandKind::Find(key, reply_to) => {
        reply_to.tell(self.listing(&key));
        Behavior::same()
      },
      | CommandKind::Subscribe(key, subscriber) => self.subscribe(ctx, &key, subscriber),
      | CommandKind::RegisteredActorTerminated(actor) => self.service_terminated(ctx, &actor),
      | CommandKind::SubscriberTerminated(actor) => self.subscriber_terminated(ctx, &actor),
    }
  }
}

/// Renders a key as Pekko's `DefaultServiceKey.toString` does.
fn key_text(key: &ServiceKeyId) -> String {
  format!("ServiceKey[{}]({})", key.protocol_name(), key.id())
}

/// Renders keys as Pekko's `keys.mkString(",")` does.
fn keys_text(keys: &[ServiceKeyId]) -> String {
  keys.iter().map(key_text).collect::<Vec<_>>().join(",")
}
