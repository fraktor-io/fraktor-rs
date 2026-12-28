// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Shared actors and protocol for the typed `Receptionist` service discovery example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `cluster-typed/src/test/scala/docs/org/apache/pekko/cluster/typed/ReceptionistExample.scala`
//! (`#ping-service`, `#pinger`, `#pinger-guardian`, `#find`, `#deregister`).

mod ping_command;
mod ping_coordinator_command;
mod pong;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  receptionist::{Listing, Receptionist, ServiceKey},
};

pub use ping_command::PingCommand;
pub use ping_coordinator_command::PingCoordinatorCommand;
pub use pong::Pong;

/// Returns the shared [`ServiceKey`] under which [`ping_responder`] instances register.
#[must_use]
pub fn ping_service_key() -> ServiceKey<PingCommand> {
  ServiceKey::new("pingService")
}

/// Registers itself with the [`Receptionist`] under [`ping_service_key`] and replies
/// with [`Pong`] to every [`PingCommand::Ping`] (mirrors upstream `PingService`).
#[must_use]
pub fn ping_responder() -> Behavior<PingCommand> {
  Behaviors::setup(|ctx| {
    let key = ping_service_key();
    ctx.system().receptionist().tell(Receptionist::register(&key, ctx.self_ref()));

    Behaviors::receive(move |ctx, command| match command {
      | PingCommand::Ping { reply_to } => {
        ctx.log().info(&format!("Pinged by {}", reply_to.path()));
        reply_to.tell(Pong);
        Behaviors::same()
      },
      | PingCommand::Deregister => {
        ctx.system().receptionist().tell(Receptionist::deregister(&key, ctx.self_ref()));
        Behaviors::same()
      },
    })
  })
}

/// Sends one [`PingCommand::Ping`] to `target`, reports the pong to `on_pong`, and stops.
#[must_use]
pub fn pinger(target: ActorRef<PingCommand>, on_pong: ActorRef<String>) -> Behavior<Pong> {
  let target_name = target.path().name().to_owned();
  Behaviors::setup(move |ctx| {
    target.tell(PingCommand::Ping { reply_to: ctx.self_ref() });

    let on_pong = on_pong.clone();
    let target_name = target_name.clone();
    Behaviors::receive(move |ctx, Pong| {
      ctx.log().info(&format!("{} was ponged!!", ctx.self_ref().path()));
      on_pong.tell(format!("ponged:{target_name}"));
      Behaviors::stopped()
    })
  })
}

/// Subscribes to [`ping_service_key`] listings and spawns a [`pinger`] for every discovered
/// [`ping_responder`] instance.
#[must_use]
pub fn guardian(on_pong: ActorRef<String>) -> Behavior<Listing> {
  Behaviors::setup(move |ctx| {
    let key = ping_service_key();
    ctx.system().receptionist().tell(Receptionist::subscribe(&key, ctx.self_ref()));
    drop(ctx.spawn(ping_responder(), "ping-service"));

    let on_pong = on_pong.clone();
    Behaviors::receive(move |ctx, listing: Listing| {
      if listing.is_for_key(&key) {
        for responder in listing.service_instances(&key) {
          drop(ctx.spawn_anonymous(pinger(responder, on_pong.clone())));
        }
      }
      Behaviors::same()
    })
  })
}

/// Uses `Receptionist::find` with a `message_adapter` to discover registered [`ping_responder`]
/// instances on demand when [`PingCoordinatorCommand::PingAll`] arrives (mirrors upstream
/// `PingManager`).
#[must_use]
pub fn ping_coordinator(on_pong: ActorRef<String>) -> Behavior<PingCoordinatorCommand> {
  Behaviors::setup(move |ctx| {
    let key = ping_service_key();
    let listing_adapter = ctx.message_adapter(PingCoordinatorCommand::ListingResponse);

    let on_pong = on_pong.clone();
    Behaviors::receive(move |ctx, command| match command {
      | PingCoordinatorCommand::PingAll => {
        ctx.system().receptionist().tell(Receptionist::find(&key, listing_adapter.clone()));
        Behaviors::same()
      },
      | PingCoordinatorCommand::ListingResponse(listing) => {
        if listing.is_for_key(&key) {
          for responder in listing.service_instances(&key) {
            drop(ctx.spawn_anonymous(pinger(responder, on_pong.clone())));
          }
        }
        Behaviors::same()
      },
    })
  })
}
