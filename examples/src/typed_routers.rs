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

//! Shared actors, protocol, and router builders for the typed `Routers` example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/RouterSpec.scala`
//! (`#pool`, `#broadcast`, `#group`, `#strategy`).

mod worker_command;
mod worker_handled;

use std::io;

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
  receptionist::{Receptionist, ServiceKey},
  routing::Routers,
};
pub use worker_command::WorkerCommand;
pub use worker_handled::WorkerHandled;

/// Returns the shared [`ServiceKey`] under which group-router workers register.
#[must_use]
pub fn worker_service_key() -> ServiceKey<WorkerCommand> {
  ServiceKey::new("log-worker")
}

/// Logs each incoming [`WorkerCommand`] and reports the handling routee to `observer`.
#[must_use]
pub fn worker(observer: ActorRef<WorkerHandled>) -> Behavior<WorkerCommand> {
  Behaviors::setup(move |ctx| {
    ctx.log().info("Starting worker");

    let observer = observer.clone();
    Behaviors::receive(move |ctx, command| {
      let worker_name = ctx.self_ref().path().name().to_owned();
      match command {
        | WorkerCommand::DoLog { text } => {
          ctx.log().info(&format!("Got message {text}"));
          observer.tell(WorkerHandled::new(worker_name, text, false));
        },
        | WorkerCommand::DoBroadcastLog { text } => {
          ctx.log().info(&format!("Got broadcast message {text}"));
          observer.tell(WorkerHandled::new(worker_name, text, true));
        },
        | WorkerCommand::DoKeyedLog { key, text } => {
          ctx.log().info(&format!("Got keyed message [{key}] {text}"));
          observer.tell(WorkerHandled::new(worker_name, text, false));
        },
      }
      Behaviors::same()
    })
  })
}

/// Wraps [`worker`] with restart supervision (mirrors upstream `Behaviors.supervise(Worker())`).
#[must_use]
pub fn supervised_worker(observer: ActorRef<WorkerHandled>) -> Behavior<WorkerCommand> {
  Behaviors::supervise(worker(observer)).on_failure::<io::Error>(SupervisorStrategy::restart())
}

/// Registers itself with the [`Receptionist`] under [`worker_service_key`] and runs [`worker`].
#[must_use]
pub fn registered_worker(observer: ActorRef<WorkerHandled>) -> Behavior<WorkerCommand> {
  Behaviors::setup(move |ctx| {
    let key = worker_service_key();
    ctx.system().receptionist().tell(Receptionist::register(&key, ctx.self_ref()));
    worker(observer.clone())
  })
}

/// Builds a round-robin pool router of `pool_size` supervised workers (`#pool`).
#[must_use]
pub fn log_pool(pool_size: usize, observer: ActorRef<WorkerHandled>) -> Behavior<WorkerCommand> {
  Routers::pool(pool_size, supervised_worker(observer)).into()
}

/// Builds a pool router that broadcasts [`WorkerCommand::DoBroadcastLog`] to all routees
/// (`#broadcast`).
#[must_use]
pub fn broadcast_pool(pool_size: usize, observer: ActorRef<WorkerHandled>) -> Behavior<WorkerCommand> {
  Routers::pool(pool_size, supervised_worker(observer)).with_broadcast_predicate(WorkerCommand::is_broadcast).into()
}

/// Builds a group router using the default random strategy over [`Receptionist`] routees
/// (`#group`).
#[must_use]
pub fn group_router(key: ServiceKey<WorkerCommand>) -> Behavior<WorkerCommand> {
  Routers::group(key).into()
}

/// Builds a group router configured with round-robin routing (`#strategy`).
#[must_use]
pub fn round_robin_group_router(key: ServiceKey<WorkerCommand>) -> Behavior<WorkerCommand> {
  Routers::group(key).with_round_robin_routing().into()
}

/// Builds a pool router configured with consistent-hashing routing (`#strategy`).
#[must_use]
pub fn consistent_hashing_pool(
  pool_size: usize,
  virtual_nodes_factor: u32,
  observer: ActorRef<WorkerHandled>,
) -> Behavior<WorkerCommand> {
  Routers::pool(pool_size, supervised_worker(observer))
    .with_consistent_hashing_routing(virtual_nodes_factor, WorkerCommand::hash_key)
    .into()
}

/// Builds a pool router configured with random routing (`#strategy`).
#[must_use]
pub fn random_pool(pool_size: usize, observer: ActorRef<WorkerHandled>) -> Behavior<WorkerCommand> {
  Routers::pool(pool_size, supervised_worker(observer)).with_random_routing().into()
}
