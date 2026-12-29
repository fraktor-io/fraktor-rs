// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Kernel-backed [`ActorSystemView`] exposed by
//! [`ActorContextAdapter`](crate::internal::adapter::actor::ActorContextAdapter).

use alloc::sync::Arc;
use core::convert::Infallible;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_system::{coordinated_shutdown::CoordinatedShutdown, WeakActorSystem},
  },
  sync::Arc as KernelArc,
};

use crate::{
  actor_ref::ActorRef,
  actor_system::{ActorSystem, ActorSystemView, Settings},
  eventstream::{EventStream, EventStreamCommand},
  receptionist::{Receptionist, ReceptionistCommand},
};

/// The cause of the error that a dropped system gives in place of its adapter.
const SYSTEM_GONE: &str = "ActorSystemGone";

/// Minimal read-only system view derived from the running actor's root path.
pub(crate) struct KernelActorSystemView {
  root_path: RootActorPath,
  path: ActorPath,
  system: WeakActorSystem,
}

impl KernelActorSystemView {
  /// Builds the system view from the kernel actor's `root_path`, and creates the
  /// typed adapter of the system unless it exists.
  ///
  /// Mirrors `ActorSystemAdapter(classicActorContext.system)`
  /// (`ActorContextAdapter.scala:65`). The view does not keep the adapter,
  /// because the adapter owns the executor that owns the actor.
  ///
  /// # Panics
  ///
  /// Panics with the failure of the creation, as Pekko throws it again
  /// (`ActorSystem.scala:1220`). An actor that outlives its dropped system still
  /// gets a view.
  pub(crate) fn new(root_path: RootActorPath, system: WeakActorSystem) -> Self {
    match ActorSystem::<Infallible>::adapter_of(&system) {
      | Err(error) if error.cause_name() != SYSTEM_GONE => panic!("{error}"),
      | _ => {},
    }
    let path = root_path.with_child("user");
    Self { root_path, path, system }
  }
}

impl ActorSystemView for KernelActorSystemView {
  fn name(&self) -> &str {
    self.root_path.address().system()
  }

  /// Panics when the system is gone, as [`ActorSystemView::settings`] says.
  fn settings(&self) -> Settings {
    ActorSystem::<Infallible>::adapter_of(&self.system).unwrap_or_else(|error| panic!("{error}")).settings()
  }

  fn address(&self) -> &Address {
    self.root_path.address()
  }

  fn path(&self) -> &ActorPath {
    &self.path
  }

  fn is_terminated(&self) -> bool {
    false
  }

  fn is_initialized(&self) -> bool {
    self.system.is_initialized()
  }

  fn receptionist(&self) -> ActorRef<ReceptionistCommand> {
    Receptionist::for_system(&self.system).actor_ref().clone()
  }

  fn event_stream(&self) -> ActorRef<EventStreamCommand> {
    EventStream::for_system(&self.system).actor_ref().clone()
  }

  fn as_typed_system(&self) -> Option<Arc<ActorSystem<Infallible>>> {
    ActorSystem::<Infallible>::adapter_of(&self.system).ok()
  }

  fn coordinated_shutdown(&self) -> Option<KernelArc<CoordinatedShutdown>> {
    self.system.coordinated_shutdown()
  }
}
