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

//! The UDP extension of an actor system.

use alloc::string::ToString;

use super::actors::UdpCoordinator;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    extension::{Extension, ExtensionError},
  },
  io::{udp_shared::UdpShared, IoExtension},
  sync::Arc,
};

/// The UDP extension of an actor system. Mirrors `UdpExt`.
pub struct UdpExt {
  coordinator: ActorRef,
}

impl UdpExt {
  /// Starts the manager as `/system/IO-UDP-FF`.
  pub(super) fn start(system: &mut ActorSystem, shared: UdpShared) -> Result<Self, ExtensionError> {
    let coordinator = system
      .system_actor_of(UdpCoordinator::props(Arc::new(shared)), "IO-UDP-FF")
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    Ok(Self { coordinator })
  }
}

impl Extension for UdpExt {}

impl IoExtension for UdpExt {
  fn manager_ref(&self) -> ActorRef {
    self.coordinator.clone()
  }
}
