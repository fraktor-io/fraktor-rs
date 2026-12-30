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

//! The TCP extension of an actor system.

use alloc::string::ToString;

use super::actors::{Shared, TcpCoordinator};
use super::TcpSettings;
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    extension::{Extension, ExtensionError},
  },
  io::{selection_handler::SelectionHandlerSettings, IoExtension},
  sync::Arc,
};

/// The TCP extension of an actor system. Mirrors `TcpExt`.
pub struct TcpExt {
  coordinator: ActorRef,
}

impl TcpExt {
  /// Starts the manager as `/system/IO-TCP`.
  pub(super) fn start(
    system: &mut ActorSystem,
    settings: TcpSettings,
    selection: SelectionHandlerSettings,
  ) -> Result<Self, ExtensionError> {
    let shared = Arc::new(Shared::new(settings, system.locks()));
    let coordinator = system
      .system_actor_of(TcpCoordinator::props(shared, selection), "IO-TCP")
      .map_err(|error| ExtensionError::new("ActorCreationError", error.to_string()))?;
    Ok(Self { coordinator })
  }
}

impl Extension for TcpExt {}

impl IoExtension for TcpExt {
  fn manager_ref(&self) -> ActorRef {
    self.coordinator.clone()
  }
}
