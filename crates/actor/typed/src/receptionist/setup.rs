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

//! Setup entry that replaces the receptionist of a system.

use alloc::sync::Arc;
use core::{convert::Infallible, fmt};

use fraktor_actor_kernel::kernel::actor::{extension::ExtensionError, setup::Setup};

use crate::{actor_system::ActorSystem, receptionist::Receptionist};

type ReceptionistFactory = Arc<dyn Fn(&ActorSystem<Infallible>) -> Result<Receptionist, ExtensionError> + Send + Sync>;

/// Replaces the default receptionist of the system whose
/// [`ActorSystemSetup`](fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup)
/// holds it.
///
/// Mirrors `ReceptionistSetup` (`Receptionist.scala:465-477`), which Pekko
/// intends for tests that need a stub or a mock, such as the reference of a
/// test probe. The system calls the factory where it would start its local
/// receptionist, and at the same time: a system of the typed constructors while
/// it starts, and a classic system that did not select
/// [`Receptionist::preparation`] on the first access.
#[derive(Clone)]
pub struct ReceptionistSetup {
  factory: ReceptionistFactory,
}

impl ReceptionistSetup {
  /// Creates a setup whose `factory` makes the receptionist of a system.
  ///
  /// The factory runs once per system. The system keeps the
  /// [`ExtensionError`] of a factory that fails, and does not start its local
  /// receptionist in that case. The factory must not ask its system for the
  /// receptionist that it is making.
  pub fn new<F>(factory: F) -> Self
  where
    F: Fn(&ActorSystem<Infallible>) -> Result<Receptionist, ExtensionError> + Send + Sync + 'static,
  {
    Self { factory: Arc::new(factory) }
  }

  pub(super) fn create_receptionist(&self, system: &ActorSystem<Infallible>) -> Result<Receptionist, ExtensionError> {
    (self.factory)(system)
  }
}

impl fmt::Debug for ReceptionistSetup {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ReceptionistSetup").finish_non_exhaustive()
  }
}

impl Setup for ReceptionistSetup {}
