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

//! Preparation of extensions on one actor system before its actors run.

use core::{any::TypeId, fmt};

use fraktor_actor_kernel_domain::extension::PreparationOrder;

use super::{ExtensionError, ExtensionId};
use crate::kernel::actor::{
  actor_system::ActorSystem,
  setup::{ActorSystemSetup, Setup},
};

/// How an extension is prepared on a system that is starting.
type Prepare = fn(&ActorSystem) -> Result<(), ExtensionError>;

/// The extensions an actor system prepares once while it starts.
///
/// A system that knows at creation that it will use an extension selects
/// this setup, as the typed constructors do for the receptionist; a classic
/// system that does not select it keeps its lazy registration. The
/// preparations run on every execution host, in order, after the logging
/// filter and before the configured loggers and the library extensions. Only a
/// user guardian that was given to the system and runs on a dispatcher with
/// threads can ask for an extension while it is created, and it then waits for
/// it. A preparation error terminates the system and fails its creation; a
/// panicking factory unwinds out of the constructor.
///
/// Each extension is prepared at most once, with its first preparation:
/// joining two setups keeps the first preparation of an extension and drops a
/// later one for the same extension.
#[derive(Clone)]
pub struct ExtensionPreparation {
  order: PreparationOrder<TypeId, Prepare>,
}

impl ExtensionPreparation {
  /// Creates a setup that prepares the extension of `E` with `prepare`.
  ///
  /// `prepare` gets the system that is starting, as `createExtension` gets the
  /// `ExtendedActorSystem` in Pekko (`ActorSystem.scala:1233`).
  #[must_use]
  pub fn new<E: ExtensionId>(prepare: fn(&ActorSystem) -> Result<(), ExtensionError>) -> Self {
    Self { order: PreparationOrder::new(TypeId::of::<E>(), prepare) }
  }

  /// Returns the preparations of `self` followed by those of `later`, without
  /// the preparations of `later` for an extension `self` already prepares.
  #[must_use]
  pub fn then(self, later: Self) -> Self {
    Self { order: self.order.then(&later.order) }
  }

  /// Installs these preparations in `setup` ahead of any preparations it
  /// already holds, instead of replacing them as
  /// [`ActorSystemSetup::with_setup`] would.
  #[must_use]
  pub fn prepend_to(self, setup: ActorSystemSetup) -> ActorSystemSetup {
    let order = self.order.prepend_to(setup.get::<Self>().map(|selected| &selected.order));
    setup.with_setup(Self { order })
  }

  pub(crate) fn run(&self, system: &ActorSystem) -> Result<(), ExtensionError> {
    self.order.steps().iter().try_for_each(|(_, prepare)| prepare(system))
  }
}

impl fmt::Debug for ExtensionPreparation {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("ExtensionPreparation").field("extensions", &self.order.steps().len()).finish()
  }
}

impl Setup for ExtensionPreparation {}
