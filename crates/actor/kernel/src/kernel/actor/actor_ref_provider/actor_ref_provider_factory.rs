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

//! What makes the provider of a system that starts.

use crate::kernel::actor::actor_ref_provider::{ActorRefProvider, LocalActorRefProvider};
use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::sync::Arc;

/// Makes the [`ActorRefProvider`] of each system that selects it.
///
/// Pekko loads the class a
/// [`ProviderSelection`](crate::kernel::actor::ProviderSelection) names and calls
/// its constructor (`ActorSystem.scala:998-1006`). Rust loads no class by name,
/// so a [`BootstrapSetup`](crate::kernel::actor::setup::BootstrapSetup) takes the
/// factory as a value. A closure of the same form is a factory.
pub trait ActorRefProviderFactory: Send + Sync {
  /// Makes the provider of the system whose actors `local` creates.
  ///
  /// The system has its scheduler and no actor yet. `local` answers its
  /// addresses here, and resolves paths once the system is built, as Pekko's
  /// providers do after `init` (`ActorRefProvider.scala:86-91`).
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when the provider cannot be made. The start
  /// of the system then stops the scheduler and fails with that error
  /// (`ActorSystem.scala:1007-1011`).
  fn create(&self, local: LocalActorRefProvider) -> Result<Arc<dyn ActorRefProvider>, ConfigurationError>;
}

impl<F> ActorRefProviderFactory for F
where
  F: Fn(LocalActorRefProvider) -> Result<Arc<dyn ActorRefProvider>, ConfigurationError> + Send + Sync,
{
  fn create(&self, local: LocalActorRefProvider) -> Result<Arc<dyn ActorRefProvider>, ConfigurationError> {
    self(local)
  }
}
