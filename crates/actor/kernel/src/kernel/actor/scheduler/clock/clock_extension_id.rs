// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The id of the clock of an actor system.

use crate::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId},
};

use super::ClockExtension;

/// The id under which an actor system keeps its [`ClockExtension`].
///
/// Mirrors the object `org.apache.pekko.util.Clock` (`Clock.scala:36-50`).
pub struct ClockExtensionId;

impl ExtensionId for ClockExtensionId {
  type Ext = ClockExtension;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<ClockExtension, ExtensionError> {
    ClockExtension::create(&system.downgrade())
  }
}
