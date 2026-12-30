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

//! The key of the registry of durable state stores of an actor system.

use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem,
  extension::{ExtensionError, ExtensionId},
};

use super::DurableStateStoreRegistry;

/// The key under which an actor system keeps its [`DurableStateStoreRegistry`].
///
/// Mirrors the object `DurableStateStoreRegistry` (`DurableStateStoreRegistry.scala:38-55`). An actor
/// uses [`DurableStateStoreRegistry::get`], because it only has a weak handle to its system.
pub struct DurableStateStoreRegistryExtension;

impl ExtensionId for DurableStateStoreRegistryExtension {
  type Ext = DurableStateStoreRegistry;

  fn create_extension(&self, system: &mut ActorSystem) -> Result<DurableStateStoreRegistry, ExtensionError> {
    Ok(DurableStateStoreRegistry::create(&system.downgrade()))
  }
}
