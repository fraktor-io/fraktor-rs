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

//! Finds the dispatcher that a file store runs its work on.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::{
  actor_system::WeakActorSystem, extension::ExtensionError, scheduler::TaskExecutor,
};

/// Returns the dispatcher of `system` that `id` names, as `context.system.dispatchers.lookup` does
/// in the constructor of a plugin (`LocalSnapshotStore.scala:47`).
pub(crate) fn dispatcher_of(system: &WeakActorSystem, id: &str) -> Result<Arc<dyn TaskExecutor>, ExtensionError> {
  system
    .dispatcher_execution_context(id)
    .map_err(|error| ExtensionError::new("ConfigurationException", error.to_string()))
}
