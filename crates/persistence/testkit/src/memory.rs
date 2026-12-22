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

//! Built-in deterministic in-memory persistence plugins and plugin registry.

mod in_memory_durable_state_store;
mod in_memory_journal;
mod in_memory_plugin_registry;
mod in_memory_snapshot_store;
mod pending_port_future;

pub use in_memory_durable_state_store::InMemoryDurableStateStore;
pub use in_memory_journal::InMemoryJournal;
pub use in_memory_plugin_registry::InMemoryPluginRegistry;
pub use in_memory_snapshot_store::InMemorySnapshotStore;
pub use pending_port_future::PendingPortFuture;
