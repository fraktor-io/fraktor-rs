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

//! Dynamic dispatch for plugins selected by identifier.

mod erased_durable_state_store;
mod erased_journal;
mod erased_read_journal;
mod erased_snapshot_store;
mod registry_future;

pub use erased_durable_state_store::ErasedDurableStateStore;
pub use erased_journal::ErasedJournal;
pub use erased_read_journal::ErasedReadJournal;
pub use erased_snapshot_store::ErasedSnapshotStore;
pub use registry_future::RegistryFuture;
