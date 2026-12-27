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

//! The actor that runs a snapshot store plugin, and the messages it takes.

mod failed_save;
mod no_snapshot_store;
mod pending_cleanup_guards;
#[doc(hidden)]
pub mod protocol;
mod snapshot_store;
mod snapshot_store_settings;

pub use no_snapshot_store::NoSnapshotStore;
pub(crate) use pending_cleanup_guards::PendingCleanupGuards;
pub use snapshot_store::SnapshotStore;
pub use snapshot_store_settings::SnapshotStoreSettings;
