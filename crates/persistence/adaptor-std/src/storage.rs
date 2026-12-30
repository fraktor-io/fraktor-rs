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

//! Crash-safe file-based persistence plugins backed by atomic writes and fsync.

mod atomic_io;
mod change_index;
mod event_index;
mod event_queries;
mod file_durable_state_store;
mod file_journal;
mod file_read_journal;
mod lent_store;
mod local_snapshot_store;
#[cfg(test)]
mod mbt_support_test;
mod snapshot_load_failure;
mod tag_index;

pub use file_durable_state_store::FileDurableStateStore;
pub use file_journal::FileJournal;
pub use file_read_journal::FileReadJournal;
pub use local_snapshot_store::LocalSnapshotStore;
pub use snapshot_load_failure::SnapshotLoadFailure;
