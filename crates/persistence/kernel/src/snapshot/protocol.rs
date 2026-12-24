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

//! The messages exchanged between a persistent actor and a [`super::SnapshotStore`]
//! (`SnapshotProtocol.scala`).

mod delete_snapshot;
mod delete_snapshot_failure;
mod delete_snapshot_success;
mod delete_snapshots;
mod delete_snapshots_response;
mod load_snapshot;
mod load_snapshot_failed;
mod load_snapshot_result;
mod save_snapshot;
mod save_snapshot_failure;
mod save_snapshot_success;
mod selected_snapshot;
mod snapshot_metadata;

pub use delete_snapshot::DeleteSnapshot;
pub use delete_snapshot_failure::DeleteSnapshotFailure;
pub use delete_snapshot_success::DeleteSnapshotSuccess;
pub use delete_snapshots::DeleteSnapshots;
pub use delete_snapshots_response::DeleteSnapshotsResponse;
pub use load_snapshot::LoadSnapshot;
pub use load_snapshot_failed::LoadSnapshotFailed;
pub use load_snapshot_result::LoadSnapshotResult;
pub use save_snapshot::SaveSnapshot;
pub use save_snapshot_failure::SaveSnapshotFailure;
pub use save_snapshot_success::SaveSnapshotSuccess;
pub use selected_snapshot::SelectedSnapshot;
pub use snapshot_metadata::SnapshotMetadata;
