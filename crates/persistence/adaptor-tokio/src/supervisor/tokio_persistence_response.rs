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

//! Owned `Send + 'static` storage responses returned from supervised Tokio tasks.

use fraktor_persistence_kernel::replay::ReplayResult;
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord},
  journal::{JournalError, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord},
};

/// Storage outcome produced by executing a [`super::TokioPersistenceRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TokioPersistenceResponse {
  /// Outcome of [`super::TokioPersistenceRequest::WriteMessages`].
  WriteMessages(WriteResult),
  /// Outcome of [`super::TokioPersistenceRequest::ReplayMessages`].
  ReplayMessages(ReplayResult),
  /// Outcome of [`super::TokioPersistenceRequest::DeleteMessagesTo`].
  DeleteMessagesTo(Result<(), JournalError>),
  /// Outcome of [`super::TokioPersistenceRequest::ReadHighestSequenceNr`].
  ReadHighestSequenceNr(Result<u64, JournalError>),
  /// Outcome of [`super::TokioPersistenceRequest::LoadSnapshot`].
  LoadSnapshot(Result<Option<SnapshotRecord>, SnapshotError>),
  /// Outcome of [`super::TokioPersistenceRequest::SaveSnapshot`].
  SaveSnapshot(Result<(), SnapshotError>),
  /// Outcome of [`super::TokioPersistenceRequest::DeleteSnapshot`].
  DeleteSnapshot(Result<(), SnapshotError>),
  /// Outcome of [`super::TokioPersistenceRequest::DeleteSnapshots`].
  DeleteSnapshots(Result<(), SnapshotError>),
  /// Outcome of [`super::TokioPersistenceRequest::GetObject`].
  GetObject(Result<(Option<DurableStateRecord>, u64), DurableStateError>),
  /// Outcome of [`super::TokioPersistenceRequest::UpsertObject`].
  UpsertObject(Result<(), DurableStateError>),
  /// Outcome of [`super::TokioPersistenceRequest::DeleteObject`].
  DeleteObject(Result<(), DurableStateError>),
}
