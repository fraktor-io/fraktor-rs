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

//! Sans-IO non-blocking durable state store plugin SPI.

use crate::{
  durable_state::{DurableStateError, DurableStateRecord},
  PortCompletion,
};

/// Non-blocking durable state store plugin contract supporting optimistic revision CAS and tags.
pub trait DurableStateStorePort: Send + Sync + 'static {
  /// Reads the current durable state and stored revision for `persistence_id`.
  ///
  /// Returns `(Some(record), revision)` when present, `(None, revision)` after deletion at
  /// `revision`, and `(None, 0)` when never stored, matching Pekko `GetObjectResult`.
  fn get_object(
    &self,
    persistence_id: &str,
    completion: PortCompletion<Result<(Option<DurableStateRecord>, u64), DurableStateError>>,
  );

  /// Inserts or updates `record` using optimistic CAS on `record.revision` and stores its `tag`.
  ///
  /// Implementations must reject conflicting revisions with
  /// [`DurableStateError::RevisionConflict`].
  fn upsert_object(&self, record: DurableStateRecord, completion: PortCompletion<Result<(), DurableStateError>>);

  /// Deletes the durable state object for `persistence_id`.
  ///
  /// When `expected_revision` is `Some(rev)`, `rev` is the expected next revision (`stored + 1`).
  /// Deletion succeeds only when `rev` equals the stored revision plus one, returning
  /// [`DurableStateError::RevisionConflict`] otherwise. `None` deletes without a revision check.
  fn delete_object(
    &self,
    persistence_id: &str,
    expected_revision: Option<u64>,
    completion: PortCompletion<Result<(), DurableStateError>>,
  );
}
