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

//! Failure of the store behind a state-sourced aggregate.

use alloc::{
  format,
  string::{String, ToString},
};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

/// Raised when the state cannot be loaded or a write fails (`DurableStateStoreException.scala:27-31`).
///
/// [`StateSourcedEffectorConfig::with_on_persist_failure`](super::StateSourcedEffectorConfig::with_on_persist_failure)
/// restarts the aggregate after this error, and commands that wait stay in the stash.
#[derive(Clone, Debug)]
pub struct DurableStateStoreError {
  message: String,
  persistence_id: String,
  revision: Option<u64>,
  is_revision_conflict: bool,
  cause: ActorError,
}

impl DurableStateStoreError {
  /// Creates the failure of a recovery (`Recovering.scala:138-140`).
  #[must_use]
  pub fn recovery(persistence_id: &str, cause: ActorError) -> Self {
    Self {
      message: format!("Exception during recovery. PersistenceId [{persistence_id}]. {cause}"),
      persistence_id: persistence_id.to_string(),
      revision: None,
      is_revision_conflict: false,
      cause,
    }
  }

  /// Creates the failure of a write that named `revision`.
  #[must_use]
  pub fn persist(persistence_id: &str, revision: u64, is_revision_conflict: bool, cause: ActorError) -> Self {
    Self {
      message: format!(
        "Failed to persist state with sequence number [{revision}] for persistenceId [{persistence_id}]"
      ),
      persistence_id: persistence_id.to_string(),
      revision: Some(revision),
      is_revision_conflict,
      cause,
    }
  }

  /// Returns the description of the failure.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }

  /// Returns the persistence ID of the aggregate.
  #[must_use]
  pub fn persistence_id(&self) -> &str {
    &self.persistence_id
  }

  /// Returns the revision that the failed write named, or `None` for a failed recovery.
  #[must_use]
  pub const fn revision(&self) -> Option<u64> {
    self.revision
  }

  /// Returns whether the store held another revision than the write expected, so that another writer
  /// was faster.
  #[must_use]
  pub const fn is_revision_conflict(&self) -> bool {
    self.is_revision_conflict
  }

  /// Returns what the store reported.
  #[must_use]
  pub const fn cause(&self) -> &ActorError {
    &self.cause
  }
}

impl fmt::Display for DurableStateStoreError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for DurableStateStoreError {}
