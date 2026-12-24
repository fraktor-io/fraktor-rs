// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Failure raised when journal recovery or event persistence fails.

use alloc::{format, string::String};
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

/// Raised when snapshot/event recovery fails or a journal write fails (`JournalFailureException.scala`).
///
/// Caught by [`EventSourcedEffectorConfig::with_on_persist_failure`](crate::EventSourcedEffectorConfig::with_on_persist_failure),
/// which restarts the aggregate with backoff while preserving stashed commands
/// (`EventSourcedBehaviorImpl.scala:145-146,253`).
#[derive(Clone, Debug)]
pub struct JournalFailureError {
  message: String,
  cause: ActorError,
}

impl JournalFailureError {
  /// Creates a failure describing a failed snapshot or event recovery.
  #[must_use]
  pub fn recovery(persistence_id: &str, sequence_nr: u64, cause: ActorError) -> Self {
    let message = format!(
      "Exception during recovery. Last known sequence number [{sequence_nr}]. PersistenceId [{persistence_id}], due \
       to: {cause}"
    );
    Self { message, cause }
  }

  /// Creates a failure describing a failed snapshot recovery.
  #[must_use]
  pub fn snapshot_recovery(persistence_id: &str, cause: ActorError) -> Self {
    let message = format!("Exception during recovery from snapshot. PersistenceId [{persistence_id}]. {cause}");
    Self { message, cause }
  }

  /// Creates a failure describing a failed journal write.
  #[must_use]
  pub fn persist(persistence_id: &str, sequence_nr: u64, cause: ActorError) -> Self {
    let message = format!(
      "Failed to persist event with sequence number [{sequence_nr}] for persistenceId [{persistence_id}]: {cause}"
    );
    Self { message, cause }
  }

  /// Returns the formatted failure description.
  #[must_use]
  pub fn message(&self) -> &str {
    &self.message
  }

  /// Returns the underlying cause reported by the journal, snapshot store, or handler.
  #[must_use]
  pub const fn cause(&self) -> &ActorError {
    &self.cause
  }
}

impl fmt::Display for JournalFailureError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for JournalFailureError {}
