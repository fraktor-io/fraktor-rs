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

//! Failure raised when the journal rejects an event.

use alloc::string::String;
use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

/// Raised when the journal rejects an event write (`EventRejectedException.scala`, `Running.scala:855`).
///
/// Unlike [`JournalFailureError`](crate::JournalFailureError), this error is **not** caught by
/// [`EventSourcedEffectorConfig::with_on_persist_failure`](crate::EventSourcedEffectorConfig::with_on_persist_failure)
/// (`EventSourcedBehaviorImpl.scala:253`).
#[derive(Clone, Debug)]
pub struct EventRejectedError {
  persistence_id: String,
  sequence_nr: u64,
  cause: ActorError,
}

impl EventRejectedError {
  /// Creates a rejection error for `persistence_id` at `sequence_nr`.
  #[must_use]
  pub const fn new(persistence_id: String, sequence_nr: u64, cause: ActorError) -> Self {
    Self { persistence_id, sequence_nr, cause }
  }

  /// Returns the persistence identifier of the rejected event.
  #[must_use]
  pub fn persistence_id(&self) -> &str {
    &self.persistence_id
  }

  /// Returns the sequence number of the rejected event.
  #[must_use]
  pub const fn sequence_nr(&self) -> u64 {
    self.sequence_nr
  }

  /// Returns the underlying rejection cause from the journal.
  #[must_use]
  pub const fn cause(&self) -> &ActorError {
    &self.cause
  }
}

impl fmt::Display for EventRejectedError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "Events from sequence number [{}] for persistenceId [{}] were rejected: {}",
      self.sequence_nr, self.persistence_id, self.cause
    )
  }
}

impl Error for EventRejectedError {}
