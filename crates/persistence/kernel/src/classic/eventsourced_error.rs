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

//! The failures of a classic persistent actor that uses its operations at the wrong time
//! (`Eventsourced.scala:265,403-515,537-543,582-588`).

use alloc::string::String;
use core::{error::Error, fmt};

/// Why a classic persistent actor cannot start or refuses an operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EventsourcedError {
  /// The actor has no persistence id (`Eventsourced.scala:265`).
  EmptyPersistenceId {
    /// The actor without an id.
    actor: String,
  },
  /// The actor has used every sequence number.
  SequenceNrOverflow,
  /// An event was persisted during the replay (`Eventsourced.scala:405,425,455,473`).
  PersistDuringReplay,
  /// A handler was deferred during the replay (`Eventsourced.scala:496,512`).
  DeferDuringReplay,
  /// A command was stashed while a response of the journal is handled (`Eventsourced.scala:585`).
  StashInPersistCallback,
  /// Messages after the last one of the actor were to be deleted (`Eventsourced.scala:540-543`).
  DeleteBeyondLastSequenceNr {
    /// The last message to delete.
    to_sequence_nr: u64,
    /// The last message of the actor.
    last_sequence_nr: u64,
  },
}

impl fmt::Display for EventsourcedError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::EmptyPersistenceId { actor } => {
        write!(f, "persistenceId cannot be empty for PersistentActor [{actor}]")
      },
      | Self::SequenceNrOverflow => f.write_str("sequence number overflow"),
      | Self::PersistDuringReplay => {
        f.write_str("Cannot persist during replay. Events can be persisted when receiving RecoveryCompleted or later.")
      },
      | Self::DeferDuringReplay => {
        f.write_str("Cannot defer during replay. Events can be deferred when receiving RecoveryCompleted or later.")
      },
      | Self::StashInPersistCallback => f.write_str("Do not call stash inside of persist callback or during recovery."),
      | Self::DeleteBeyondLastSequenceNr { to_sequence_nr, last_sequence_nr } => {
        write!(f, "toSequenceNr [{to_sequence_nr}] must be less than or equal to lastSequenceNr [{last_sequence_nr}]")
      },
    }
  }
}

impl Error for EventsourcedError {}
