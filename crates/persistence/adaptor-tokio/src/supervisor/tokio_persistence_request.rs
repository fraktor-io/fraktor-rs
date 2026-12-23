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

//! Owned `Send + 'static` persistence requests executed inside supervised Tokio tasks.

use std::time::Duration;

use fraktor_persistence_kernel::{lifecycle::PersistenceCommand, OperationTimeouts};
use fraktor_persistence_port::{
  durable_state::DurableStateRecord,
  journal::JournalWriteBatch,
  snapshot::{SnapshotRecord, SnapshotSelection},
  PersistencePluginId,
};

/// Owned persistence operation moved into a spawned `Send + 'static` Tokio worker task.
///
/// Borrowed views such as `&str` and [`fraktor_persistence_port::journal::ReplayRead`] are
/// constructed inside the spawned task while it holds the registry lock.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TokioPersistenceRequest {
  /// Persists atomic write batches through a journal plugin.
  WriteMessages {
    /// Explicit journal plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Ordered atomic write batches.
    batches: Vec<JournalWriteBatch>,
  },
  /// Reads one bounded raw replay page through a journal plugin.
  ReplayMessages {
    /// Explicit journal plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Owning persistence identifier.
    persistence_id: String,
    /// Active recovery session identifier.
    session_id: u64,
    /// Logical replay batch identifier.
    batch_id: u64,
    /// Inclusive lower sequence bound.
    from_sequence_nr: u64,
    /// Inclusive upper sequence bound.
    to_sequence_nr: u64,
    /// Stable raw row offset within the fixed range.
    raw_offset: u64,
    /// Maximum number of raw records to return in this page.
    max: u64,
  },
  /// Deletes persisted journal records up to and including `to_sequence_nr`.
  DeleteMessagesTo {
    /// Explicit journal plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Owning persistence identifier.
    persistence_id: String,
    /// Inclusive upper sequence number to delete.
    to_sequence_nr: u64,
  },
  /// Reads the highest persisted sequence number for `persistence_id`.
  ReadHighestSequenceNr {
    /// Explicit journal plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Owning persistence identifier.
    persistence_id: String,
    /// Advisory lower-bound search hint.
    from_sequence_nr: u64,
  },
  /// Loads the newest snapshot matching `selection`.
  LoadSnapshot {
    /// Explicit snapshot store plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Owning persistence identifier.
    persistence_id: String,
    /// Inclusive snapshot selection criteria.
    selection: SnapshotSelection,
  },
  /// Saves an owned snapshot record.
  SaveSnapshot {
    /// Explicit snapshot store plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Snapshot record to persist.
    snapshot: SnapshotRecord,
  },
  /// Deletes a single snapshot matching sequence number and optional timestamp.
  DeleteSnapshot {
    /// Explicit snapshot store plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Owning persistence identifier.
    persistence_id: String,
    /// Sequence number of the snapshot to delete.
    sequence_nr: u64,
    /// Optional exact timestamp filter in milliseconds.
    timestamp_millis: Option<u64>,
  },
  /// Deletes all snapshots matching `selection`.
  DeleteSnapshots {
    /// Explicit snapshot store plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Owning persistence identifier.
    persistence_id: String,
    /// Inclusive bounds of snapshots to delete.
    selection: SnapshotSelection,
  },
  /// Reads the current durable state object and stored revision.
  GetObject {
    /// Explicit durable state store plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Owning persistence identifier.
    persistence_id: String,
  },
  /// Upserts a durable state object with optimistic revision checking.
  UpsertObject {
    /// Explicit durable state store plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Record to store.
    record: DurableStateRecord,
  },
  /// Deletes a durable state object with an optional revision check.
  DeleteObject {
    /// Explicit durable state store plugin identifier, or `None` for the registry default.
    plugin_id: Option<PersistencePluginId>,
    /// Owning persistence identifier.
    persistence_id: String,
    /// Expected next revision, or `None` for an unchecked delete.
    expected_revision: Option<u64>,
  },
}

impl TokioPersistenceRequest {
  /// The limit of the call itself, which starts when the plugin receives it.
  ///
  /// In Pekko the journal and the snapshot store have this limit, but not for a replay.
  pub(super) const fn call_limit(&self, timeouts: &OperationTimeouts) -> Option<Duration> {
    match self {
      | Self::WriteMessages { .. } | Self::DeleteMessagesTo { .. } | Self::ReadHighestSequenceNr { .. } => {
        timeouts.journal.limit()
      },
      | Self::LoadSnapshot { .. }
      | Self::SaveSnapshot { .. }
      | Self::DeleteSnapshot { .. }
      | Self::DeleteSnapshots { .. } => timeouts.snapshot.limit(),
      | Self::UpsertObject { .. } | Self::DeleteObject { .. } => timeouts.state_write.limit(),
      | Self::ReplayMessages { .. } | Self::GetObject { .. } => None,
    }
  }

  /// The limit of the recovery step that makes this request. It starts with the request, so the time behind other
  /// calls also counts.
  ///
  /// In Pekko the recovering actor has this limit.
  pub(super) const fn recovery_limit(&self, timeouts: &OperationTimeouts) -> Option<Duration> {
    match self {
      | Self::LoadSnapshot { .. } | Self::ReadHighestSequenceNr { .. } | Self::ReplayMessages { .. } => {
        timeouts.replay.limit()
      },
      | Self::GetObject { .. } => timeouts.state_recovery.limit(),
      | _ => None,
    }
  }

  /// Converts a storage [`PersistenceCommand`] into an owned [`TokioPersistenceRequest`].
  ///
  /// Returns `None` for actor-lifecycle commands (`ScheduleBackoff`, `StopActor`) that do not
  /// invoke a storage plugin.
  #[must_use]
  pub fn from_command(
    command: PersistenceCommand,
    journal_plugin_id: Option<PersistencePluginId>,
    snapshot_plugin_id: Option<PersistencePluginId>,
  ) -> Option<Self> {
    match command {
      | PersistenceCommand::LoadSnapshot { persistence_id, selection, .. } => {
        Some(Self::LoadSnapshot { plugin_id: snapshot_plugin_id, persistence_id, selection })
      },
      | PersistenceCommand::ReadHighestSequenceNr { persistence_id, from_sequence_nr, .. } => {
        Some(Self::ReadHighestSequenceNr { plugin_id: journal_plugin_id, persistence_id, from_sequence_nr })
      },
      | PersistenceCommand::ReplayPage {
        session_id,
        batch_id,
        persistence_id,
        from_sequence_nr,
        to_sequence_nr,
        raw_offset,
        max,
      } => Some(Self::ReplayMessages {
        plugin_id: journal_plugin_id,
        persistence_id,
        session_id,
        batch_id,
        from_sequence_nr,
        to_sequence_nr,
        raw_offset,
        max,
      }),
      | PersistenceCommand::WriteBatch { batches, .. } => {
        Some(Self::WriteMessages { plugin_id: journal_plugin_id, batches })
      },
      | PersistenceCommand::SaveSnapshot { record, .. } => {
        Some(Self::SaveSnapshot { plugin_id: snapshot_plugin_id, snapshot: record })
      },
      | PersistenceCommand::DeleteSnapshots { persistence_id, selection, .. } => {
        Some(Self::DeleteSnapshots { plugin_id: snapshot_plugin_id, persistence_id, selection })
      },
      | PersistenceCommand::DeleteMessages { persistence_id, to_sequence_nr, .. } => {
        Some(Self::DeleteMessagesTo { plugin_id: journal_plugin_id, persistence_id, to_sequence_nr })
      },
      | PersistenceCommand::ScheduleBackoff { .. } | PersistenceCommand::StopActor => None,
    }
  }
}
