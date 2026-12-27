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

//! Sans-IO event-sourcing persistence kernel and executor-independent future driver (#942).

#![no_std]
#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown
)]

extern crate alloc;

use alloc::vec::Vec;
use core::{
  pin::pin,
  task::{Context, Poll, Waker},
};

use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  journal::{JournalError, JournalPort, JournalWriteBatch, WriteResult},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedSnapshotStore},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry, PortFuture,
};

pub mod adapter;
mod catch_panic;
pub mod classic;
pub mod delivery;
pub mod durable_state;
pub mod extension;
pub mod journal;
pub mod lifecycle;
mod operation_timeout;
mod operation_timeouts;
pub mod permitter;
pub mod replay;
pub mod snapshot;

use replay::{collect_replay, ReplayResult};

pub use operation_timeout::OperationTimeout;
pub use operation_timeouts::OperationTimeouts;

/// Polls a persistence operation on a worker whose producer can progress independently.
///
/// Give each operation a waker and a wait function sharing a latched notification.
/// A wake during polling must remain visible to `wait`. Consume the notification
/// once, coalesce duplicates and recheck after spurious returns. Check shutdown
/// and deadlines even if each poll wakes the worker immediately.
///
/// The worker must hold no external locks while polling, waiting or dropping the operation.
///
/// # Errors
///
/// Returns the host's wait error on shutdown or timeout. Interrupting a pending
/// write does not establish whether the store committed it.
pub fn drive<F: PortFuture, E>(
  operation: F,
  waker: &Waker,
  mut wait: impl FnMut() -> Result<(), E>,
) -> Result<F::Output, E> {
  let mut operation = pin!(operation);
  let mut cx = Context::from_waker(waker);
  loop {
    match operation.as_mut().poll(&mut cx) {
      | Poll::Ready(output) => return Ok(output),
      | Poll::Pending => wait()?,
    }
  }
}

/// Resolves a journal plugin from `registry` by explicit `plugin_id` or the registry default.
///
/// Uses [`ErasedJournal`] solely for `plugin_id` lookup.
///
/// # Errors
///
/// Returns [`JournalError::Unavailable`] if no plugin id is configured or registered.
pub fn resolve_journal<'a, R: PersistencePluginRegistry + ?Sized>(
  registry: &'a R,
  plugin_id: Option<&PersistencePluginId>,
) -> Result<&'a dyn ErasedJournal, JournalError> {
  let resolved = match plugin_id {
    | Some(id) => id.clone(),
    | None => registry
      .default_journal_id()
      .cloned()
      .ok_or_else(|| JournalError::Unavailable("no default journal plugin configured".into()))?,
  };
  registry.journal(&resolved).ok_or_else(|| JournalError::Unavailable("journal plugin not found in registry".into()))
}

/// Resolves a snapshot store plugin from `registry` by explicit `plugin_id` or the registry default.
///
/// Uses [`ErasedSnapshotStore`] solely for `plugin_id` lookup.
///
/// # Errors
///
/// Returns [`SnapshotError::Unavailable`] if no plugin id is configured or registered.
pub fn resolve_snapshot_store<'a, R: PersistencePluginRegistry + ?Sized>(
  registry: &'a R,
  plugin_id: Option<&PersistencePluginId>,
) -> Result<&'a dyn ErasedSnapshotStore, SnapshotError> {
  let resolved = match plugin_id {
    | Some(id) => id.clone(),
    | None => registry
      .default_snapshot_store_id()
      .cloned()
      .ok_or_else(|| SnapshotError::Unavailable("no default snapshot store plugin configured".into()))?,
  };
  registry
    .snapshot_store(&resolved)
    .ok_or_else(|| SnapshotError::Unavailable("snapshot store plugin not found in registry".into()))
}

/// Resolves a durable state store plugin from `registry` by explicit `plugin_id` or the registry default.
///
/// Uses [`ErasedDurableStateStore`] solely for `plugin_id` lookup.
///
/// # Errors
///
/// Returns [`DurableStateError::Unavailable`] if no plugin id is configured or registered.
pub fn resolve_durable_state_store<'a, R: PersistencePluginRegistry + ?Sized>(
  registry: &'a R,
  plugin_id: Option<&PersistencePluginId>,
) -> Result<&'a dyn ErasedDurableStateStore, DurableStateError> {
  let resolved = match plugin_id {
    | Some(id) => id.clone(),
    | None => registry
      .default_durable_state_store_id()
      .cloned()
      .ok_or_else(|| DurableStateError::Unavailable("no default durable state store plugin configured".into()))?,
  };
  registry
    .durable_state_store(&resolved)
    .ok_or_else(|| DurableStateError::Unavailable("durable state store plugin not found in registry".into()))
}

/// Drives a [`DurableStateStorePort::get_object`] GAT future borrowing `store` via `&S`.
///
/// # Errors
///
/// Returns the host wait error on shutdown or timeout.
pub fn dispatch_get_object<S: DurableStateStorePort, E>(
  store: &S,
  persistence_id: &str,
  waker: &Waker,
  wait: impl FnMut() -> Result<(), E>,
) -> Result<Result<(Option<DurableStateRecord>, u64), DurableStateError>, E> {
  drive(store.get_object(persistence_id), waker, wait)
}

/// Drives a [`DurableStateStorePort::upsert_object`] GAT future borrowing `store`.
///
/// # Errors
///
/// Returns the host wait error on shutdown or timeout.
pub fn dispatch_upsert_object<S: DurableStateStorePort, E>(
  store: &S,
  record: DurableStateRecord,
  waker: &Waker,
  wait: impl FnMut() -> Result<(), E>,
) -> Result<Result<(), DurableStateError>, E> {
  drive(store.upsert_object(record), waker, wait)
}

/// Drives a [`DurableStateStorePort::delete_object`] GAT future borrowing `store`.
///
/// # Errors
///
/// Returns the host wait error on shutdown or timeout.
pub fn dispatch_delete_object<S: DurableStateStorePort, E>(
  store: &S,
  persistence_id: &str,
  expected_revision: Option<u64>,
  waker: &Waker,
  wait: impl FnMut() -> Result<(), E>,
) -> Result<Result<(), DurableStateError>, E> {
  drive(store.delete_object(persistence_id, expected_revision), waker, wait)
}

/// Drives a [`JournalPort::write_messages`] GAT future on a synchronous worker.
///
/// # Errors
///
/// Returns the host wait error on shutdown or timeout.
pub fn dispatch_write_messages<J: JournalPort, E>(
  journal: &J,
  batches: Vec<JournalWriteBatch>,
  waker: &Waker,
  wait: impl FnMut() -> Result<(), E>,
) -> Result<WriteResult, E> {
  drive(journal.write_messages(batches), waker, wait)
}

/// Replays one batch of a journal on a synchronous worker and returns its events.
///
/// # Errors
///
/// Returns the host wait error on shutdown or timeout.
pub fn dispatch_replay_messages<J: JournalPort, E>(
  journal: &J,
  persistence_id: &str,
  (from_sequence_nr, to_sequence_nr): (u64, u64),
  max: u64,
  waker: &Waker,
  wait: impl FnMut() -> Result<(), E>,
) -> Result<ReplayResult, E> {
  drive(collect_replay(journal, persistence_id, from_sequence_nr, to_sequence_nr, max), waker, wait)
}

/// Drives a [`JournalPort::read_highest_sequence_nr`] GAT future on a synchronous worker.
///
/// # Errors
///
/// Returns the host wait error on shutdown or timeout.
pub fn dispatch_read_highest<J: JournalPort, E>(
  journal: &J,
  persistence_id: &str,
  from_sequence_nr: u64,
  waker: &Waker,
  wait: impl FnMut() -> Result<(), E>,
) -> Result<Result<u64, JournalError>, E> {
  drive(journal.read_highest_sequence_nr(persistence_id, from_sequence_nr), waker, wait)
}

/// Drives a [`SnapshotStorePort::load_snapshot`] GAT future on a synchronous worker.
///
/// # Errors
///
/// Returns the host wait error on shutdown or timeout.
pub fn dispatch_load_snapshot<S: SnapshotStorePort, E>(
  store: &S,
  persistence_id: &str,
  selection: SnapshotSelection,
  waker: &Waker,
  wait: impl FnMut() -> Result<(), E>,
) -> Result<Result<Option<SnapshotRecord>, SnapshotError>, E> {
  drive(store.load_snapshot(persistence_id, selection), waker, wait)
}
