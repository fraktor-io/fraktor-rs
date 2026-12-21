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

//! Optimistic-CAS durable state coordinator delegating revision predicates to `fraktor-persistence-domain`.

use alloc::string::String;
use core::task::Waker;

use fraktor_persistence_domain::DurableStateRevision;
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  PersistencePluginId, PersistencePluginRegistry,
};

use crate::{drive, resolve_durable_state_store};

use super::{DurableStateChange, DurableStateOutcome};

#[derive(Clone, Debug)]
enum PendingWriteKind {
  Upsert { next_revision: DurableStateRevision, record: DurableStateRecord },
  CheckedDelete { next_revision: DurableStateRevision, tag: String, timestamp_millis: u64 },
  UncheckedDelete { tag: String, timestamp_millis: u64 },
}

#[derive(Clone, Copy, Debug)]
struct PendingGet {
  incarnation: u64,
  request_id: u64,
}

#[derive(Clone, Debug)]
struct PendingWrite {
  incarnation: u64,
  request_id: u64,
  kind: PendingWriteKind,
}

/// Coordinates durable-state reads, optimistic revision CAS upserts/deletions,
/// tagged change emission, incarnation fencing, and timeout settlement.
pub struct DurableStateCoordinator {
  persistence_id: String,
  incarnation: u64,
  next_request_id: u64,
  revision: DurableStateRevision,
  stored: Option<DurableStateRecord>,
  pending_get: Option<PendingGet>,
  pending_write: Option<PendingWrite>,
  settlement_required: bool,
}

impl DurableStateCoordinator {
  /// Creates a new coordinator for `persistence_id` at missing state `(None, 0)`.
  #[must_use]
  pub fn new(persistence_id: String) -> Self {
    Self {
      persistence_id,
      incarnation: 1,
      next_request_id: 1,
      revision: DurableStateRevision::ZERO,
      stored: None,
      pending_get: None,
      pending_write: None,
      settlement_required: false,
    }
  }

  /// Returns the owning persistence identifier.
  #[must_use]
  pub fn persistence_id(&self) -> &str {
    &self.persistence_id
  }

  /// Returns the active incarnation identifier used to fence late replies.
  #[must_use]
  pub const fn incarnation(&self) -> u64 {
    self.incarnation
  }

  /// Returns the last known revision (`0` when never stored).
  #[must_use]
  pub const fn revision(&self) -> u64 {
    self.revision.value()
  }

  /// Returns the next required revision, or `None` at `u64::MAX`.
  #[must_use]
  pub const fn next_revision(&self) -> Option<u64> {
    match self.revision.next() {
      | Some(next) => Some(next.value()),
      | None => None,
    }
  }

  /// Returns `(None, 0)` for missing state, `(None, revision)` after deletion,
  /// and `(Some(record), revision)` when present.
  #[must_use]
  pub fn current_state(&self) -> (Option<&DurableStateRecord>, u64) {
    (self.stored.as_ref(), self.revision.value())
  }

  /// Returns `true` when an uncertain timeout or interrupted write requires a
  /// reconciling read before another write may start.
  #[must_use]
  pub const fn is_settlement_required(&self) -> bool {
    self.settlement_required
  }

  /// Returns `true` when an upsert or delete is currently awaiting completion.
  #[must_use]
  pub const fn has_pending_write(&self) -> bool {
    self.pending_write.is_some()
  }

  /// Advances to a new incarnation so any late reply from the previous incarnation is ignored.
  ///
  /// If a write was in flight when the incarnation changed, settlement via a read is required
  /// before any new write may proceed.
  pub fn begin_new_incarnation(&mut self) -> u64 {
    self.incarnation = self.incarnation.saturating_add(1);
    self.pending_get = None;
    if self.pending_write.take().is_some() {
      self.settlement_required = true;
    }
    self.incarnation
  }

  /// Allocates `(incarnation, request_id)` for a `get_object` call and records it as the active
  /// pending read, superseding any earlier read.
  #[must_use]
  pub fn begin_get(&mut self) -> (u64, u64) {
    let request_id = self.alloc_request_id();
    self.pending_get = Some(PendingGet { incarnation: self.incarnation, request_id });
    (self.incarnation, request_id)
  }

  /// Applies the result of a `get_object` call, settling any prior uncertain write when it
  /// belongs to the current incarnation and matches the active pending read.
  ///
  /// Late or superseded read completions (from an older incarnation, an earlier read, a read
  /// superseded by a write/delete, or a mismatched/duplicate `request_id`) are ignored without
  /// mutating state or clearing `settlement_required`.
  pub fn on_get_result(
    &mut self,
    incarnation: u64,
    request_id: u64,
    result: Result<(Option<DurableStateRecord>, u64), DurableStateError>,
  ) -> DurableStateOutcome {
    let matches_active = incarnation == self.incarnation
      && matches!(
        self.pending_get,
        Some(PendingGet { incarnation: pending_inc, request_id: pending_req })
          if pending_inc == incarnation && pending_req == request_id
      );
    if !matches_active {
      return DurableStateOutcome::StaleResultIgnored { incarnation, request_id };
    }
    self.pending_get = None;
    match result {
      | Ok((record, rev)) => {
        self.stored = record.clone();
        self.revision = DurableStateRevision::new(rev);
        if self.pending_write.is_none() {
          self.settlement_required = false;
        }
        DurableStateOutcome::Loaded { record, revision: rev }
      },
      | Err(err) => DurableStateOutcome::StoreFailed(err),
    }
  }

  /// Validates optimistic revision CAS for an upsert and registers the pending write.
  ///
  /// # Errors
  ///
  /// Returns [`DurableStateError::RevisionConflict`] when `record.revision` does not equal
  /// `revision + 1`, [`DurableStateError::Rejected`] on a `persistence_id` mismatch, or
  /// [`DurableStateError::Unavailable`] when a write is already in flight or awaiting settlement.
  pub fn prepare_upsert(
    &mut self,
    record: DurableStateRecord,
  ) -> Result<(u64, u64, DurableStateRecord), DurableStateError> {
    if record.persistence_id != self.persistence_id {
      return Err(DurableStateError::Rejected("durable state persistence_id mismatch".into()));
    }
    self.ensure_writable()?;
    let proposed = DurableStateRevision::new(record.revision);
    if !self.revision.accepts(proposed) {
      let expected = self.revision.next().map_or(u64::MAX, DurableStateRevision::value);
      return Err(DurableStateError::RevisionConflict { expected, actual: record.revision });
    }
    let request_id = self.alloc_request_id();
    self.pending_get = None;
    self.pending_write = Some(PendingWrite {
      incarnation: self.incarnation,
      request_id,
      kind: PendingWriteKind::Upsert { next_revision: proposed, record: record.clone() },
    });
    Ok((self.incarnation, request_id, record))
  }

  /// Validates an optional revision check for a deletion and registers the pending write.
  ///
  /// When `expected_revision` is `Some(rev)`, `rev` must equal `revision + 1` and the write
  /// completes via [`Self::on_write_result`]. When `expected_revision` is `None`, the store
  /// deletes without a CAS check and may advance from a newer revision written by another
  /// coordinator; after the store accepts the delete, reconcile the stored tombstone via
  /// `get_object` and complete with [`Self::on_unchecked_delete_reconciled`] (or use
  /// [`Self::execute_delete`] / [`Self::execute_delete_via_registry`]).
  ///
  /// # Errors
  ///
  /// Returns [`DurableStateError::RevisionConflict`] on a checked revision mismatch,
  /// [`DurableStateError::Rejected`] if `u64::MAX` would overflow, or
  /// [`DurableStateError::Unavailable`] when a write is in flight or awaiting settlement.
  pub fn prepare_delete(
    &mut self,
    expected_revision: Option<u64>,
  ) -> Result<(u64, u64, Option<u64>), DurableStateError> {
    self.ensure_writable()?;
    let (tag, timestamp_millis) =
      self.stored.as_ref().map_or_else(|| (String::new(), 0), |record| (record.tag.clone(), record.timestamp_millis));
    let kind = match expected_revision {
      | Some(rev) => {
        let proposed = DurableStateRevision::new(rev);
        if !self.revision.accepts(proposed) {
          let expected = self.revision.next().map_or(u64::MAX, DurableStateRevision::value);
          return Err(DurableStateError::RevisionConflict { expected, actual: rev });
        }
        PendingWriteKind::CheckedDelete { next_revision: proposed, tag, timestamp_millis }
      },
      | None => {
        if self.revision.next().is_none() {
          return Err(DurableStateError::Rejected("durable state revision exhausted".into()));
        }
        PendingWriteKind::UncheckedDelete { tag, timestamp_millis }
      },
    };
    let request_id = self.alloc_request_id();
    self.pending_get = None;
    self.pending_write = Some(PendingWrite { incarnation: self.incarnation, request_id, kind });
    Ok((self.incarnation, request_id, expected_revision))
  }

  /// Completes a pending upsert or checked delete for `(incarnation, request_id)`, or handles
  /// a store error for any pending write.
  ///
  /// Late replies from older incarnations or superseded requests are ignored without mutating
  /// state. Revision conflicts leave the revision unchanged and emit no change. Completing an
  /// unchecked delete with `Ok(())` without reconciling the stored tombstone revision sets
  /// `settlement_required` instead of predicting a revision from stale local state; use
  /// [`Self::on_unchecked_delete_reconciled`] with the reconciling `get_object` result.
  pub fn on_write_result(
    &mut self,
    incarnation: u64,
    request_id: u64,
    result: Result<(), DurableStateError>,
  ) -> DurableStateOutcome {
    let matches_active = incarnation == self.incarnation
      && matches!(
        self.pending_write,
        Some(ref pending) if pending.incarnation == incarnation && pending.request_id == request_id
      );
    if !matches_active {
      return DurableStateOutcome::StaleResultIgnored { incarnation, request_id };
    }
    let Some(pending) = self.pending_write.take() else {
      return DurableStateOutcome::StaleResultIgnored { incarnation, request_id };
    };
    self.pending_get = None;
    match result {
      | Ok(()) => match pending.kind {
        | PendingWriteKind::Upsert { next_revision, record } => {
          self.revision = next_revision;
          let rev = next_revision.value();
          let change = DurableStateChange::from_upsert(&record);
          self.stored = Some(record);
          DurableStateOutcome::Upserted { revision: rev, change }
        },
        | PendingWriteKind::CheckedDelete { next_revision, tag, timestamp_millis } => {
          self.revision = next_revision;
          let rev = next_revision.value();
          let change = DurableStateChange::for_delete(self.persistence_id.clone(), rev, tag, timestamp_millis);
          self.stored = None;
          DurableStateOutcome::Deleted { revision: rev, change }
        },
        | PendingWriteKind::UncheckedDelete { .. } => {
          self.settlement_required = true;
          DurableStateOutcome::StoreFailed(DurableStateError::Unavailable(
            "unchecked delete requires reconciling read to settle revision".into(),
          ))
        },
      },
      | Err(DurableStateError::RevisionConflict { expected, actual }) => {
        DurableStateOutcome::RevisionConflict { expected, actual }
      },
      | Err(err) => {
        if matches!(err, DurableStateError::IoFailure(_) | DurableStateError::Unavailable(_)) {
          self.settlement_required = true;
        }
        DurableStateOutcome::StoreFailed(err)
      },
    }
  }

  /// Completes a pending unchecked delete using the result of a reconciling `get_object` read.
  ///
  /// When the store reports a deletion tombstone `(None, actual_rev)`, advances the local
  /// revision to `actual_rev` and emits [`DurableStateOutcome::Deleted`] with that actual
  /// revision. If another writer overwrote the tombstone before reconciliation or the read
  /// failed, requires settlement via a subsequent read instead of guessing a revision.
  pub fn on_unchecked_delete_reconciled(
    &mut self,
    incarnation: u64,
    request_id: u64,
    result: Result<(Option<DurableStateRecord>, u64), DurableStateError>,
  ) -> DurableStateOutcome {
    let matches_active = incarnation == self.incarnation
      && matches!(
        self.pending_write,
        Some(PendingWrite {
          incarnation: pending_inc,
          request_id: pending_req,
          kind: PendingWriteKind::UncheckedDelete { .. },
        }) if pending_inc == incarnation && pending_req == request_id
      );
    if !matches_active {
      return DurableStateOutcome::StaleResultIgnored { incarnation, request_id };
    }
    let Some(PendingWrite { kind: PendingWriteKind::UncheckedDelete { tag, timestamp_millis }, .. }) =
      self.pending_write.take()
    else {
      return DurableStateOutcome::StaleResultIgnored { incarnation, request_id };
    };
    self.pending_get = None;
    match result {
      | Ok((None, actual_rev)) => {
        self.revision = DurableStateRevision::new(actual_rev);
        self.stored = None;
        let change = DurableStateChange::for_delete(self.persistence_id.clone(), actual_rev, tag, timestamp_millis);
        DurableStateOutcome::Deleted { revision: actual_rev, change }
      },
      | Ok((Some(_), _)) => {
        self.settlement_required = true;
        DurableStateOutcome::StoreFailed(DurableStateError::Unavailable(
          "unchecked delete tombstone superseded before reconciliation".into(),
        ))
      },
      | Err(err) => {
        self.settlement_required = true;
        DurableStateOutcome::StoreFailed(err)
      },
    }
  }

  /// Records that a pending write timed out before settlement.
  ///
  /// Does not advance the revision or emit a change, and blocks subsequent writes until a
  /// reconciling read settles the stored revision.
  pub fn on_write_timeout(&mut self, incarnation: u64, request_id: u64) -> DurableStateOutcome {
    let matches_active = incarnation == self.incarnation
      && matches!(
        self.pending_write,
        Some(ref pending) if pending.incarnation == incarnation && pending.request_id == request_id
      );
    if !matches_active {
      return DurableStateOutcome::StaleResultIgnored { incarnation, request_id };
    }
    self.pending_write = None;
    self.pending_get = None;
    self.settlement_required = true;
    DurableStateOutcome::UncertainTimeout { incarnation, request_id }
  }

  /// Executes a direct [`DurableStateStorePort::get_object`] call borrowing `store` via `&S`.
  pub fn execute_get<S: DurableStateStorePort, E>(
    &mut self,
    store: &S,
    waker: &Waker,
    wait: impl FnMut() -> Result<(), E>,
  ) -> DurableStateOutcome {
    let (incarnation, request_id) = self.begin_get();
    match drive(store.get_object(&self.persistence_id), waker, wait) {
      | Ok(result) => self.on_get_result(incarnation, request_id, result),
      | Err(_) => {
        self.pending_get = None;
        DurableStateOutcome::StoreFailed(DurableStateError::Unavailable("get_object wait interrupted".into()))
      },
    }
  }

  /// Executes a `get_object` call through [`PersistencePluginRegistry`] using `ErasedDurableStateStore`.
  pub fn execute_get_via_registry<R: PersistencePluginRegistry + ?Sized, E>(
    &mut self,
    registry: &mut R,
    plugin_id: Option<&PersistencePluginId>,
    waker: &Waker,
    wait: impl FnMut() -> Result<(), E>,
  ) -> DurableStateOutcome {
    let (incarnation, request_id) = self.begin_get();
    let store = match resolve_durable_state_store(registry, plugin_id) {
      | Ok(store) => store,
      | Err(err) => {
        self.pending_get = None;
        return DurableStateOutcome::StoreFailed(err);
      },
    };
    match drive(store.get_object_erased(&self.persistence_id), waker, wait) {
      | Ok(result) => self.on_get_result(incarnation, request_id, result),
      | Err(_) => {
        self.pending_get = None;
        DurableStateOutcome::StoreFailed(DurableStateError::Unavailable("get_object wait interrupted".into()))
      },
    }
  }

  /// Executes a direct [`DurableStateStorePort::upsert_object`] call borrowing `store` via `&mut S`.
  pub fn execute_upsert<S: DurableStateStorePort, E>(
    &mut self,
    store: &mut S,
    record: DurableStateRecord,
    waker: &Waker,
    wait: impl FnMut() -> Result<(), E>,
  ) -> DurableStateOutcome {
    let (incarnation, request_id, prepared) = match self.prepare_upsert(record) {
      | Ok(tuple) => tuple,
      | Err(err) => return Self::outcome_from_prepare_error(err),
    };
    let driven = drive(store.upsert_object(prepared), waker, wait);
    self.finish_driven_write(incarnation, request_id, driven)
  }

  /// Executes an `upsert_object` call through [`PersistencePluginRegistry`] using `ErasedDurableStateStore`.
  pub fn execute_upsert_via_registry<R: PersistencePluginRegistry + ?Sized, E>(
    &mut self,
    registry: &mut R,
    plugin_id: Option<&PersistencePluginId>,
    record: DurableStateRecord,
    waker: &Waker,
    wait: impl FnMut() -> Result<(), E>,
  ) -> DurableStateOutcome {
    let (incarnation, request_id, prepared) = match self.prepare_upsert(record) {
      | Ok(tuple) => tuple,
      | Err(err) => return Self::outcome_from_prepare_error(err),
    };
    let store = match resolve_durable_state_store(registry, plugin_id) {
      | Ok(store) => store,
      | Err(err) => {
        self.pending_write = None;
        return DurableStateOutcome::StoreFailed(err);
      },
    };
    let driven = drive(store.upsert_object_erased(prepared), waker, wait);
    self.finish_driven_write(incarnation, request_id, driven)
  }

  /// Executes a direct [`DurableStateStorePort::delete_object`] call borrowing `store` via `&mut S`.
  ///
  /// When `expected_revision` is `None`, reconciles the actual tombstone revision via
  /// [`DurableStateStorePort::get_object`] before reporting [`DurableStateOutcome::Deleted`].
  pub fn execute_delete<S: DurableStateStorePort, E>(
    &mut self,
    store: &mut S,
    expected_revision: Option<u64>,
    waker: &Waker,
    wait: impl FnMut() -> Result<(), E>,
  ) -> DurableStateOutcome {
    let mut wait = wait;
    let (incarnation, request_id, checked) = match self.prepare_delete(expected_revision) {
      | Ok(tuple) => tuple,
      | Err(err) => return Self::outcome_from_prepare_error(err),
    };
    let driven = drive(store.delete_object(&self.persistence_id, checked), waker, &mut wait);
    match driven {
      | Ok(Ok(())) if checked.is_none() => match drive(store.get_object(&self.persistence_id), waker, &mut wait) {
        | Ok(reconciled) => self.on_unchecked_delete_reconciled(incarnation, request_id, reconciled),
        | Err(_) => self.on_write_timeout(incarnation, request_id),
      },
      | other => self.finish_driven_write(incarnation, request_id, other),
    }
  }

  /// Executes a `delete_object` call through [`PersistencePluginRegistry`] using `ErasedDurableStateStore`.
  ///
  /// When `expected_revision` is `None`, reconciles the actual tombstone revision via
  /// [`ErasedDurableStateStore::get_object_erased`] before reporting [`DurableStateOutcome::Deleted`].
  pub fn execute_delete_via_registry<R: PersistencePluginRegistry + ?Sized, E>(
    &mut self,
    registry: &mut R,
    plugin_id: Option<&PersistencePluginId>,
    expected_revision: Option<u64>,
    waker: &Waker,
    wait: impl FnMut() -> Result<(), E>,
  ) -> DurableStateOutcome {
    let mut wait = wait;
    let (incarnation, request_id, checked) = match self.prepare_delete(expected_revision) {
      | Ok(tuple) => tuple,
      | Err(err) => return Self::outcome_from_prepare_error(err),
    };
    let store = match resolve_durable_state_store(registry, plugin_id) {
      | Ok(store) => store,
      | Err(err) => {
        self.pending_write = None;
        return DurableStateOutcome::StoreFailed(err);
      },
    };
    let driven = drive(store.delete_object_erased(&self.persistence_id, checked), waker, &mut wait);
    match driven {
      | Ok(Ok(())) if checked.is_none() => match drive(store.get_object_erased(&self.persistence_id), waker, &mut wait)
      {
        | Ok(reconciled) => self.on_unchecked_delete_reconciled(incarnation, request_id, reconciled),
        | Err(_) => self.on_write_timeout(incarnation, request_id),
      },
      | other => self.finish_driven_write(incarnation, request_id, other),
    }
  }

  fn alloc_request_id(&mut self) -> u64 {
    let id = self.next_request_id;
    self.next_request_id = self.next_request_id.saturating_add(1);
    id
  }

  fn ensure_writable(&self) -> Result<(), DurableStateError> {
    if self.settlement_required {
      return Err(DurableStateError::Unavailable("timed-out write awaits settlement before retry".into()));
    }
    if self.pending_write.is_some() {
      return Err(DurableStateError::Unavailable("durable state write already in flight".into()));
    }
    Ok(())
  }

  fn outcome_from_prepare_error(err: DurableStateError) -> DurableStateOutcome {
    match err {
      | DurableStateError::RevisionConflict { expected, actual } => {
        DurableStateOutcome::RevisionConflict { expected, actual }
      },
      | other => DurableStateOutcome::StoreFailed(other),
    }
  }

  fn finish_driven_write<E>(
    &mut self,
    incarnation: u64,
    request_id: u64,
    driven: Result<Result<(), DurableStateError>, E>,
  ) -> DurableStateOutcome {
    match driven {
      | Ok(result) => self.on_write_result(incarnation, request_id, result),
      | Err(_) => self.on_write_timeout(incarnation, request_id),
    }
  }
}
