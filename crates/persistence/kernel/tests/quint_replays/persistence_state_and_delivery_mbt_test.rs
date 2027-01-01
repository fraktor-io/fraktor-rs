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

//! 1:1 real-path MBT replay of `persistence_state_and_delivery.qnt` plus unit tests for
//! `DurableStateCoordinator` and `AtLeastOnceDelivery` (#943).

use std::{
  future::Future,
  pin::{pin, Pin},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
  },
  task::{Context, Poll, Wake, Waker},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_persistence_domain::at_least_once_delivery::RedeliveryPolicy;
use fraktor_persistence_kernel::{
  delivery::{AtLeastOnceDelivery, DeliveryError, DeliverySnapshot, RedeliveryTick, UnconfirmedDelivery},
  dispatch_delete_object, dispatch_get_object, dispatch_upsert_object, drive,
  durable_state::{DurableStateCoordinator, DurableStateOutcome},
  resolve_durable_state_store,
};
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver as QuintDriver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_state_and_delivery_contract.qnt";

const PID: &str = "entity-1";
const PLUGIN_NAME: &str = "durable-state-mem";

#[derive(Default)]
struct WakeCounter(AtomicUsize);

impl Wake for WakeCounter {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

fn make_record(revision: u64, tag: &str) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: PID.into(),
    revision,
    payload: revision.to_le_bytes().to_vec(),
    serializer_id: 1,
    manifest: "state".into(),
    tag: tag.into(),
    timestamp_millis: 100 + revision,
  }
}

#[derive(Default)]
struct TestDurableStateStore {
  /// The stored record and its revision.
  state: Mutex<(Option<DurableStateRecord>, u64)>,
  pending_polls: usize,
  expose_default: bool,
}

impl TestDurableStateStore {
  fn state(&self) -> (Option<DurableStateRecord>, u64) {
    self.state.lock().unwrap().clone()
  }

  fn revision(&self) -> u64 {
    self.state().1
  }
}

struct GetFut<'a> {
  store: &'a TestDurableStateStore,
  persistence_id: &'a str,
  remaining_pending: usize,
}

impl Future for GetFut<'_> {
  type Output = Result<(Option<DurableStateRecord>, u64), DurableStateError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.remaining_pending > 0 {
      self.remaining_pending -= 1;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    assert_eq!(self.persistence_id, PID);
    Poll::Ready(Ok(self.store.state()))
  }
}

enum WriteOp<'a> {
  Upsert(DurableStateRecord),
  Delete(&'a str, Option<u64>),
}

struct WriteFut<'a> {
  store: &'a TestDurableStateStore,
  op: Option<WriteOp<'a>>,
  remaining_pending: usize,
}

impl Future for WriteFut<'_> {
  type Output = Result<(), DurableStateError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.remaining_pending > 0 {
      self.remaining_pending -= 1;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    let (proposed, next_record) = match self.op.take().expect("polled after completion") {
      | WriteOp::Upsert(record) => {
        assert_eq!(record.persistence_id, PID);
        (Some(record.revision), Some(record))
      },
      | WriteOp::Delete(id, expected_rev) => {
        assert_eq!(id, PID);
        (expected_rev, None)
      },
    };
    let mut state = self.store.state.lock().unwrap();
    let expected = state.1.checked_add(1).expect("revision overflow");
    if let Some(actual) = proposed.filter(|rev| *rev != expected) {
      return Poll::Ready(Err(DurableStateError::RevisionConflict { expected, actual }));
    }
    *state = (next_record, expected);
    Poll::Ready(Ok(()))
  }
}

impl DurableStateStorePort for TestDurableStateStore {
  type GetFuture<'a> = GetFut<'a>;
  type UpsertFuture<'a> = WriteFut<'a>;
  type DeleteFuture<'a> = WriteFut<'a>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    GetFut { store: self, persistence_id, remaining_pending: self.pending_polls }
  }

  fn upsert_object(&self, record: DurableStateRecord) -> Self::UpsertFuture<'_> {
    WriteFut { remaining_pending: self.pending_polls, store: self, op: Some(WriteOp::Upsert(record)) }
  }

  fn delete_object<'a>(&'a self, persistence_id: &'a str, expected_revision: Option<u64>) -> Self::DeleteFuture<'a> {
    WriteFut {
      remaining_pending: self.pending_polls,
      store: self,
      op: Some(WriteOp::Delete(persistence_id, expected_revision)),
    }
  }
}

impl PersistencePluginRegistry for TestDurableStateStore {
  fn journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    None
  }

  fn snapshot_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    None
  }

  fn durable_state_store(&self, plugin_id: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    (plugin_id.as_str() == PLUGIN_NAME).then_some(self)
  }

  fn read_journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    None
  }

  fn default_durable_state_store_id(&self) -> Option<&PersistencePluginId> {
    static DEFAULT_ID: OnceLock<PersistencePluginId> = OnceLock::new();
    if self.expose_default {
      Some(DEFAULT_ID.get_or_init(|| PersistencePluginId::new(PLUGIN_NAME).unwrap()))
    } else {
      None
    }
  }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  via_registry: bool,
  incarnation: u64,
  store_present: bool,
  store_rev: u64,
  coord_present: bool,
  coord_rev: u64,
  coord_tag: String,
  pending_write: bool,
  pending_woken: bool,
  awaiting_completion: bool,
  settlement_required: bool,
  stale_accepted: bool,
  stale_get_accepted: bool,
  unsafe_retry_accepted: bool,
  post_timeout_corrupted: bool,
  coord_regressed: bool,
  delete_metadata_invalid: bool,
  emitted_changes: u64,
  last_change_tag: String,
  last_state_outcome: String,
  del_delivered_id: u64,
  del_max: u64,
  del_last_id: u64,
  del_unconfirmed_ids: Vec<u64>,
  del_unconfirmed_count: u64,
  del_redelivered_ids: Vec<u64>,
  del_warned_ids: Vec<u64>,
  del_last_outcome: String,
}

enum StagedWrite {
  Upsert(DurableStateRecord),
  Delete(Option<u64>),
}

struct ActivePending {
  incarnation: u64,
  request_id: u64,
  via_registry: bool,
  op: StagedWrite,
  committed_result: Option<Result<(), DurableStateError>>,
}

struct InFlightGet {
  incarnation: u64,
  request_id: u64,
  snapshot: (Option<DurableStateRecord>, u64),
}

struct Driver {
  store: TestDurableStateStore,
  coordinator: DurableStateCoordinator,
  via_registry: bool,
  pending: Option<ActivePending>,
  timed_out: Option<ActivePending>,
  in_flight_get: Option<InFlightGet>,
  pending_woken: bool,
  stale_accepted: bool,
  stale_get_accepted: bool,
  unsafe_retry_accepted: bool,
  post_timeout_corrupted: bool,
  coord_regressed: bool,
  delete_metadata_invalid: bool,
  emitted_changes: u64,
  last_change_tag: String,
  last_state_outcome: String,
  delivery: AtLeastOnceDelivery<String, String>,
  del_now: u64,
  del_delivered_id: u64,
  del_snap: Option<DeliverySnapshot<String, String>>,
  del_redelivered_ids: Vec<u64>,
  del_warned_ids: Vec<u64>,
  del_last_outcome: String,
}

fn new_driver() -> Driver {
  Driver {
    store: TestDurableStateStore { expose_default: true, ..TestDurableStateStore::default() },
    coordinator: DurableStateCoordinator::new(PID.into()),
    via_registry: false,
    pending: None,
    timed_out: None,
    in_flight_get: None,
    pending_woken: false,
    stale_accepted: false,
    stale_get_accepted: false,
    unsafe_retry_accepted: false,
    post_timeout_corrupted: false,
    coord_regressed: false,
    delete_metadata_invalid: false,
    emitted_changes: 0,
    last_change_tag: String::new(),
    last_state_outcome: "init".into(),
    delivery: AtLeastOnceDelivery::new(2, RedeliveryPolicy::new(5, 1, 2)),
    del_now: 0,
    del_delivered_id: 0,
    del_snap: None,
    del_redelivered_ids: Vec::new(),
    del_warned_ids: Vec::new(),
    del_last_outcome: "init".into(),
  }
}

fn plugin_id() -> PersistencePluginId {
  PersistencePluginId::new(PLUGIN_NAME).unwrap()
}

fn observe(driver: &Driver) -> Observation {
  let (coord_rec, coord_rev) = driver.coordinator.current_state();
  Observation {
    via_registry: driver.via_registry,
    incarnation: driver.coordinator.incarnation(),
    store_present: driver.store.state().0.is_some(),
    store_rev: driver.store.revision(),
    coord_present: coord_rec.is_some(),
    coord_rev,
    coord_tag: coord_rec.map_or_else(String::new, |r| r.tag.clone()),
    pending_write: driver.coordinator.has_pending_write(),
    pending_woken: driver.pending_woken,
    awaiting_completion: driver.coordinator.is_write_completion_pending(),
    settlement_required: driver.coordinator.is_settlement_required(),
    stale_accepted: driver.stale_accepted,
    stale_get_accepted: driver.stale_get_accepted,
    unsafe_retry_accepted: driver.unsafe_retry_accepted,
    post_timeout_corrupted: driver.post_timeout_corrupted,
    coord_regressed: driver.coord_regressed,
    delete_metadata_invalid: driver.delete_metadata_invalid,
    emitted_changes: driver.emitted_changes,
    last_change_tag: driver.last_change_tag.clone(),
    last_state_outcome: driver.last_state_outcome.clone(),
    del_delivered_id: driver.del_delivered_id,
    del_max: driver.delivery.max_unconfirmed(),
    del_last_id: driver.delivery.last_delivery_id(),
    del_unconfirmed_ids: driver.delivery.unconfirmed_ids(),
    del_unconfirmed_count: driver.delivery.number_of_unconfirmed(),
    del_redelivered_ids: driver.del_redelivered_ids.clone(),
    del_warned_ids: driver.del_warned_ids.clone(),
    del_last_outcome: driver.del_last_outcome.clone(),
  }
}

fn step_get(driver: &mut Driver, via_registry: bool) {
  driver.via_registry = via_registry;
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  let outcome = if via_registry {
    let id = plugin_id();
    driver.coordinator.execute_get_via_registry(&driver.store, Some(&id), &waker, || Ok::<(), ()>(()))
  } else {
    driver.coordinator.execute_get(&driver.store, &waker, || Ok::<(), ()>(()))
  };
  driver.last_state_outcome = match outcome {
    | DurableStateOutcome::Loaded { record: Some(_), .. } => "loadedPresent".into(),
    | DurableStateOutcome::Loaded { record: None, revision: 0 } => "loadedMissing".into(),
    | DurableStateOutcome::Loaded { record: None, .. } => "loadedDeleted".into(),
    | other => panic!("unexpected get outcome: {other:?}"),
  };
}

fn step_start_get(driver: &mut Driver) {
  let (incarnation, request_id) = driver.coordinator.begin_get();
  if driver.in_flight_get.is_none() {
    let signal = Arc::new(WakeCounter::default());
    let waker = Waker::from(signal);
    let snapshot = dispatch_get_object(&driver.store, PID, &waker, || Ok::<(), ()>(())).unwrap().unwrap();
    driver.in_flight_get = Some(InFlightGet { incarnation, request_id, snapshot });
  }
  driver.last_state_outcome = "getPending".into();
}

fn step_finish_get(driver: &mut Driver) {
  let inflight = driver.in_flight_get.take().expect("in-flight get required for finish");
  let outcome = driver.coordinator.on_get_result(inflight.incarnation, inflight.request_id, Ok(inflight.snapshot));
  driver.last_state_outcome = match outcome {
    | DurableStateOutcome::Loaded { record: Some(_), .. } => "loadedPresent".into(),
    | DurableStateOutcome::Loaded { record: None, revision: 0 } => "loadedMissing".into(),
    | DurableStateOutcome::Loaded { record: None, .. } => "loadedDeleted".into(),
    | DurableStateOutcome::StaleResultIgnored { .. } => "staleIgnored".into(),
    | other => panic!("unexpected finishGet outcome: {other:?}"),
  };
}

fn step_start_upsert(driver: &mut Driver, via_registry: bool, rev: u64, tag: &str) {
  driver.via_registry = via_registry;
  match driver.coordinator.prepare_upsert(make_record(rev, tag)) {
    | Ok((incarnation, request_id, record)) => {
      driver.pending = Some(ActivePending {
        incarnation,
        request_id,
        via_registry,
        op: StagedWrite::Upsert(record),
        committed_result: None,
      });
      driver.pending_woken = false;
      driver.last_state_outcome = "writePending".into();
    },
    | Err(DurableStateError::RevisionConflict { .. }) => {
      driver.last_state_outcome = "conflict".into();
    },
    | Err(DurableStateError::Unavailable(_)) => {
      driver.last_state_outcome = "retryBlocked".into();
    },
    | Err(other) => panic!("unexpected prepare_upsert error: {other:?}"),
  }
}

fn step_start_delete(driver: &mut Driver, via_registry: bool, rev_arg: i64) {
  driver.via_registry = via_registry;
  let expected = if rev_arg == -1 { None } else { Some(u64::try_from(rev_arg).unwrap()) };
  match driver.coordinator.prepare_delete(expected) {
    | Ok((incarnation, request_id, checked)) => {
      driver.pending = Some(ActivePending {
        incarnation,
        request_id,
        via_registry,
        op: StagedWrite::Delete(checked),
        committed_result: None,
      });
      driver.pending_woken = false;
      driver.last_state_outcome = "writePending".into();
    },
    | Err(DurableStateError::RevisionConflict { .. }) => {
      driver.last_state_outcome = "conflict".into();
    },
    | Err(DurableStateError::Unavailable(_)) => {
      driver.last_state_outcome = "retryBlocked".into();
    },
    | Err(other) => panic!("unexpected prepare_delete error: {other:?}"),
  }
}

fn step_execute_unchecked_delete(driver: &mut Driver, via_registry: bool) {
  driver.via_registry = via_registry;
  let expected_tag = driver.store.state().0.as_ref().map_or_else(String::new, |r| r.tag.clone());
  let expected_rev = driver.store.revision() + 1;
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  let outcome = if via_registry {
    let id = plugin_id();
    driver.coordinator.execute_delete_via_registry(&driver.store, Some(&id), None, &waker, || Ok::<(), ()>(()))
  } else {
    driver.coordinator.execute_delete(&driver.store, None, &waker, || Ok::<(), ()>(()))
  };
  match outcome {
    | DurableStateOutcome::Deleted { revision, change } => {
      driver.emitted_changes += 1;
      driver.last_change_tag = change.tag.clone();
      if revision != expected_rev || change.tag != expected_tag {
        driver.delete_metadata_invalid = true;
      }
      driver.last_state_outcome = "deleted".into();
    },
    | DurableStateOutcome::StoreFailed(DurableStateError::Unavailable(_)) => {
      driver.last_state_outcome = "retryBlocked".into();
    },
    | other => panic!("unexpected executeUncheckedDelete outcome: {other:?}"),
  }
}

fn step_wake_pending(driver: &mut Driver) {
  let active = driver.pending.as_ref().expect("pending write required for wake");
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal.clone());
  let mut cx = Context::from_waker(&waker);
  driver.store.pending_polls = 1;
  let poll_is_pending = match &active.op {
    | StagedWrite::Upsert(record) => {
      if active.via_registry {
        let id = plugin_id();
        let store = resolve_durable_state_store(&driver.store, Some(&id)).unwrap();
        let mut fut = pin!(store.upsert_object_erased(record.clone()));
        fut.as_mut().poll(&mut cx).is_pending()
      } else {
        let mut fut = pin!(driver.store.upsert_object(record.clone()));
        fut.as_mut().poll(&mut cx).is_pending()
      }
    },
    | StagedWrite::Delete(checked) => {
      let mut fut = pin!(driver.store.delete_object(PID, *checked));
      fut.as_mut().poll(&mut cx).is_pending()
    },
  };
  driver.store.pending_polls = 0;
  assert!(poll_is_pending, "first poll of deferred write must be Pending");
  assert_eq!(signal.0.load(Ordering::Relaxed), 1, "deferred poll must schedule wake");
  assert!(driver.coordinator.has_pending_write(), "wake must not complete pending write");
  driver.pending_woken = true;
  driver.last_state_outcome = "wokenStillPending".into();
}

fn step_external_upsert(driver: &mut Driver, tag: &str) {
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  let next_rev = driver.store.revision() + 1;
  let res = dispatch_upsert_object(&driver.store, make_record(next_rev, tag), &waker, || Ok::<(), ()>(())).unwrap();
  assert_eq!(res, Ok(()));
  driver.last_state_outcome = "externalUpsert".into();
}

fn step_commit_pending(driver: &mut Driver) {
  let active = driver.pending.as_mut().expect("pending write required for commit");
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  let result = match &active.op {
    | StagedWrite::Upsert(record) => {
      if active.via_registry {
        let id = plugin_id();
        let store = resolve_durable_state_store(&driver.store, Some(&id)).unwrap();
        drive(store.upsert_object_erased(record.clone()), &waker, || Ok::<(), ()>(())).unwrap()
      } else {
        dispatch_upsert_object(&driver.store, record.clone(), &waker, || Ok::<(), ()>(())).unwrap()
      }
    },
    | StagedWrite::Delete(checked) => {
      if active.via_registry {
        let id = plugin_id();
        let store = resolve_durable_state_store(&driver.store, Some(&id)).unwrap();
        drive(store.delete_object_erased(PID, *checked), &waker, || Ok::<(), ()>(())).unwrap()
      } else {
        dispatch_delete_object(&driver.store, PID, *checked, &waker, || Ok::<(), ()>(())).unwrap()
      }
    },
  };
  assert_eq!(result, Ok(()));
  active.committed_result = Some(result);
  driver.last_state_outcome = "writeCommitted".into();
}

fn step_finish_pending(driver: &mut Driver) {
  let active = driver.pending.take().expect("pending write required for finish");
  let prev_coord_rev = driver.coordinator.revision();
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  let outcome = if let Some(result) = active.committed_result {
    driver.coordinator.on_write_result(active.incarnation, active.request_id, result)
  } else {
    match active.op {
      | StagedWrite::Upsert(record) => {
        let result = if active.via_registry {
          let id = plugin_id();
          let store = resolve_durable_state_store(&driver.store, Some(&id)).unwrap();
          drive(store.upsert_object_erased(record), &waker, || Ok::<(), ()>(())).unwrap()
        } else {
          dispatch_upsert_object(&driver.store, record, &waker, || Ok::<(), ()>(())).unwrap()
        };
        driver.coordinator.on_write_result(active.incarnation, active.request_id, result)
      },
      | StagedWrite::Delete(checked) => {
        let result = if active.via_registry {
          let id = plugin_id();
          let store = resolve_durable_state_store(&driver.store, Some(&id)).unwrap();
          drive(store.delete_object_erased(PID, checked), &waker, || Ok::<(), ()>(())).unwrap()
        } else {
          dispatch_delete_object(&driver.store, PID, checked, &waker, || Ok::<(), ()>(())).unwrap()
        };
        match result {
          | Ok(()) if checked.is_none() => {
            let reconciled = if active.via_registry {
              let id = plugin_id();
              let store = resolve_durable_state_store(&driver.store, Some(&id)).unwrap();
              drive(store.get_object_erased(PID), &waker, || Ok::<(), ()>(())).unwrap()
            } else {
              dispatch_get_object(&driver.store, PID, &waker, || Ok::<(), ()>(())).unwrap()
            };
            driver.coordinator.on_unchecked_delete_reconciled(active.incarnation, active.request_id, reconciled)
          },
          | other => driver.coordinator.on_write_result(active.incarnation, active.request_id, other),
        }
      },
    }
  };
  if driver.coordinator.revision() < prev_coord_rev {
    driver.coord_regressed = true;
  }
  driver.pending_woken = false;
  match outcome {
    | DurableStateOutcome::Upserted { change, .. } => {
      driver.emitted_changes += 1;
      driver.last_change_tag = change.tag;
      driver.last_state_outcome = "upserted".into();
    },
    | DurableStateOutcome::Deleted { change, .. } => {
      driver.emitted_changes += 1;
      driver.last_change_tag = change.tag;
      driver.last_state_outcome = "deleted".into();
    },
    | DurableStateOutcome::RevisionConflict { .. } => {
      driver.last_state_outcome = "conflict".into();
    },
    | DurableStateOutcome::StoreFailed(_) => {
      driver.last_state_outcome = "storeFailed".into();
    },
    | other => panic!("unexpected finish outcome: {other:?}"),
  }
}

fn step_timeout_pending(driver: &mut Driver) {
  let active = driver.pending.take().expect("pending write required for timeout");
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  driver.store.pending_polls = 1;
  let interrupted = match &active.op {
    | StagedWrite::Upsert(record) => dispatch_upsert_object(&driver.store, record.clone(), &waker, || Err("timeout")),
    | StagedWrite::Delete(checked) => dispatch_delete_object(&driver.store, PID, *checked, &waker, || Err("timeout")),
  };
  driver.store.pending_polls = 0;
  assert_eq!(interrupted, Err("timeout"));
  driver.pending_woken = false;
  let outcome = driver.coordinator.on_write_timeout(active.incarnation, active.request_id);
  assert!(matches!(outcome, DurableStateOutcome::UncertainTimeout { .. }));
  if active.committed_result.is_none() {
    driver.timed_out = Some(active);
  }
  driver.last_state_outcome = "timeoutUncertain".into();
}

fn step_settle_timed_out(driver: &mut Driver, commit: bool) {
  let was_fenced = driver.coordinator.is_settlement_required();
  if let Some(active) = driver.timed_out.take() {
    if commit {
      let signal = Arc::new(WakeCounter::default());
      let waker = Waker::from(signal);
      let res = match active.op {
        | StagedWrite::Upsert(record) => {
          dispatch_upsert_object(&driver.store, record, &waker, || Ok::<(), ()>(())).unwrap()
        },
        | StagedWrite::Delete(checked) => {
          dispatch_delete_object(&driver.store, PID, checked, &waker, || Ok::<(), ()>(())).unwrap()
        },
      };
      if res.is_ok() && !was_fenced {
        driver.post_timeout_corrupted = true;
      }
    }
  }
  driver.coordinator.confirm_write_settled();
  driver.last_state_outcome = "writeSettled".into();
}

fn record_redeliveries(driver: &mut Driver, tick: RedeliveryTick<String, String>, sent: &str, idle: &str) {
  driver.del_redelivered_ids = tick.redeliveries.iter().map(|d| d.delivery_id).collect();
  driver.del_warned_ids = tick.warnings.iter().map(|d| d.delivery_id).collect();
  driver.del_last_outcome = if driver.del_redelivered_ids.is_empty() { idle.into() } else { sent.into() };
}

fn step_delivery_action(driver: &mut Driver, step: &dyn StepView) {
  driver.del_delivered_id = 0;
  driver.del_redelivered_ids.clear();
  driver.del_warned_ids.clear();
  match step.action_taken() {
    | "DeliverMsg" => match driver.delivery.deliver("dest-a".into(), |id| format!("m-{id}"), driver.del_now) {
      | Ok(Some(sent)) => {
        driver.del_delivered_id = sent.delivery_id;
        driver.del_last_outcome = "delivered".into();
      },
      | Ok(None) => driver.del_last_outcome = "recorded".into(),
      | Err(DeliveryError::MaxUnconfirmedExceeded { .. }) => driver.del_last_outcome = "capExceeded".into(),
      | Err(other) => panic!("unexpected deliver error: {other:?}"),
    },
    | "ConfirmMsg" => {
      driver.del_last_outcome =
        if driver.delivery.confirm_delivery(pick(step, "id")) { "confirmed".into() } else { "confirmIgnored".into() };
    },
    | "RedeliverTick" => {
      driver.del_now += pick::<u64>(step, "delta");
      let tick = driver.delivery.on_redeliver_tick(driver.del_now);
      record_redeliveries(driver, tick, "redelivered", "tickIdle");
    },
    | "CompleteRecovery" => {
      let tick = driver.delivery.complete_recovery(driver.del_now);
      record_redeliveries(driver, tick, "recoverySent", "recoveryIdle");
    },
    | "SaveDeliverySnapshot" => {
      driver.del_snap = Some(driver.delivery.get_delivery_snapshot());
      driver.del_last_outcome = "snapshotSaved".into();
    },
    | "RestartDelivery" => {
      driver.delivery = AtLeastOnceDelivery::new(driver.delivery.max_unconfirmed(), driver.delivery.policy());
      driver.del_last_outcome = "restarted".into();
    },
    | "RestoreDeliverySnapshot" => {
      let snap = driver.del_snap.clone().expect("snapshot must be saved before restore");
      let mut restarted = AtLeastOnceDelivery::new(pick(step, "max"), driver.delivery.policy());
      restarted.set_delivery_snapshot(snap);
      driver.delivery = restarted;
      driver.del_last_outcome = "snapshotRestored".into();
    },
    | "RestoreRawDeliverySnapshot" => {
      let snap = DeliverySnapshot {
        current_delivery_id: pick(step, "lastId"),
        unconfirmed_deliveries: DropOneByOne(vec![
          UnconfirmedDelivery { delivery_id: pick(step, "id0"), destination: "raw-0".into(), message: "m0".into() },
          UnconfirmedDelivery { delivery_id: pick(step, "id1"), destination: "raw-1".into(), message: "m1".into() },
        ]),
      };
      let mut restarted = AtLeastOnceDelivery::new(pick(step, "max"), driver.delivery.policy());
      restarted.set_delivery_snapshot(snap);
      driver.delivery = restarted;
      driver.del_last_outcome = "snapshotRestored".into();
    },
    | other => panic!("unexpected delivery action {other}"),
  }
}

fn apply_action(driver: &mut Driver, step: &dyn StepView) {
  match step.action_taken() {
    | "Init" => {},
    | "GetState" => step_get(driver, pick(step, "registry")),
    | "StartGet" => step_start_get(driver),
    | "FinishGet" => step_finish_get(driver),
    | "StartUpsert" => {
      step_start_upsert(driver, pick(step, "registry"), pick(step, "rev"), &pick::<String>(step, "tag"));
    },
    | "StartDelete" => step_start_delete(driver, pick(step, "registry"), pick(step, "rev")),
    | "ExecuteUncheckedDelete" => step_execute_unchecked_delete(driver, pick(step, "registry")),
    | "WakePendingWrite" => step_wake_pending(driver),
    | "ExternalUpsert" => step_external_upsert(driver, &pick::<String>(step, "tag")),
    | "CommitPendingWrite" => step_commit_pending(driver),
    | "FinishPendingWrite" => step_finish_pending(driver),
    | "TimeoutPendingWrite" => step_timeout_pending(driver),
    | "SettleTimedOutWrite" => step_settle_timed_out(driver, pick(step, "commit")),
    | "RestartIncarnation" => {
      if let Some(active) = driver.pending.take() {
        if active.committed_result.is_none() {
          driver.timed_out = Some(active);
        }
      }
      driver.pending_woken = false;
      let _ = driver.coordinator.begin_new_incarnation();
      driver.last_state_outcome = "restarted".into();
    },
    | "LateReplyOldIncarnation" => {
      let stale_inc = driver.coordinator.incarnation().saturating_sub(1);
      let outcome = driver.coordinator.on_write_result(stale_inc, 999, Ok(()));
      driver.stale_accepted = !matches!(outcome, DurableStateOutcome::StaleResultIgnored { .. });
      driver.last_state_outcome = "staleIgnored".into();
    },
    | "DeliverMsg"
    | "ConfirmMsg"
    | "RedeliverTick"
    | "CompleteRecovery"
    | "RestartDelivery"
    | "SaveDeliverySnapshot"
    | "RestoreDeliverySnapshot"
    | "RestoreRawDeliverySnapshot" => {
      step_delivery_action(driver, step);
    },
    | other => panic!("unexpected action {other}"),
  }
}

impl ReplayDriver for Driver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    apply_action(self, step);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(observe(self))
  }
}

impl QuintDriver for Driver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Driver> for Observation {
  fn from_driver(driver: &Driver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn state_and_delivery_replays_all_runs() {
  let runs: [(&str, usize); 19] = [
    ("directLifecycleAndDeleteTest", 9),
    ("registryConflictAndTombstoneTest", 8),
    ("staleUncheckedDeleteReconcilesTest", 7),
    ("timeoutSettlementAndLateReplyTest", 11),
    ("timeoutDeleteOutlivesReadTest", 12),
    ("lateWriteCallbackPreservesNewerStateTest", 9),
    ("staleGetFencingTest", 17),
    ("deliveryCapConfirmRedeliverTest", 11),
    ("deliveryLowestIdFirstTest", 9),
    ("deliverySnapshotRestoreTest", 11),
    ("deliveryConfirmedInReplayTest", 5),
    ("deliveryRecoverySendsUnconfirmedTest", 9),
    ("deliveryTickDuringRecoveryTest", 6),
    ("deliverySentInRecoveryNotRepeatedTest", 4),
    ("deliveryOverdueAgainAtRecoveryEndTest", 7),
    ("deliveryRestartWithoutSnapshotTest", 6),
    ("deliveryLoweredCapTest", 13),
    ("deliveryRestoreUncheckedSnapshotTest", 6),
    ("deliveryRestoreDuplicateKeepsLastTest", 4),
  ];
  replay_mbt(SPEC, &runs, new_driver);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn state_and_delivery_rejects_broken_traces() {
  let mutants: [Mutant<'_>; 16] = [
    Mutant {
      name: "BugLateResultApplied",
      run: "timeoutSettlementAndLateReplyTest",
      edits: &[(
        "staleAccepted' = false,
    staleGetAccepted' = staleGetAccepted,",
        "staleAccepted' = true,
    staleGetAccepted' = staleGetAccepted,",
      )],
      violates: ("lateResultNeverMutates", "lateReplyOldIncarnation"),
      diverges:
        "timeoutSettlementAndLateReplyTest step 5 LateReplyOldIncarnation.staleAccepted: expected true, got false",
    },
    Mutant {
      name: "BugStaleGetBypassesFencing",
      run: "staleGetAfterWriteTest",
      edits: &[("val acceptGet = genuinelyFresh", "val acceptGet = (inFlightGetInc == incarnation)")],
      violates: ("staleGetNeverAccepted", "finishGet"),
      diverges: "staleGetAfterWriteTest step 4 FinishGet.coordPresent: expected false, got true",
    },
    Mutant {
      name: "BugUncheckedDeleteUsesStaleRev",
      run: "staleUncheckedDeleteStepTest",
      edits: &[("val useStaleRev = false", "val useStaleRev = true")],
      violates: ("deleteEmitsActualMetadata", "executeUncheckedDelete"),
      diverges: "staleUncheckedDeleteStepTest step 2 ExecuteUncheckedDelete.coordRev: expected 1, got 2",
    },
    Mutant {
      name: "BugUncheckedDeleteUsesStaleTag",
      run: "staleUncheckedDeleteStepTest",
      edits: &[("val useStaleTag = false", "val useStaleTag = true")],
      violates: ("deleteEmitsActualMetadata", "executeUncheckedDelete"),
      diverges:
        "staleUncheckedDeleteStepTest step 2 ExecuteUncheckedDelete.deleteMetadataInvalid: expected true, got false",
    },
    Mutant {
      name: "BugReadClearsTimeoutFence",
      run: "timeoutReadClearsFenceStepTest",
      edits: &[("val getClearsBeforeCompletion = false", "val getClearsBeforeCompletion = true")],
      violates: ("noPostTimeoutCorruption", "settleTimedOutWrite"),
      diverges: "timeoutReadClearsFenceStepTest step 5 GetState.awaitingCompletion: expected false, got true",
    },
    Mutant {
      name: "BugLateWriteCallbackRegressesState",
      run: "lateWriteCallbackStepTest",
      edits: &[("val allowRegression = false", "val allowRegression = true")],
      violates: ("coordNeverRegresses", "finishPendingWrite"),
      diverges: "lateWriteCallbackStepTest step 6 FinishPendingWrite.coordRegressed: expected true, got false",
    },
    Mutant {
      name: "BugWakeAsSuccess",
      run: "wakeBeforeFinishTest",
      edits: &[(
        r#"pendingWrite' = true,
    pendingCommitted' = pendingCommitted,
    keepPendingRequest,
    pendingWoken' = true,
    keepTimedOut,
    settlementRequired' = settlementRequired,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges,
    lastChangeTag' = lastChangeTag,
    lastStateOutcome' = "wokenStillPending","#,
        r#"pendingWrite' = false,
    pendingCommitted' = false,
    pendingKind' = "",
    pendingRev' = 0,
    pendingTag' = "",
    pendingChecked' = true,
    pendingWoken' = true,
    keepTimedOut,
    settlementRequired' = settlementRequired,
    staleAccepted' = staleAccepted,
    staleGetAccepted' = staleGetAccepted,
    unsafeRetryAccepted' = unsafeRetryAccepted,
    emittedChanges' = emittedChanges + 1,
    lastChangeTag' = pendingTag,
    lastStateOutcome' = "upserted","#,
      )],
      violates: ("wakeIsNotSuccess", "wakePendingWrite"),
      diverges: "wakeBeforeFinishTest step 2 WakePendingWrite.emittedChanges: expected 1, got 0",
    },
    Mutant {
      name: "BugTimeoutAllowsRetry",
      run: "timeoutSettlementAndLateReplyTest",
      edits: &[("val allowUnsafeRetry = false", "val allowUnsafeRetry = true")],
      violates: ("noUnsafeRetryBeforeSettlement", "startUpsert"),
      diverges: r#"timeoutSettlementAndLateReplyTest step 3 StartUpsert.lastStateOutcome: expected "writePending", got "retryBlocked""#,
    },
    Mutant {
      name: "BugDeliveryExceedsCap",
      run: "deliveryCapConfirmRedeliverTest",
      edits: &[("val atCap = delUnconfirmedCount >= delMax", "val atCap = false")],
      violates: ("deliveryWindowInvariant", "deliverMsg"),
      diverges: "deliveryCapConfirmRedeliverTest step 4 DeliverMsg.delDeliveredId: expected 3, got 0",
    },
    Mutant {
      name: "BugLongestWaitingFirst",
      run: "deliveryLowestIdFirstStepTest",
      edits: &[(
        "      if (o0) 0
",
        "      if (o1 and (not(o0) or delSentAt1 < delSentAt0)) 1
      else if (o0) 0
",
      )],
      violates: ("lowestOverdueIdFirst", "redeliverTick"),
      diverges: "deliveryLowestIdFirstStepTest step 5 RedeliverTick.delRedeliveredIds: expected [2], got [1]",
    },
    Mutant {
      name: "BugTickIgnoredDuringRecovery",
      run: "deliverySentInRecoveryNotRepeatedTest",
      edits: &[
        ("val has0 = delUnconfirmedCount >= 1", "val has0 = not(delRecovering) and delUnconfirmedCount >= 1"),
        ("val has1 = delUnconfirmedCount >= 2", "val has1 = not(delRecovering) and delUnconfirmedCount >= 2"),
      ],
      violates: ("tickSendsOverdue", "redeliverTick"),
      diverges: r#"deliverySentInRecoveryNotRepeatedTest step 2 RedeliverTick.delLastOutcome: expected "tickIdle", got "redelivered""#,
    },
    Mutant {
      name: "BugSendsDuringRecovery",
      run: "deliveryConfirmedInReplayTest",
      edits: &[("val sends = not(delRecovering)", "val sends = true")],
      violates: ("deliverOnlyRecordsDuringRecovery", "deliverMsg"),
      diverges: "deliveryConfirmedInReplayTest step 1 DeliverMsg.delDeliveredId: expected 1, got 0",
    },
    Mutant {
      name: "BugRecoveredWaitsForInterval",
      run: "deliveryRecoverySendsUnconfirmedTest",
      edits: &[("val sentAt = if (sends) delNow else DEL_NEVER_SENT", "val sentAt = delNow")],
      violates: ("recoveryEndSendsAtOnce", "completeRecovery"),
      diverges: r#"deliveryRecoverySendsUnconfirmedTest step 4 CompleteRecovery.delLastOutcome: expected "recoveryIdle", got "recoverySent""#,
    },
    Mutant {
      name: "BugRecoveryEndSendsOnlyNew",
      run: "deliveryOverdueAgainAtRecoveryEndTest",
      edits: &[
        (
          "(delSentAt0 + DEL_INTERVAL <= nextNow)",
          r#"(delSentAt0 + DEL_INTERVAL <= nextNow) and (sent != "recoverySent" or delAtt0 == 0)"#,
        ),
        (
          "(delSentAt1 + DEL_INTERVAL <= nextNow)",
          r#"(delSentAt1 + DEL_INTERVAL <= nextNow) and (sent != "recoverySent" or delAtt1 == 0)"#,
        ),
      ],
      violates: ("recoveryEndSendsAtOnce", "completeRecovery"),
      diverges: r#"deliveryOverdueAgainAtRecoveryEndTest step 6 CompleteRecovery.delLastOutcome: expected "recoveryIdle", got "recoverySent""#,
    },
    Mutant {
      name: "BugRestoreIgnoresLoweredCap",
      run: "deliveryLoweredCapTest",
      edits: &[("val atCap = delUnconfirmedCount >= delMax", "val atCap = delUnconfirmedCount >= DEL_MAX_UNCONFIRMED")],
      violates: ("deliveryWindowInvariant", "deliverMsg"),
      diverges: "deliveryLoweredCapTest step 10 DeliverMsg.delDeliveredId: expected 3, got 0",
    },
    Mutant {
      name: "BugDeliverIncrementsOnReplace",
      run: "deliveryRestoreUncheckedSnapshotTest",
      edits: &[(
        "delUnconfirmedCount' = if (atCap or replaces) delUnconfirmedCount else delUnconfirmedCount + 1,",
        "delUnconfirmedCount' = if (atCap) delUnconfirmedCount else delUnconfirmedCount + 1,",
      )],
      violates: ("deliveryWindowInvariant", "deliverMsg"),
      diverges: "deliveryRestoreUncheckedSnapshotTest step 3 DeliverMsg.delUnconfirmedCount: expected 3, got 2",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, new_driver);
}

#[test]
fn stale_get_results_are_fenced_across_writes_timeouts_and_newer_reads() {
  let mut coord = DurableStateCoordinator::new(PID.into());

  // 1. Read started before an upsert cannot overwrite committed state or clear fencing.
  let (g1_inc, g1_req) = coord.begin_get();
  let (w1_inc, w1_req, _) = coord.prepare_upsert(make_record(1, "v1")).unwrap();
  assert_eq!(
    coord.on_get_result(g1_inc, g1_req, Ok((None, 0))),
    DurableStateOutcome::StaleResultIgnored { incarnation: g1_inc, request_id: g1_req }
  );
  assert!(matches!(coord.on_write_result(w1_inc, w1_req, Ok(())), DurableStateOutcome::Upserted { revision: 1, .. }));
  assert_eq!(
    coord.on_get_result(g1_inc, g1_req, Ok((None, 0))),
    DurableStateOutcome::StaleResultIgnored { incarnation: g1_inc, request_id: g1_req }
  );
  assert_eq!(coord.revision(), 1);
  assert_eq!(coord.current_state().0.unwrap().tag, "v1");

  // 2. Read started before a delete cannot overwrite the deletion tombstone.
  let (g2_inc, g2_req) = coord.begin_get();
  let (d1_inc, d1_req, _) = coord.prepare_delete(Some(2)).unwrap();
  assert!(matches!(coord.on_write_result(d1_inc, d1_req, Ok(())), DurableStateOutcome::Deleted { revision: 2, .. }));
  assert_eq!(
    coord.on_get_result(g2_inc, g2_req, Ok((Some(make_record(1, "v1")), 1))),
    DurableStateOutcome::StaleResultIgnored { incarnation: g2_inc, request_id: g2_req }
  );
  assert_eq!(coord.current_state(), (None, 2));

  // 3. Read started before a timed-out write (or while it is in flight) cannot clear settlement_required.
  let (g3_inc, g3_req) = coord.begin_get();
  let (w2_inc, w2_req, _) = coord.prepare_upsert(make_record(3, "v3")).unwrap();
  let (g4_inc, g4_req) = coord.begin_get();
  assert!(matches!(coord.on_write_timeout(w2_inc, w2_req), DurableStateOutcome::UncertainTimeout { .. }));
  assert!(coord.is_write_completion_pending());
  assert!(coord.is_settlement_required());
  assert_eq!(
    coord.on_get_result(g3_inc, g3_req, Ok((None, 2))),
    DurableStateOutcome::StaleResultIgnored { incarnation: g3_inc, request_id: g3_req }
  );
  assert_eq!(
    coord.on_get_result(g4_inc, g4_req, Ok((None, 2))),
    DurableStateOutcome::StaleResultIgnored { incarnation: g4_inc, request_id: g4_req }
  );
  assert!(coord.is_write_completion_pending());
  assert!(coord.is_settlement_required());

  // 4. Read started before write completion is invalidated when the late write reply establishes
  // completion; a fresh reconciling read started after completion clears the fence.
  let (g5_inc, g5_req) = coord.begin_get();
  assert!(matches!(coord.prepare_upsert(make_record(3, "retry")), Err(DurableStateError::Unavailable(_))));
  assert_eq!(
    coord.on_write_result(w2_inc, w2_req, Ok(())),
    DurableStateOutcome::StaleResultIgnored { incarnation: w2_inc, request_id: w2_req }
  );
  assert!(!coord.is_write_completion_pending());
  assert!(coord.is_settlement_required());
  assert_eq!(
    coord.on_get_result(g5_inc, g5_req, Ok((None, 2))),
    DurableStateOutcome::StaleResultIgnored { incarnation: g5_inc, request_id: g5_req }
  );
  assert!(coord.is_settlement_required());

  let (g6_inc, g6_req) = coord.begin_get();
  assert_eq!(
    coord.on_get_result(g6_inc, g6_req, Ok((Some(make_record(3, "v3")), 3))),
    DurableStateOutcome::Loaded { record: Some(make_record(3, "v3")), revision: 3 }
  );
  assert!(!coord.is_settlement_required());
  assert_eq!(coord.revision(), 3);
}

#[test]
fn stale_get_rejects_superseded_duplicate_mismatched_and_interrupted_reads() {
  let mut coord = DurableStateCoordinator::new(PID.into());

  // Overlapping reads: newer begin_get supersedes older read without losing the newer read.
  let (g1_inc, g1_req) = coord.begin_get();
  let (g2_inc, g2_req) = coord.begin_get();
  assert_eq!(
    coord.on_get_result(g1_inc, g1_req, Err(DurableStateError::IoFailure("stale err".into()))),
    DurableStateOutcome::StaleResultIgnored { incarnation: g1_inc, request_id: g1_req }
  );
  assert_eq!(
    coord.on_get_result(g2_inc, g2_req, Ok((Some(make_record(1, "fresh")), 1))),
    DurableStateOutcome::Loaded { record: Some(make_record(1, "fresh")), revision: 1 }
  );
  // Duplicate completion for the already-settled request_id is rejected.
  assert_eq!(
    coord.on_get_result(g2_inc, g2_req, Ok((None, 0))),
    DurableStateOutcome::StaleResultIgnored { incarnation: g2_inc, request_id: g2_req }
  );
  // Unissued request_id is rejected.
  assert_eq!(
    coord.on_get_result(coord.incarnation(), 999, Ok((None, 0))),
    DurableStateOutcome::StaleResultIgnored { incarnation: coord.incarnation(), request_id: 999 }
  );
  assert_eq!(coord.revision(), 1);

  // Interrupted execute_get clears its pending_get so no stale completion can apply later.
  let store = TestDurableStateStore { pending_polls: 1, ..TestDurableStateStore::default() };
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  let interrupted = coord.execute_get(&store, &waker, || Err("interrupted"));
  assert!(matches!(interrupted, DurableStateOutcome::StoreFailed(DurableStateError::Unavailable(_))));
  assert_eq!(
    coord.on_get_result(coord.incarnation(), g2_req + 1, Ok((None, 0))),
    DurableStateOutcome::StaleResultIgnored { incarnation: coord.incarnation(), request_id: g2_req + 1 }
  );
}

#[test]
fn concurrent_upsert_conflicts_reject_stale_and_emit_tagged_changes() {
  let store = TestDurableStateStore { expose_default: true, ..TestDurableStateStore::default() };
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);

  let mut writer_a = DurableStateCoordinator::new(PID.into());
  let mut writer_b = DurableStateCoordinator::new(PID.into());
  assert_eq!(writer_a.persistence_id(), PID);
  assert_eq!(writer_a.next_revision(), Some(1));

  // Missing state is (None, 0).
  assert_eq!(
    writer_a.execute_get(&store, &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Loaded { record: None, revision: 0 }
  );
  assert_eq!(writer_a.current_state(), (None, 0));

  // Writer A succeeds via direct GAT borrow (&S) and emits a tagged change.
  let out_a = writer_a.execute_upsert(&store, make_record(1, "tag-a"), &waker, || Ok::<(), ()>(()));
  let DurableStateOutcome::Upserted { revision: 1, change } = out_a else {
    panic!("expected Upserted, got {out_a:?}");
  };
  assert_eq!(change.tag, "tag-a");
  assert_eq!(change.revision, 1);
  assert_eq!(writer_a.revision(), 1);

  // Writer B still believes revision is 0 and attempts revision 1 via registry -> deterministic conflict.
  let out_b = writer_b.execute_upsert_via_registry(&store, None, make_record(1, "tag-b"), &waker, || Ok::<(), ()>(()));
  assert_eq!(out_b, DurableStateOutcome::RevisionConflict { expected: 2, actual: 1 });
  assert_eq!(writer_b.revision(), 0);
  assert_eq!(store.revision(), 1);

  // Writer B reconciles via direct get_object (&S), then deletes checked at rev 2.
  let loaded = dispatch_get_object(&store, PID, &waker, || Ok::<(), ()>(())).unwrap().unwrap();
  assert_eq!(loaded.1, 1);
  let _ = writer_b.execute_get(&store, &waker, || Ok::<(), ()>(()));
  let deleted = writer_b.execute_delete(&store, Some(2), &waker, || Ok::<(), ()>(()));
  let DurableStateOutcome::Deleted { revision: 2, change } = deleted else {
    panic!("expected Deleted, got {deleted:?}");
  };
  assert_eq!(change.payload, None);
  assert_eq!(change.tag, "tag-a");
  assert_eq!(writer_b.current_state(), (None, 2));

  // Registry delete via default plugin id preserves tombstone (None, 3).
  let deleted_unchecked = writer_b.execute_delete_via_registry(&store, None, None, &waker, || Ok::<(), ()>(()));
  assert!(matches!(deleted_unchecked, DurableStateOutcome::Deleted { revision: 3, .. }));
  assert_eq!(
    writer_b.execute_get_via_registry(&store, None, &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Loaded { record: None, revision: 3 }
  );

  // Missing plugin id returns DurableStateError::Unavailable.
  let unknown = PersistencePluginId::new("missing-plugin").unwrap();
  assert!(matches!(resolve_durable_state_store(&store, Some(&unknown)), Err(DurableStateError::Unavailable(_))));
}

#[test]
fn unchecked_delete_reconciles_actual_tombstone_revision_after_concurrent_upsert() {
  let store = TestDurableStateStore { expose_default: true, ..TestDurableStateStore::default() };
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);

  let mut writer_a = DurableStateCoordinator::new(PID.into());
  let mut writer_b = DurableStateCoordinator::new(PID.into());

  // Writer A stores revision 1 while writer B still knows revision 0.
  assert!(matches!(
    writer_a.execute_upsert(&store, make_record(1, "writer-a"), &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Upserted { revision: 1, .. }
  ));
  assert_eq!(writer_b.revision(), 0);

  // Writer B executes an unchecked delete (None): store writes tombstone rev 2 and emits writer-a's tag.
  let deleted = writer_b.execute_delete(&store, None, &waker, || Ok::<(), ()>(()));
  let DurableStateOutcome::Deleted { revision: 2, change } = deleted else {
    panic!("expected Deleted at actual tombstone revision 2, got {deleted:?}");
  };
  assert_eq!(change.revision, 2);
  assert_eq!(change.payload, None);
  assert_eq!(change.tag, "writer-a");
  assert_eq!(change.timestamp_millis, 101);
  assert_eq!(writer_b.current_state(), (None, 2));

  // Writer B's subsequent upsert at revision 3 succeeds cleanly without CAS conflict.
  let upserted = writer_b.execute_upsert(&store, make_record(3, "writer-b"), &waker, || Ok::<(), ()>(()));
  let DurableStateOutcome::Upserted { revision: 3, change } = upserted else {
    panic!("expected Upserted at revision 3, got {upserted:?}");
  };
  assert_eq!(change.revision, 3);
  assert_eq!(store.revision(), 3);

  // Same path through registry dispatch when writer A advances to rev 4 with a new tag.
  assert!(matches!(
    writer_a.execute_get(&store, &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Loaded { revision: 3, .. }
  ));
  assert!(matches!(
    writer_a.execute_upsert(&store, make_record(4, "writer-a-2"), &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Upserted { revision: 4, .. }
  ));
  let reg_deleted = writer_b.execute_delete_via_registry(&store, None, None, &waker, || Ok::<(), ()>(()));
  let DurableStateOutcome::Deleted { revision: 5, change } = reg_deleted else {
    panic!("expected registry Deleted at revision 5, got {reg_deleted:?}");
  };
  assert_eq!(change.revision, 5);
  assert_eq!(change.tag, "writer-a-2");
  assert_eq!(change.timestamp_millis, 104);
  assert!(matches!(
    writer_b.execute_upsert_via_registry(&store, None, make_record(6, "writer-b-2"), &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Upserted { revision: 6, .. }
  ));
}

struct RacingDeleteStore {
  inner: TestDurableStateStore,
  inject_on_first_delete: Mutex<Option<DurableStateRecord>>,
}

impl DurableStateStorePort for RacingDeleteStore {
  type GetFuture<'a> = GetFut<'a>;
  type UpsertFuture<'a> = WriteFut<'a>;
  type DeleteFuture<'a> = WriteFut<'a>;

  fn get_object<'a>(&'a self, persistence_id: &'a str) -> Self::GetFuture<'a> {
    self.inner.get_object(persistence_id)
  }

  fn upsert_object(&self, record: DurableStateRecord) -> Self::UpsertFuture<'_> {
    self.inner.upsert_object(record)
  }

  fn delete_object<'a>(&'a self, persistence_id: &'a str, expected_revision: Option<u64>) -> Self::DeleteFuture<'a> {
    if let Some(concurrent) = self.inject_on_first_delete.lock().unwrap().take() {
      let revision = concurrent.revision;
      *self.inner.state.lock().unwrap() = (Some(concurrent), revision);
    }
    self.inner.delete_object(persistence_id, expected_revision)
  }
}

#[test]
fn unchecked_delete_retries_on_race_and_emits_actually_deleted_tag() {
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  let store = RacingDeleteStore {
    inner: TestDurableStateStore { state: Mutex::new((Some(make_record(1, "tag-old")), 1)), ..Default::default() },
    inject_on_first_delete: Mutex::new(Some(make_record(2, "tag-race"))),
  };
  let mut coord = DurableStateCoordinator::new(PID.into());

  // First read sees rev 1 ("tag-old"), concurrent writer advances to rev 2 ("tag-race")
  // before CAS delete(Some(2)) runs; retry reads rev 2 and CAS-deletes rev 3 with "tag-race".
  let outcome = coord.execute_delete(&store, None, &waker, || Ok::<(), ()>(()));
  let DurableStateOutcome::Deleted { revision: 3, change } = outcome else {
    panic!("expected Deleted at revision 3, got {outcome:?}");
  };
  assert_eq!(change.tag, "tag-race");
  assert_eq!(change.timestamp_millis, 102);
  assert_eq!(coord.current_state(), (None, 3));
}

#[test]
fn timeout_fence_requires_write_completion_before_read_can_settle() {
  let store = TestDurableStateStore::default();
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  let mut coord = DurableStateCoordinator::new(PID.into());

  assert!(matches!(
    coord.execute_upsert(&store, make_record(1, "v1"), &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Upserted { revision: 1, .. }
  ));

  // Start an unchecked delete and time it out while the remote delete remains in flight.
  let (d_inc, d_req, checked) = coord.prepare_delete(None).unwrap();
  assert_eq!(checked, None);
  assert_eq!(
    coord.on_write_timeout(d_inc, d_req),
    DurableStateOutcome::UncertainTimeout { incarnation: d_inc, request_id: d_req }
  );
  assert!(coord.is_write_completion_pending());
  assert!(coord.is_settlement_required());

  // Reading the old revision while the timed-out delete is still outstanding must NOT clear the fence.
  assert_eq!(
    coord.execute_get(&store, &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Loaded { record: Some(make_record(1, "v1")), revision: 1 }
  );
  assert!(coord.is_write_completion_pending());
  assert!(coord.is_settlement_required());
  assert!(matches!(coord.prepare_upsert(make_record(2, "v2")), Err(DurableStateError::Unavailable(_))));

  // Even a read started before completion is invalidated once completion/barrier arrives.
  let (stale_g_inc, stale_g_req) = coord.begin_get();
  // Remote unchecked delete now commits AFTER the read.
  assert_eq!(dispatch_delete_object(&store, PID, None, &waker, || Ok::<(), ()>(())).unwrap(), Ok(()));
  coord.confirm_write_settled();
  assert!(!coord.is_write_completion_pending());
  assert!(coord.is_settlement_required());
  assert_eq!(
    coord.on_get_result(stale_g_inc, stale_g_req, Ok((Some(make_record(1, "v1")), 1))),
    DurableStateOutcome::StaleResultIgnored { incarnation: stale_g_inc, request_id: stale_g_req }
  );
  assert!(matches!(coord.prepare_upsert(make_record(2, "v2")), Err(DurableStateError::Unavailable(_))));

  // A fresh reconciling read after completion observes tombstone rev 2 and releases the fence.
  assert_eq!(
    coord.execute_get(&store, &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Loaded { record: None, revision: 2 }
  );
  assert!(!coord.is_settlement_required());
  assert!(matches!(
    coord.execute_upsert(&store, make_record(3, "v3"), &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Upserted { revision: 3, .. }
  ));

  // Ambiguous store IoFailure on an active write also requires completion barrier + reconciling read.
  let (w_inc, w_req, _) = coord.prepare_upsert(make_record(4, "v4")).unwrap();
  assert!(matches!(
    coord.on_write_result(w_inc, w_req, Err(DurableStateError::IoFailure("socket timeout".into()))),
    DurableStateOutcome::StoreFailed(DurableStateError::IoFailure(_))
  ));
  assert!(coord.is_write_completion_pending());
  assert!(coord.is_settlement_required());
  let _ = coord.execute_get(&store, &waker, || Ok::<(), ()>(()));
  assert!(coord.is_write_completion_pending());
  coord.confirm_write_settled();
  assert!(!coord.is_write_completion_pending());
  assert!(coord.is_settlement_required());
  let _ = coord.execute_get(&store, &waker, || Ok::<(), ()>(()));
  assert!(!coord.is_settlement_required());

  // Late non-ambiguous callback after incarnation change settles write completion without mutating state,
  // while an ambiguous late IoFailure keeps completion pending until confirm_write_settled().
  let (w2_inc, w2_req, _) = coord.prepare_upsert(make_record(4, "v4")).unwrap();
  let _ = coord.begin_new_incarnation();
  assert!(coord.is_write_completion_pending());
  assert_eq!(
    coord.on_write_result(w2_inc, w2_req, Err(DurableStateError::IoFailure("late io".into()))),
    DurableStateOutcome::StaleResultIgnored { incarnation: w2_inc, request_id: w2_req }
  );
  assert!(coord.is_write_completion_pending());
  coord.confirm_write_settled();
  assert!(!coord.is_write_completion_pending());
  let _ = coord.execute_get(&store, &waker, || Ok::<(), ()>(()));
  assert!(!coord.is_settlement_required());
}

#[test]
fn deferred_write_callback_preserves_newer_observed_state() {
  let store = TestDurableStateStore::default();
  let signal = Arc::new(WakeCounter::default());
  let waker = Waker::from(signal);
  let mut coord = DurableStateCoordinator::new(PID.into());

  // 1. Upsert at rev 1 commits in the store before its completion callback arrives.
  let (w1_inc, w1_req, rec1) = coord.prepare_upsert(make_record(1, "v1")).unwrap();
  assert_eq!(dispatch_upsert_object(&store, rec1, &waker, || Ok::<(), ()>(())).unwrap(), Ok(()));

  // Another coordinator commits rev 2, and begin_get/on_get_result observes rev 2 while pending_write is still set.
  let rec2 = make_record(2, "v2");
  assert_eq!(dispatch_upsert_object(&store, rec2.clone(), &waker, || Ok::<(), ()>(())).unwrap(), Ok(()));
  let (g_inc, g_req) = coord.begin_get();
  let loaded = dispatch_get_object(&store, PID, &waker, || Ok::<(), ()>(())).unwrap();
  assert_eq!(
    coord.on_get_result(g_inc, g_req, loaded),
    DurableStateOutcome::Loaded { record: Some(rec2.clone()), revision: 2 }
  );

  // Delivering the late rev-1 callback must emit rev-1 Upserted without regressing current_state().
  let outcome = coord.on_write_result(w1_inc, w1_req, Ok(()));
  let DurableStateOutcome::Upserted { revision: 1, change } = outcome else {
    panic!("expected Upserted at rev 1, got {outcome:?}");
  };
  assert_eq!(change.tag, "v1");
  assert_eq!(coord.current_state(), (Some(&rec2), 2));
  assert_eq!(coord.next_revision(), Some(3));

  // Next locally valid upsert at rev 3 succeeds cleanly.
  assert!(matches!(
    coord.execute_upsert(&store, make_record(3, "v3"), &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Upserted { revision: 3, .. }
  ));

  // 2. Checked delete at rev 4 commits before callback; external writer upserts rev 5 and get observes rev 5.
  let (d4_inc, d4_req, checked) = coord.prepare_delete(Some(4)).unwrap();
  assert_eq!(dispatch_delete_object(&store, PID, checked, &waker, || Ok::<(), ()>(())).unwrap(), Ok(()));
  let rec5 = make_record(5, "v5");
  assert_eq!(dispatch_upsert_object(&store, rec5.clone(), &waker, || Ok::<(), ()>(())).unwrap(), Ok(()));
  let (g2_inc, g2_req) = coord.begin_get();
  let loaded5 = dispatch_get_object(&store, PID, &waker, || Ok::<(), ()>(())).unwrap();
  assert_eq!(
    coord.on_get_result(g2_inc, g2_req, loaded5),
    DurableStateOutcome::Loaded { record: Some(rec5.clone()), revision: 5 }
  );

  // Late rev-4 delete callback must preserve observed rev-5 state.
  let del_outcome = coord.on_write_result(d4_inc, d4_req, Ok(()));
  let DurableStateOutcome::Deleted { revision: 4, change } = del_outcome else {
    panic!("expected Deleted at rev 4, got {del_outcome:?}");
  };
  assert_eq!(change.tag, "v3");
  assert_eq!(coord.current_state(), (Some(&rec5), 5));
  assert!(matches!(
    coord.execute_upsert(&store, make_record(6, "v6"), &waker, || Ok::<(), ()>(())),
    DurableStateOutcome::Upserted { revision: 6, .. }
  ));
}

#[test]
fn unchecked_delete_reconciliation_failures_require_settlement() {
  let mut coord = DurableStateCoordinator::new(PID.into());

  // Completing an unchecked delete via on_write_result(Ok(())) never predicts a revision.
  let (inc, req, checked) = coord.prepare_delete(None).unwrap();
  assert_eq!(checked, None);
  assert!(matches!(
    coord.on_write_result(inc, req, Ok(())),
    DurableStateOutcome::StoreFailed(DurableStateError::Unavailable(_))
  ));
  assert!(coord.is_settlement_required());
  assert!(!coord.is_write_completion_pending());
  assert_eq!(coord.revision(), 0);

  let (g_inc, g_req) = coord.begin_get();
  assert!(matches!(coord.on_get_result(g_inc, g_req, Ok((None, 2))), DurableStateOutcome::Loaded { revision: 2, .. }));

  // Unchecked delete removing an unseen revision (actual_rev != expected_next) refuses to emit
  // stale/empty tag metadata and requires a reconciling read.
  let (inc, req, _) = coord.prepare_delete(None).unwrap();
  assert!(matches!(
    coord.on_unchecked_delete_reconciled(inc, req, Ok((None, 4))),
    DurableStateOutcome::StoreFailed(DurableStateError::Unavailable(_))
  ));
  assert!(coord.is_settlement_required());
  assert_eq!(coord.revision(), 2);

  let (g_inc, g_req) = coord.begin_get();
  assert!(matches!(
    coord.on_get_result(g_inc, g_req, Ok((Some(make_record(4, "race")), 4))),
    DurableStateOutcome::Loaded { revision: 4, .. }
  ));

  // Matching tombstone revision proves cached record was deleted and emits its exact tag/timestamp.
  let (inc, req, _) = coord.prepare_delete(None).unwrap();
  let matched = coord.on_unchecked_delete_reconciled(inc, req, Ok((None, 5)));
  let DurableStateOutcome::Deleted { revision: 5, change } = matched else {
    panic!("expected Deleted at revision 5, got {matched:?}");
  };
  assert_eq!(change.tag, "race");
  assert_eq!(change.timestamp_millis, 104);
  assert!(!coord.is_settlement_required());

  // Tombstone overwritten by a concurrent upsert before reconciliation forces settlement.
  let (inc, req, _) = coord.prepare_delete(None).unwrap();
  assert!(matches!(
    coord.on_unchecked_delete_reconciled(inc, req, Ok((Some(make_record(7, "race-2")), 7))),
    DurableStateOutcome::StoreFailed(DurableStateError::Unavailable(_))
  ));
  assert!(coord.is_settlement_required());
  assert_eq!(coord.revision(), 5);

  let (g_inc, g_req) = coord.begin_get();
  assert!(matches!(
    coord.on_get_result(g_inc, g_req, Ok((Some(make_record(7, "race-2")), 7))),
    DurableStateOutcome::Loaded { revision: 7, .. }
  ));

  // Read error during reconciliation also forces settlement.
  let (inc, req, _) = coord.prepare_delete(None).unwrap();
  assert!(matches!(
    coord.on_unchecked_delete_reconciled(inc, req, Err(DurableStateError::IoFailure("io".into()))),
    DurableStateOutcome::StoreFailed(DurableStateError::IoFailure(_))
  ));
  assert!(coord.is_settlement_required());

  // Stale or wrong-kind reconciliation reply is ignored without cancelling an active upsert.
  let (g_inc, g_req) = coord.begin_get();
  let _ = coord.on_get_result(g_inc, g_req, Ok((None, 8)));
  let (u_inc, u_req, _) = coord.prepare_upsert(make_record(9, "ok")).unwrap();
  assert_eq!(
    coord.on_unchecked_delete_reconciled(u_inc, u_req, Ok((None, 9))),
    DurableStateOutcome::StaleResultIgnored { incarnation: u_inc, request_id: u_req }
  );
  assert!(matches!(coord.on_write_result(u_inc, u_req, Ok(())), DurableStateOutcome::Upserted { revision: 9, .. }));
}

#[test]
fn at_least_once_delivery_validates_snapshots_and_preserves_continuity() {
  let policy = RedeliveryPolicy::new(10, 2, 2);
  let mut sender: AtLeastOnceDelivery<String, String> = AtLeastOnceDelivery::new(2, policy);
  assert!(sender.complete_recovery(0).redeliveries.is_empty());
  assert_eq!(sender.window().max_unconfirmed(), 2);
  assert_eq!(sender.policy(), policy);

  let d1 = sender.deliver("a".into(), |id| format!("p-{id}"), 0).unwrap().expect("sent");
  let d2 = sender.deliver("b".into(), |id| format!("p-{id}"), 0).unwrap().expect("sent");
  assert_eq!((d1.delivery_id, d2.delivery_id), (1, 2));
  assert_eq!(
    sender.deliver("c".into(), |id| format!("p-{id}"), 0),
    Err(DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed: 2 })
  );
  assert!(format!("{}", DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed: 2 }).contains("2"));
  assert!(!format!("{}", DeliveryError::DeliveryIdExhausted).is_empty());

  assert!(sender.confirm_delivery(1));
  assert!(!sender.confirm_delivery(1));

  let snap = sender.get_delivery_snapshot();
  let mut restored: AtLeastOnceDelivery<String, String> = AtLeastOnceDelivery::new(2, policy);
  restored.set_delivery_snapshot(snap);
  assert_eq!(restored.complete_recovery(100).redeliveries.len(), 1);
  assert_eq!(restored.last_delivery_id(), 2);
  assert_eq!(restored.unconfirmed_ids(), vec![2]);
  let d3 = restored.deliver("c".into(), |id| format!("p-{id}"), 100).unwrap().expect("sent");
  assert_eq!(d3.delivery_id, 3);

  // Follow Pekko (`AtLeastOnceDelivery.scala:371-377`): restore snapshots with id 0, id > current,
  // and duplicate ids (keeping the last entry).
  let raw_zero = DeliverySnapshot {
    current_delivery_id: 2,
    unconfirmed_deliveries: DropOneByOne(vec![
      UnconfirmedDelivery { delivery_id: 0, destination: "a".into(), message: "x".into() },
      UnconfirmedDelivery { delivery_id: 3, destination: "b".into(), message: "first".into() },
      UnconfirmedDelivery { delivery_id: 3, destination: "c".into(), message: "last".into() },
    ]),
  };
  restored.set_delivery_snapshot(raw_zero);
  assert_eq!(restored.last_delivery_id(), 2);
  assert_eq!(restored.unconfirmed_ids(), vec![0, 3]);
  assert_eq!(restored.number_of_unconfirmed(), 2);
  let sent = restored.on_redeliver_tick(100);
  assert_eq!(sent.redeliveries.len(), 2);
  assert_eq!(sent.redeliveries[1].message, "last");
  assert!(restored.confirm_delivery(0));
  assert!(restored.confirm_delivery(3));
  assert_eq!(restored.number_of_unconfirmed(), 0);
}

#[test]
fn at_least_once_delivery_redelivers_overdue_by_id() {
  let ids = |sent: &[UnconfirmedDelivery<String, String>]| sent.iter().map(|d| d.delivery_id).collect::<Vec<_>>();
  // interval=5, burst=1, warn_after_attempts=2: ID 2 waits while ID 1 is overdue at each tick.
  let mut sender: AtLeastOnceDelivery<String, String> = AtLeastOnceDelivery::new(4, RedeliveryPolicy::new(5, 1, 2));
  sender.complete_recovery(0);
  assert_eq!(sender.deliver("dest-1".into(), |id| format!("m-{id}"), 0).unwrap().expect("sent").delivery_id, 1);
  assert_eq!(sender.deliver("dest-2".into(), |id| format!("m-{id}"), 0).unwrap().expect("sent").delivery_id, 2);
  // Warnings fire only once per delivery, when it has been sent warn_after_attempts times.
  for (now, redelivered, warned) in [(5, 1, false), (10, 1, true), (15, 1, false), (16, 2, false)] {
    let tick = sender.on_redeliver_tick(now);
    assert_eq!(ids(&tick.redeliveries), [redelivered], "at {now}");
    assert_eq!(ids(&tick.warnings), if warned { vec![redelivered] } else { vec![] }, "at {now}");
  }
  assert!(sender.confirm_delivery(1));
  let tick_21 = sender.on_redeliver_tick(21);
  assert_eq!((ids(&tick_21.redeliveries), ids(&tick_21.warnings)), (vec![2], vec![2]));

  // Multi-entry burst (burst=2 over 3 overdue deliveries).
  let mut burst_sender: AtLeastOnceDelivery<String, String> =
    AtLeastOnceDelivery::new(4, RedeliveryPolicy::new(5, 2, 3));
  burst_sender.complete_recovery(0);
  for idx in 1..=3 {
    assert_eq!(
      burst_sender.deliver(format!("d-{idx}"), |id| format!("m-{id}"), 0).unwrap().expect("sent").delivery_id,
      idx
    );
  }
  for (now, redelivered) in [(5, vec![1, 2]), (10, vec![1, 2]), (11, vec![3]), (15, vec![1, 2]), (16, vec![3])] {
    assert_eq!(ids(&burst_sender.on_redeliver_tick(now).redeliveries), redelivered, "at {now}");
  }

  // Zero burst limit emits nothing.
  let mut zero_burst: AtLeastOnceDelivery<String, String> = AtLeastOnceDelivery::new(2, RedeliveryPolicy::new(5, 0, 1));
  zero_burst.deliver("dest".into(), |id| format!("m-{id}"), 0).unwrap();
  assert!(zero_burst.complete_recovery(0).redeliveries.is_empty());
  let empty_tick = zero_burst.on_redeliver_tick(10);
  assert!(empty_tick.redeliveries.is_empty());
  assert!(empty_tick.warnings.is_empty());
}

#[test]
fn every_observed_field_is_compared() {
  let observed = serde_json::to_value(observe(&new_driver())).expect("a state");
  assert_eq!(observed.as_object().expect("named fields").len(), 28);
}
