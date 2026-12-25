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

//! Replay snapshot calls through the kernel driver and the public plugin registry.

use std::{
  future::Future,
  pin::{pin, Pin},
  sync::{atomic::Ordering, Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::{
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry, PortFuture,
};
use fraktor_testkit_itf::replay::StepView;
use serde::{Deserialize, Serialize};

use crate::{
  all_routes::{AllRoutes, Subject},
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_route::{Route, Signal},
};

const SPEC: &str = "../port/specs/interface/persistence_snapshot_port_contract.qnt";

const ID: &str = "orders";
const BOUNDED: SnapshotSelection =
  SnapshotSelection { min_sequence_nr: 2, max_sequence_nr: 2, min_timestamp_millis: 20, max_timestamp_millis: 20 };

fn record(id: &str, seq: u64, time: u64) -> SnapshotRecord {
  SnapshotRecord {
    persistence_id: id.into(),
    sequence_nr: seq,
    timestamp_millis: time,
    payload: time.to_be_bytes().to_vec(),
    serializer_id: 7,
    manifest: "order".into(),
  }
}

struct Store {
  rows: Mutex<Vec<SnapshotRecord>>,
  deferred: bool,
  fault: bool,
}

impl Store {
  fn new(deferred: bool) -> Self {
    let rows = Mutex::new(vec![record(ID, 2, 20), record("other", 9, 90), record(ID, 2, 10)]);
    Self { rows, deferred, fault: false }
  }
}

type Loaded = Result<Option<SnapshotRecord>, SnapshotError>;

struct Load<'a> {
  store: &'a Store,
  id: &'a str,
  criteria: SnapshotSelection,
  pending: bool,
}

impl Future for Load<'_> {
  type Output = Loaded;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Loaded> {
    if self.pending {
      self.pending = false;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    assert_eq!(self.id, ID, "load.persistence_id");
    if self.store.fault {
      return Poll::Ready(Err(SnapshotError::IoFailure("disk".into())));
    }
    let rows = self.store.rows.lock().unwrap();
    let selected = rows
      .iter()
      .filter(|r| r.persistence_id == self.id && self.criteria.matches(r.sequence_nr, r.timestamp_millis))
      .max_by_key(|r| (r.sequence_nr, r.timestamp_millis));
    Poll::Ready(Ok(selected.cloned()))
  }
}

enum Change<'a> {
  Save(SnapshotRecord),
  Delete(&'a str, u64, Option<u64>),
  DeleteMany(&'a str, SnapshotSelection),
}

struct Write<'a> {
  store: &'a Store,
  change: Option<Change<'a>>,
  pending: bool,
}

impl Future for Write<'_> {
  type Output = Result<(), SnapshotError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.pending {
      self.pending = false;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    let change = self.change.take().expect("write polled after completion");
    let mut rows = self.store.rows.lock().unwrap();
    match change {
      | Change::Save(row) => rows.push(row),
      | Change::Delete(id, seq, time) => {
        rows
          .retain(|r| r.persistence_id != id || r.sequence_nr != seq || time.is_some_and(|t| t != r.timestamp_millis));
      },
      | Change::DeleteMany(id, criteria) => {
        rows.retain(|r| r.persistence_id != id || !criteria.matches(r.sequence_nr, r.timestamp_millis));
      },
    }
    Poll::Ready(Ok(()))
  }
}

impl SnapshotStorePort for Store {
  type LoadFuture<'a> = Load<'a>;
  type SaveFuture<'a> = Write<'a>;
  type DeleteFuture<'a> = Write<'a>;
  type DeleteManyFuture<'a> = Write<'a>;

  fn load_snapshot<'a>(&'a self, id: &'a str, criteria: SnapshotSelection) -> Load<'a> {
    Load { store: self, id, criteria, pending: self.deferred }
  }
  fn save_snapshot(&self, row: SnapshotRecord) -> Write<'_> {
    Write { pending: self.deferred, store: self, change: Some(Change::Save(row)) }
  }
  fn delete_snapshot<'a>(&'a self, id: &'a str, seq: u64, time: Option<u64>) -> Write<'a> {
    Write { pending: self.deferred, store: self, change: Some(Change::Delete(id, seq, time)) }
  }
  fn delete_snapshots<'a>(&'a self, id: &'a str, criteria: SnapshotSelection) -> Write<'a> {
    Write { pending: self.deferred, store: self, change: Some(Change::DeleteMany(id, criteria)) }
  }
}

impl PersistencePluginRegistry for Store {
  fn snapshot_store(&self, id: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    (id.as_str() == "snapshots").then_some(self)
  }
  fn journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    None
  }
  fn durable_state_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    None
  }
  fn read_journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    None
  }
}

fn lookup(registry: &dyn PersistencePluginRegistry) -> &dyn ErasedSnapshotStore {
  registry.snapshot_store(&PersistencePluginId::new("snapshots").unwrap()).unwrap()
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Observation {
  rows: Rows,
  result: String,
  accepted: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Rows {
  early: bool,
  late: bool,
  saved: bool,
}

impl Store {
  fn observed_rows(&self) -> Rows {
    let stored = self.rows.lock().unwrap();
    let rows = Rows {
      early: stored.contains(&record(ID, 2, 10)),
      late: stored.contains(&record(ID, 2, 20)),
      saved: stored.contains(&record(ID, 3, 30)),
    };
    assert!(stored.contains(&record("other", 9, 90)), "unrelated snapshot");
    let count = [rows.early, rows.late, rows.saved].into_iter().filter(|present| *present).count();
    assert_eq!(stored.len(), count + 1, "unexpected snapshot");
    rows
  }
}

fn describe(result: Loaded) -> String {
  match result {
    | Ok(Some(r)) => {
      assert_eq!(r, record(ID, r.sequence_nr, r.timestamp_millis), "load.record");
      format!("{}@{}", r.sequence_nr, r.timestamp_millis)
    },
    | Ok(None) => "missing".into(),
    | Err(SnapshotError::IoFailure(reason)) if &*reason == "disk" => "io failure".into(),
    | Err(other) => panic!("unexpected load error {other}"),
  }
}

impl Route {
  fn load(self, store: &mut Store, id: &str, request: &str) -> String {
    store.fault = request == "fault";
    let selection = match request {
      | "bounded" => BOUNDED,
      | "none" => SnapshotSelection::none(),
      | "latest" | "fault" => SnapshotSelection::latest(),
      | other => panic!("unknown selection {other}"),
    };
    let result = if self.registry {
      self.run(lookup(store).load_snapshot_erased(id, selection))
    } else {
      self.run(store.load_snapshot(id, selection))
    };
    describe(result)
  }

  fn change(self, store: &Store, id: &str, action: &str) -> String {
    let result = match action {
      | "save" => {
        let row = record(id, 3, 30);
        if self.registry {
          self.run(lookup(store).save_snapshot_erased(row))
        } else {
          self.run(store.save_snapshot(row))
        }
      },
      | "exact" | "sequence" => {
        let time = (action == "exact").then_some(20);
        if self.registry {
          self.run(lookup(store).delete_snapshot_erased(id, 2, time))
        } else {
          self.run(store.delete_snapshot(id, 2, time))
        }
      },
      | "criteria" => {
        let bounds = SnapshotSelection { max_sequence_nr: 3, max_timestamp_millis: 30, ..BOUNDED };
        if self.registry {
          self.run(lookup(store).delete_snapshots_erased(id, bounds))
        } else {
          self.run(store.delete_snapshots(id, bounds))
        }
      },
      | other => panic!("unknown mutation {other}"),
    };
    result.expect("snapshot mutation");
    "ok".into()
  }
}

fn interrupt_then_restart<F: PortFuture<Output = Loaded>>(
  route: Route,
  load: impl Fn(SnapshotSelection) -> F,
) -> (String, String, bool) {
  let mut first = pin!(load(SnapshotSelection::latest()));
  let signal = Arc::new(Signal::default());
  let waker = Waker::from(signal.clone());
  let timeout = drive(first.as_mut(), &waker, || Err("interrupted")).expect_err("timeout.result");
  assert_eq!(signal.0.load(Ordering::Relaxed), 1, "timeout.wakes");

  // Keep the interrupted operation pinned until the second load has suspended.
  let mut next = pin!(load(SnapshotSelection::none()));
  let next_signal = Arc::new(Signal::default());
  let next_waker = Waker::from(next_signal.clone());
  assert!(next.as_mut().poll(&mut Context::from_waker(&next_waker)).is_pending(), "restart.poll");
  assert_eq!(next_signal.0.load(Ordering::Relaxed), 1, "restart.wakes");
  let resume = Route { deferred: false, ..route };
  let late = resume.run(first);
  assert_eq!(late, Ok(Some(record(ID, 2, 20))), "timeout.late");
  let current = resume.run(next);
  let accepted = current == late;
  (timeout.into(), describe(current), accepted)
}

struct Subjected {
  store: Store,
  /// What the load after the interrupted one gave, until the restart is replayed.
  restarted: Option<Observation>,
}

impl Subjected {
  fn new(route: Route) -> Self {
    Self { store: Store::new(route.deferred), restarted: None }
  }

  /// Interrupts a load and starts the next one while the first is still pinned. The spec allows
  /// only a restart after a timeout, so both run here and the restart is compared at its own step.
  fn time_out(&mut self, route: Route, id: &str) -> Observation {
    let store = &mut self.store;
    store.deferred = true;
    let rows = store.observed_rows();
    let (timeout, result, accepted) = if route.registry {
      let selected: &dyn ErasedSnapshotStore = lookup(store);
      interrupt_then_restart(route, |criteria| selected.load_snapshot_erased(id, criteria))
    } else {
      interrupt_then_restart(route, |criteria| store.load_snapshot(id, criteria))
    };
    self.restarted = Some(Observation { rows: store.observed_rows(), result, accepted });
    Observation { rows, result: timeout, accepted: false }
  }
}

impl Subject for Subjected {
  type Output = Observation;
  type Route = Route;

  fn call(&mut self, route: Route, step: &dyn StepView) -> Observation {
    let id = String::from(ID);
    let store = &mut self.store;
    let result = match step.action_taken() {
      | "Init" => "idle".into(),
      | "Timeout" => return self.time_out(route, &id),
      | "Restart" => return self.restarted.take().expect("a restart follows a timeout"),
      | "Load" => route.load(store, &id, &pick::<String>(step, "which")),
      | "Save" => route.change(store, &id, "save"),
      | "Exact" => route.change(store, &id, "exact"),
      | "Sequence" => route.change(store, &id, "sequence"),
      | "Criteria" => route.change(store, &id, "criteria"),
      | other => panic!("unknown request {other}"),
    };
    Observation { rows: store.observed_rows(), result, accepted: false }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn snapshot_replays_all_runs() {
  let runs = [
    ("newestTest", 5),
    ("exactTest", 4),
    ("sequenceTest", 3),
    ("criteriaTest", 4),
    ("failureTest", 3),
    ("restartTest", 3),
  ];
  replay_mbt(SPEC, &runs, || AllRoutes::new(Subjected::new));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn snapshot_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugHiddenFailure",
      run: "failureTest",
      edits: &[(r#"if (which == "fault") "io failure""#, r#"if (which == "fault") "missing""#)],
      violates: ("failureIsDistinct", "load"),
      diverges: r#"failureTest step 2 Load.result: expected "missing", got "io failure""#,
    },
    Mutant {
      name: "BugSkippedBound",
      run: "newestTest",
      edits: &[(r#"if (r.late) "2@20" else "missing""#, r#""missing""#)],
      violates: ("boundedMatch", "load"),
      diverges: r#"newestTest step 4 Load.result: expected "missing", got "2@20""#,
    },
    Mutant {
      name: "BugStaleResult",
      run: "restartTest",
      edits: &[(r#"result' = "missing", accepted' = false"#, r#"result' = "missing", accepted' = true"#)],
      violates: ("noStaleResult", "restart"),
      diverges: "restartTest step 2 Restart.accepted: expected true, got false",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, || AllRoutes::new(Subjected::new));
}

#[test]
fn unpolled_registry_operations_leave_snapshots_untouched() {
  let store = Store::new(true);
  let original = store.rows.lock().unwrap().clone();
  drop(lookup(&store).save_snapshot_erased(record(ID, 3, 30)));
  drop(lookup(&store).delete_snapshot_erased(ID, 2, Some(20)));
  drop(lookup(&store).delete_snapshots_erased(ID, SnapshotSelection::latest()));
  assert_eq!(*store.rows.lock().unwrap(), original);
}
