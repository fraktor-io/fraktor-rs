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
  collections::BTreeMap,
  future::Future,
  pin::{pin, Pin},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  task::{Context, Poll, Wake, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::{
  durable_state::DurableStateStorePort,
  read_journal::ReadJournalPort,
  registry::{ErasedJournal, ErasedSnapshotStore},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId, PersistencePluginRegistry, PortFuture,
};
use serde::{Deserialize, Serialize};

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
  rows: Vec<SnapshotRecord>,
  deferred: bool,
  fault: bool,
}

impl Store {
  fn new(deferred: bool) -> Self {
    Self { rows: vec![record(ID, 2, 20), record("other", 9, 90), record(ID, 2, 10)], deferred, fault: false }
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
    let selected = self
      .store
      .rows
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
  store: &'a mut Store,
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
    match self.change.take().expect("write polled after completion") {
      | Change::Save(row) => self.store.rows.push(row),
      | Change::Delete(id, seq, time) => {
        self
          .store
          .rows
          .retain(|r| r.persistence_id != id || r.sequence_nr != seq || time.is_some_and(|t| t != r.timestamp_millis));
      },
      | Change::DeleteMany(id, criteria) => {
        self.store.rows.retain(|r| r.persistence_id != id || !criteria.matches(r.sequence_nr, r.timestamp_millis));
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
  fn save_snapshot(&mut self, row: SnapshotRecord) -> Write<'_> {
    Write { pending: self.deferred, store: self, change: Some(Change::Save(row)) }
  }
  fn delete_snapshot<'a>(&'a mut self, id: &'a str, seq: u64, time: Option<u64>) -> Write<'a> {
    Write { pending: self.deferred, store: self, change: Some(Change::Delete(id, seq, time)) }
  }
  fn delete_snapshots<'a>(&'a mut self, id: &'a str, criteria: SnapshotSelection) -> Write<'a> {
    Write { pending: self.deferred, store: self, change: Some(Change::DeleteMany(id, criteria)) }
  }
}

impl PersistencePluginRegistry for Store {
  fn snapshot_store(&mut self, id: &PersistencePluginId) -> Option<&mut dyn ErasedSnapshotStore> {
    (id.as_str() == "snapshots").then_some(self)
  }
  fn journal(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedJournal> {
    None
  }
  fn durable_state_store(&self, _: &PersistencePluginId) -> Option<&dyn DurableStateStorePort> {
    None
  }
  fn read_journal(&self, _: &PersistencePluginId) -> Option<&dyn ReadJournalPort> {
    None
  }
}

fn lookup(registry: &mut dyn PersistencePluginRegistry) -> &mut dyn ErasedSnapshotStore {
  registry.snapshot_store(&PersistencePluginId::new("snapshots").unwrap()).unwrap()
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  request: String,
  #[serde(flatten)]
  expected: Observation,
}

#[derive(Debug, Deserialize, Serialize)]
struct Observation {
  rows: Rows,
  result: String,
  accepted: bool,
}

#[derive(Debug, Deserialize, Serialize)]
struct Rows {
  early: bool,
  late: bool,
  saved: bool,
}

impl Store {
  fn observed_rows(&self) -> Rows {
    let rows = Rows {
      early: self.rows.contains(&record(ID, 2, 10)),
      late: self.rows.contains(&record(ID, 2, 20)),
      saved: self.rows.contains(&record(ID, 3, 30)),
    };
    assert!(self.rows.contains(&record("other", 9, 90)), "unrelated snapshot");
    let count = [rows.early, rows.late, rows.saved].into_iter().filter(|present| *present).count();
    assert_eq!(self.rows.len(), count + 1, "unexpected snapshot");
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

#[derive(Default)]
struct Signal(AtomicUsize);

impl Wake for Signal {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

#[derive(Clone, Copy, Debug)]
struct Route {
  registry: bool,
  awaiting: bool,
  deferred: bool,
}

impl Route {
  fn run<F: PortFuture>(self, op: F) -> F::Output {
    let signal = Arc::new(Signal::default());
    let waker = Waker::from(signal.clone());
    let mut waits = 0;
    let wait = || {
      assert_eq!(signal.0.swap(0, Ordering::Relaxed), 1, "pending.wakes");
      waits += 1;
      Ok::<(), ()>(())
    };
    let result = if self.awaiting {
      let consumer = async {
        let output = op.await;
        assert_eq!(signal.0.load(Ordering::Relaxed), 0, "ready.wakes");
        output
      };
      drive(consumer, &waker, wait)
    } else {
      drive(op, &waker, wait)
    };
    assert_eq!(waits, usize::from(self.deferred), "operation.waits");
    result.unwrap()
  }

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

  fn change(self, store: &mut Store, id: &str, action: &str) -> String {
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

fn compare(name: &str, index: usize, step: &Step, observation: Observation) -> Result<(), String> {
  let actual = serde_json::to_value(observation).unwrap();
  let expected = serde_json::to_value(&step.expected).unwrap();
  for (field, want) in expected.as_object().unwrap() {
    let got = &actual[field];
    if want != got {
      let action = step.action.split('(').next().unwrap();
      return Err(format!("{name} step {index} {action}.{field}: expected {want}, got {got}"));
    }
  }
  Ok(())
}

fn interrupt_then_restart<F: PortFuture<Output = Loaded>>(
  route: Route,
  load: impl Fn(SnapshotSelection) -> F,
  on_timeout: impl FnOnce(&str) -> Result<(), String>,
) -> Result<(String, bool), String> {
  let mut first = pin!(load(SnapshotSelection::latest()));
  let signal = Arc::new(Signal::default());
  let waker = Waker::from(signal.clone());
  let timeout = drive(first.as_mut(), &waker, || Err("interrupted")).expect_err("timeout.result");
  assert_eq!(signal.0.load(Ordering::Relaxed), 1, "timeout.wakes");
  on_timeout(timeout)?;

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
  Ok((describe(current), accepted))
}

fn replay_run(name: &str, steps: &[Step], route: Route) -> Result<(), String> {
  let mut store = Store::new(route.deferred);
  let id = String::from(ID);
  let mut actions = steps.iter().enumerate().peekable();
  while let Some((index, step)) = actions.next() {
    let result = match step.action.as_str() {
      | "init" => "idle".into(),
      | "timeout" => {
        store.deferred = true;
        let rows = store.observed_rows();
        let on_timeout = |reason: &str| {
          compare(name, index, step, Observation { rows, result: reason.into(), accepted: false })?;
          if actions.peek().is_some_and(|(_, next)| next.action == "restart") {
            Ok(())
          } else {
            Err(format!("{name} step {index} timeout: expected restart"))
          }
        };
        let (result, accepted) = if route.registry {
          let selected: &dyn ErasedSnapshotStore = lookup(&mut store);
          interrupt_then_restart(route, |criteria| selected.load_snapshot_erased(&id, criteria), on_timeout)?
        } else {
          interrupt_then_restart(route, |criteria| store.load_snapshot(&id, criteria), on_timeout)?
        };
        let (at, restart) = actions.next().unwrap();
        compare(name, at, restart, Observation { rows: store.observed_rows(), result, accepted })?;
        continue;
      },
      | action if action == format!("load({:?})", step.request) => route.load(&mut store, &id, &step.request),
      | action if action == step.request => route.change(&mut store, &id, action),
      | other => panic!("unknown request {other}"),
    };
    compare(name, index, step, Observation { rows: store.observed_rows(), result, accepted: false })?;
  }
  Ok(())
}

fn replay(json: &str, route: Route) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  for (name, steps) in runs {
    replay_run(&name, &steps, route)?;
  }
  Ok(())
}

fn routes() -> impl Iterator<Item = Route> {
  [false, true].into_iter().flat_map(|registry| {
    [false, true]
      .into_iter()
      .flat_map(move |awaiting| [false, true].map(|deferred| Route { registry, awaiting, deferred }))
  })
}

#[test]
fn snapshot_replays_all_runs() {
  let traces = include_str!("persistence_snapshot_port_traces.json");
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 6);
  for route in routes() {
    assert_eq!(replay(traces, route), Ok(()), "{route:?}");
  }
}

#[test]
fn snapshot_rejects_broken_traces() {
  for route in routes() {
    assert_eq!(
      replay(include_str!("persistence_snapshot_port_BugHiddenFailure_traces.json"), route),
      Err(r#"failureTest step 2 load.result: expected "missing", got "io failure""#.into()),
      "{route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_snapshot_port_BugSkippedBound_traces.json"), route),
      Err(r#"newestTest step 4 load.result: expected "missing", got "2@20""#.into()),
      "{route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_snapshot_port_BugStaleResult_traces.json"), route),
      Err("restartTest step 2 restart.accepted: expected true, got false".into()),
      "{route:?}"
    );
  }
}

#[test]
fn unpolled_registry_operations_leave_snapshots_untouched() {
  let mut store = Store::new(true);
  let original = store.rows.clone();
  drop(lookup(&mut store).save_snapshot_erased(record(ID, 3, 30)));
  drop(lookup(&mut store).delete_snapshot_erased(ID, 2, Some(20)));
  drop(lookup(&mut store).delete_snapshots_erased(ID, SnapshotSelection::latest()));
  assert_eq!(store.rows, original);
}
