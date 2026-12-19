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

//! Replay durable state operations on typed stores and through registry dispatch.

mod support {
  mod port_route;

  pub(super) use port_route::{routes, Route, Signal};
}

use std::{
  collections::BTreeMap,
  future::Future,
  pin::Pin,
  sync::{atomic::Ordering, Arc},
  task::{Context, Poll, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  read_journal::ReadJournalPort,
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedSnapshotStore},
  PersistencePluginId, PersistencePluginRegistry,
};
use serde::{Deserialize, Serialize};
use support::{routes, Route, Signal};

const ID: &str = "cart";

fn record(revision: u64, tag: &str) -> DurableStateRecord {
  DurableStateRecord {
    persistence_id: ID.into(),
    revision,
    payload: revision.to_le_bytes().to_vec(),
    serializer_id: 3,
    manifest: "items".into(),
    tag: tag.into(),
    timestamp_millis: 25,
  }
}

#[derive(Default)]
struct Store {
  stored: Option<DurableStateRecord>,
  revision: u64,
  deferred: bool,
}

struct Read<'a> {
  store: &'a Store,
  id: &'a str,
  pending: bool,
}

impl Future for Read<'_> {
  type Output = Result<(Option<DurableStateRecord>, u64), DurableStateError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.pending {
      self.pending = false;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    assert_eq!(self.id, ID, "read.persistence_id");
    Poll::Ready(Ok((self.store.stored.clone(), self.store.revision)))
  }
}

enum Mutation<'a> {
  Upsert(DurableStateRecord),
  Delete(&'a str, Option<u64>),
}

struct Write<'a> {
  store: &'a mut Store,
  mutation: Option<Mutation<'a>>,
  pending: bool,
}

impl Future for Write<'_> {
  type Output = Result<(), DurableStateError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.pending {
      self.pending = false;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    let (proposed, value) = match self.mutation.take().expect("write polled after completion") {
      | Mutation::Upsert(row) => {
        assert_eq!(row.persistence_id, ID, "upsert.persistence_id");
        (Some(row.revision), Some(row))
      },
      | Mutation::Delete(id, revision) => {
        assert_eq!(id, ID, "delete.persistence_id");
        (revision, None)
      },
    };
    let expected = self.store.revision.checked_add(1).expect("bounded revision");
    if let Some(actual) = proposed.filter(|revision| *revision != expected) {
      return Poll::Ready(Err(DurableStateError::RevisionConflict { expected, actual }));
    }
    self.store.revision = expected;
    self.store.stored = value;
    Poll::Ready(Ok(()))
  }
}

impl DurableStateStorePort for Store {
  type GetFuture<'a> = Read<'a>;
  type UpsertFuture<'a> = Write<'a>;
  type DeleteFuture<'a> = Write<'a>;

  fn get_object<'a>(&'a self, id: &'a str) -> Read<'a> {
    Read { store: self, id, pending: self.deferred }
  }

  fn upsert_object(&mut self, row: DurableStateRecord) -> Write<'_> {
    Write { pending: self.deferred, store: self, mutation: Some(Mutation::Upsert(row)) }
  }

  fn delete_object<'a>(&'a mut self, id: &'a str, revision: Option<u64>) -> Write<'a> {
    Write { pending: self.deferred, store: self, mutation: Some(Mutation::Delete(id, revision)) }
  }
}

impl PersistencePluginRegistry for Store {
  fn durable_state_store(&mut self, id: &PersistencePluginId) -> Option<&mut dyn ErasedDurableStateStore> {
    (id.as_str() == "state").then_some(self)
  }

  fn journal(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedJournal> {
    None
  }

  fn snapshot_store(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedSnapshotStore> {
    None
  }

  fn read_journal(&self, _: &PersistencePluginId) -> Option<&dyn ReadJournalPort> {
    None
  }
}

fn lookup(registry: &mut dyn PersistencePluginRegistry) -> &mut dyn ErasedDurableStateStore {
  registry.durable_state_store(&PersistencePluginId::new("state").unwrap()).unwrap()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Step {
  action: String,
  proposed: i64,
  input_tag: String,
  #[serde(flatten)]
  output: Output,
}

#[derive(Deserialize, Serialize)]
struct Output {
  revision: u64,
  tag: String,
  result: String,
  expected: u64,
}

fn observe(row: Option<&DurableStateRecord>, revision: u64, result: &str, expected: u64) -> Output {
  let tag = match row {
    | Some(value) => {
      assert_eq!(*value, record(revision, &value.tag), "stored.record");
      value.tag.clone()
    },
    | None => String::new(),
  };
  Output { revision, tag, result: result.into(), expected }
}

impl Route {
  fn read(self, store: &mut Store, id: &str) -> Output {
    let (row, revision) =
      if self.registry { self.run(lookup(store).get_object_erased(id)) } else { self.run(store.get_object(id)) }
        .expect("read.result");
    let result = match &row {
      | Some(_) => "found",
      | None if revision == 0 => "missing",
      | None => "deleted",
    };
    observe(row.as_ref(), revision, result, 0)
  }

  fn call(self, store: &mut Store, step: &Step) -> Output {
    let id = String::from(ID);
    let result = match step.action.as_str() {
      | "init" => return observe(store.stored.as_ref(), store.revision, "idle", 0),
      | "read" => return self.read(store, &id),
      | name if name == format!("upsert({}, {:?})", step.proposed, step.input_tag) => {
        let row = record(u64::try_from(step.proposed).unwrap(), &step.input_tag);
        if self.registry {
          self.run(lookup(store).upsert_object_erased(row))
        } else {
          self.run(store.upsert_object(row))
        }
      },
      | name if name == format!("delete({})", step.proposed) => {
        let revision = match step.proposed {
          | -1 => None,
          | n => Some(u64::try_from(n).unwrap()),
        };
        if self.registry {
          self.run(lookup(store).delete_object_erased(&id, revision))
        } else {
          self.run(store.delete_object(&id, revision))
        }
      },
      | other => panic!("unknown stimulus {other}"),
    };
    let (status, expected) = match result {
      | Ok(()) => ("ok", 0),
      | Err(DurableStateError::RevisionConflict { expected, actual }) => {
        assert_eq!(actual, u64::try_from(step.proposed).unwrap(), "conflict.actual");
        ("conflict", expected)
      },
      | Err(other) => panic!("unexpected store failure {other}"),
    };
    observe(store.stored.as_ref(), store.revision, status, expected)
  }
}

fn replay(json: &str, route: Route) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  for (name, steps) in runs {
    let mut store = Store { deferred: route.deferred, ..Store::default() };
    for (index, step) in steps.iter().enumerate() {
      let actual = serde_json::to_value(route.call(&mut store, step)).unwrap();
      let expected = serde_json::to_value(&step.output).unwrap();
      for (field, want) in expected.as_object().unwrap() {
        let got = &actual[field];
        if want != got {
          let action = step.action.split('(').next().unwrap();
          return Err(format!("{name} step {index} {action}.{field}: expected {want}, got {got}"));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn state_replays_all_runs() {
  let traces = include_str!("persistence_state_port_traces.json");
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 6);
  for route in routes() {
    assert_eq!(replay(traces, route), Ok(()), "{route:?}");
  }
}

#[test]
fn state_rejects_broken_traces() {
  for route in routes() {
    assert_eq!(
      replay(include_str!("persistence_state_port_BugAdvanceConflict_traces.json"), route),
      Err("staleTest step 2 upsert.revision: expected 2, got 1".into()),
      "{route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_state_port_BugDropTag_traces.json"), route),
      Err(r#"taggedTest step 2 upsert.tag: expected "", got "red""#.into()),
      "{route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_state_port_BugLostTombstone_traces.json"), route),
      Err(r#"checkedTest step 4 read.result: expected "missing", got "deleted""#.into()),
      "{route:?}"
    );
  }
}

#[test]
fn unpolled_and_interrupted_operations_leave_the_test_store_unchanged() {
  let mut store = Store { stored: Some(record(1, "red")), revision: 1, deferred: true };
  drop(lookup(&mut store).upsert_object_erased(record(2, "blue")));
  drop(lookup(&mut store).delete_object_erased(ID, None));
  let pending = lookup(&mut store).delete_object_erased(ID, Some(2));
  let signal = Arc::new(Signal::default());
  let waker = Waker::from(signal.clone());
  assert_eq!(drive(pending, &waker, || Err("stop")), Err("stop"));
  assert_eq!(signal.0.load(Ordering::Relaxed), 1);
  assert_eq!(store.stored, Some(record(1, "red")));
  assert_eq!(store.revision, 1);
}
