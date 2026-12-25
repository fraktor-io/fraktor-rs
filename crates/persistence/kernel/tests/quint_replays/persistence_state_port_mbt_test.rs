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

use std::{
  future::Future,
  pin::Pin,
  sync::{atomic::Ordering, Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::{
  durable_state::{DurableStateError, DurableStateRecord, DurableStateStorePort},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_testkit_itf::replay::StepView;
use serde::{Deserialize, Serialize};

use crate::{
  all_routes::{AllRoutes, Subject},
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_route::{Route, Signal},
};

const SPEC: &str = "../port/specs/interface/persistence_state_port_contract.qnt";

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
  /// The stored record and its revision.
  state: Mutex<(Option<DurableStateRecord>, u64)>,
  deferred: bool,
}

impl Store {
  fn state(&self) -> (Option<DurableStateRecord>, u64) {
    self.state.lock().unwrap().clone()
  }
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
    Poll::Ready(Ok(self.store.state()))
  }
}

enum Mutation<'a> {
  Upsert(DurableStateRecord),
  Delete(&'a str, Option<u64>),
}

struct Write<'a> {
  store: &'a Store,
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
    let mut state = self.store.state.lock().unwrap();
    let expected = state.1.checked_add(1).expect("bounded revision");
    if let Some(actual) = proposed.filter(|revision| *revision != expected) {
      return Poll::Ready(Err(DurableStateError::RevisionConflict { expected, actual }));
    }
    *state = (value, expected);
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

  fn upsert_object(&self, row: DurableStateRecord) -> Write<'_> {
    Write { pending: self.deferred, store: self, mutation: Some(Mutation::Upsert(row)) }
  }

  fn delete_object<'a>(&'a self, id: &'a str, revision: Option<u64>) -> Write<'a> {
    Write { pending: self.deferred, store: self, mutation: Some(Mutation::Delete(id, revision)) }
  }
}

impl PersistencePluginRegistry for Store {
  fn durable_state_store(&self, id: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    (id.as_str() == "state").then_some(self)
  }

  fn journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    None
  }

  fn snapshot_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    None
  }

  fn read_journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    None
  }
}

fn lookup(registry: &dyn PersistencePluginRegistry) -> &dyn ErasedDurableStateStore {
  registry.durable_state_store(&PersistencePluginId::new("state").unwrap()).unwrap()
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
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
  fn read(self, store: &Store, id: &str) -> Output {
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

  fn call(self, store: &Store, step: &dyn StepView) -> Output {
    let id = String::from(ID);
    let (proposed, result) = match step.action_taken() {
      | "Init" => {
        let (stored, revision) = store.state();
        return observe(stored.as_ref(), revision, "idle", 0);
      },
      | "Read" => return self.read(store, &id),
      | "Upsert" => {
        let revision = pick(step, "rev");
        let row = record(revision, &pick::<String>(step, "value"));
        let result = if self.registry {
          self.run(lookup(store).upsert_object_erased(row))
        } else {
          self.run(store.upsert_object(row))
        };
        (Some(revision), result)
      },
      | "Delete" => {
        let revision = match pick::<i64>(step, "rev") {
          | -1 => None,
          | n => Some(u64::try_from(n).unwrap()),
        };
        let result = if self.registry {
          self.run(lookup(store).delete_object_erased(&id, revision))
        } else {
          self.run(store.delete_object(&id, revision))
        };
        (revision, result)
      },
      | other => panic!("unknown stimulus {other}"),
    };
    let (status, expected) = match result {
      | Ok(()) => ("ok", 0),
      | Err(DurableStateError::RevisionConflict { expected, actual }) => {
        assert_eq!(Some(actual), proposed, "conflict.actual");
        ("conflict", expected)
      },
      | Err(other) => panic!("unexpected store failure {other}"),
    };
    let (stored, revision) = store.state();
    observe(stored.as_ref(), revision, status, expected)
  }
}

impl Subject for Store {
  type Output = Output;
  type Route = Route;

  fn call(&mut self, route: Route, step: &dyn StepView) -> Output {
    route.call(self, step)
  }
}

fn stores() -> AllRoutes<Store> {
  AllRoutes::new(|route: Route| Store { deferred: route.deferred, ..Store::default() })
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn state_replays_all_runs() {
  let runs = [
    ("taggedTest", 5),
    ("staleTest", 4),
    ("gapTest", 3),
    ("checkedTest", 5),
    ("uncheckedTest", 4),
    ("recreateTest", 6),
  ];
  replay_mbt(SPEC, &runs, stores);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn state_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugAdvanceConflict",
      run: "staleTest",
      edits: &[("revision + 1 else revision", "revision + 1 else revision + 1")],
      violates: ("conflictPreservesRevision", "delete"),
      diverges: "staleTest step 2 Upsert.revision: expected 2, got 1",
    },
    Mutant {
      name: "BugDropTag",
      run: "taggedTest",
      edits: &[("if (allowed) value else tag", "if (allowed) \"\" else tag")],
      violates: ("storesTag", "upsert"),
      diverges: r#"taggedTest step 2 Upsert.tag: expected "", got "red""#,
    },
    Mutant {
      name: "BugLostTombstone",
      run: "checkedTest",
      edits: &[("else \"deleted\"", "else \"missing\"")],
      violates: ("absentOnlyAtZero", "read"),
      diverges: r#"checkedTest step 4 Read.result: expected "missing", got "deleted""#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, stores);
}

#[test]
fn unpolled_and_interrupted_operations_leave_the_test_store_unchanged() {
  let store = Store { state: Mutex::new((Some(record(1, "red")), 1)), deferred: true };
  drop(lookup(&store).upsert_object_erased(record(2, "blue")));
  drop(lookup(&store).delete_object_erased(ID, None));
  let pending = lookup(&store).delete_object_erased(ID, Some(2));
  let signal = Arc::new(Signal::default());
  let waker = Waker::from(signal.clone());
  assert_eq!(drive(pending, &waker, || Err("stop")), Err("stop"));
  assert_eq!(signal.0.load(Ordering::Relaxed), 1);
  assert_eq!(store.state(), (Some(record(1, "red")), 1));
}
