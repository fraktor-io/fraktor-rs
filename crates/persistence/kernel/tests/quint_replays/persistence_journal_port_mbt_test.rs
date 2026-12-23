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

//! Replay the journal interface through the kernel driver and the public registry.

use std::{
  future::{ready, Future, Ready},
  marker::PhantomPinned,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Wake, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::{
  journal::{
    JournalError, JournalPort, JournalRecord, JournalWriteBatch, ReplayFailure, ReplayRead, ReplayResult, WriteResult,
  },
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  PersistencePluginId, PersistencePluginRegistry, PortFuture,
};
use quint_connect::Step;
use serde::{Deserialize, Serialize};

use crate::{
  all_routes::{AllRoutes, Routes, Subject},
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "../port/specs/persistence_journal_port.qnt";

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Output {
  raw_rows: Vec<String>,
  prefix: Vec<String>,
  batch_results: Vec<String>,
  status: String,
}

fn record(sequence_nr: u64, writer: &str, deleted: bool) -> JournalRecord {
  JournalRecord {
    persistence_id: "p-1".into(),
    sequence_nr,
    writer_uuid: writer.into(),
    deleted,
    payload: Vec::new(),
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    timestamp_millis: 0,
    tags: Vec::new(),
  }
}

struct Store {
  rows: Vec<JournalRecord>,
  fault: Option<usize>,
  offline: bool,
  polls: AtomicUsize,
  write_polls: AtomicUsize,
  deletion: Mutex<Option<(String, u64)>>,
}

struct Read<'a> {
  store: &'a Store,
  request: ReplayRead<'a>,
  started: AtomicBool,
  _pin: PhantomPinned,
}

impl Future for Read<'_> {
  type Output = ReplayResult;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<ReplayResult> {
    self.store.polls.fetch_add(1, Ordering::Relaxed);
    if self.request.max == 0 || self.request.from_sequence_nr > self.request.to_sequence_nr {
      return Poll::Ready(Ok(Vec::new()));
    }
    if !self.started.swap(true, Ordering::Relaxed) {
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    let q = self.request;
    assert_eq!((q.persistence_id, q.session_id, q.batch_id), ("p-1", 7, 9), "read identity");
    assert_eq!((q.from_sequence_nr, q.to_sequence_nr), (1, 2), "read range");
    let range = q.from_sequence_nr..=q.to_sequence_nr;
    let rows = self
      .store
      .rows
      .iter()
      .filter(|r| r.persistence_id == q.persistence_id && range.contains(&r.sequence_nr))
      .skip(usize::try_from(q.raw_offset).unwrap_or(usize::MAX))
      .take(usize::try_from(q.max).unwrap_or(usize::MAX))
      .cloned();
    Poll::Ready(match self.store.fault {
      | Some(n) => Err(ReplayFailure { prefix: rows.take(n).collect(), cause: JournalError::IoFailure("disk".into()) }),
      | None => Ok(rows.collect()),
    })
  }
}

struct Write<'a> {
  store: &'a Store,
  batches: Vec<JournalWriteBatch>,
  started: bool,
}

impl Future for Write<'_> {
  type Output = WriteResult;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<WriteResult> {
    self.store.write_polls.fetch_add(1, Ordering::Relaxed);
    if !self.started {
      self.started = true;
      cx.waker().wake_by_ref();
      return Poll::Pending;
    }
    if self.store.offline {
      return Poll::Ready(Err(JournalError::Unavailable("offline".into())));
    }
    let decisions = self
      .batches
      .iter()
      .map(|batch| if batch.is_empty() { Err(JournalError::Rejected("empty".into())) } else { Ok(()) })
      .collect();
    Poll::Ready(Ok(decisions))
  }
}

struct Delete<'a> {
  store: &'a Store,
  id: &'a str,
  to: u64,
}

impl Future for Delete<'_> {
  type Output = Result<(), JournalError>;

  fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
    *self.store.deletion.lock().unwrap() = Some((self.id.into(), self.to));
    Poll::Ready(Ok(()))
  }
}

impl JournalPort for Store {
  type WriteFuture<'a> = Write<'a>;
  type ReplayFuture<'a> = Read<'a>;
  type DeleteFuture<'a> = Delete<'a>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    Write { store: self, batches, started: false }
  }

  fn replay_messages<'a>(&'a self, request: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    Read { store: self, request, started: AtomicBool::new(false), _pin: PhantomPinned }
  }

  fn delete_messages_to<'a>(&'a self, id: &'a str, to: u64) -> Self::DeleteFuture<'a> {
    Delete { store: self, id, to }
  }

  fn read_highest_sequence_nr<'a>(&'a self, id: &'a str, from: u64) -> Self::HighestSeqNrFuture<'a> {
    assert_eq!((id, from), ("p-1", 99), "highest request");
    ready(Ok(self.rows.iter().map(|r| r.sequence_nr).max().unwrap_or(0)))
  }
}

impl PersistencePluginRegistry for Store {
  fn journal(&self, id: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    (id.as_str() == "journal").then_some(self)
  }
  fn snapshot_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    None
  }
  fn durable_state_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    None
  }
  fn read_journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    None
  }
}

#[derive(Default)]
struct Signal(AtomicUsize);

impl Wake for Signal {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Route {
  registry: bool,
  awaiting: bool,
}

impl Route {
  fn run<F: PortFuture>(self, op: F) -> F::Output {
    let signal = Arc::new(Signal::default());
    let waker = Waker::from(Arc::clone(&signal));
    let wait = || {
      assert_eq!(signal.0.swap(0, Ordering::Relaxed), 1, "missing or duplicate wake");
      Ok::<(), ()>(())
    };
    if self.awaiting {
      let consumer = async {
        let result = op.await;
        assert_eq!(signal.0.load(Ordering::Relaxed), 0, "unconsumed notification");
        result
      };
      drive(consumer, &waker, wait).unwrap()
    } else {
      drive(op, &waker, wait).unwrap()
    }
  }

  fn read(self, store: &Store, step: &Step, id: &str) -> Output {
    let limit = pick(step, "count");
    let request = ReplayRead {
      persistence_id: id,
      session_id: 7,
      batch_id: 9,
      from_sequence_nr: 1,
      to_sequence_nr: 2,
      raw_offset: pick(step, "start"),
      max: limit,
    };
    let polls = store.polls.load(Ordering::Relaxed);
    let result = if self.registry {
      self.run(lookup(store).replay_messages_erased(request))
    } else {
      self.run(store.replay_messages(request))
    };
    assert_eq!(store.polls.load(Ordering::Relaxed), polls + if limit == 0 { 1 } else { 2 }, "read.polls");
    match result {
      | Ok(rows) => Output { raw_rows: describe(rows), status: "page".into(), ..Output::default() },
      | Err(err) => {
        assert_eq!(err.cause, JournalError::IoFailure("disk".into()), "read.cause");
        Output { prefix: describe(err.prefix), status: "io failure".into(), ..Output::default() }
      },
    }
  }

  fn observe(self, store: &mut Store, step: &Step) -> Output {
    store.fault = match step.action_taken.as_str() {
      | "Read" => usize::try_from(pick::<i64>(step, "after")).ok(),
      | _ => None,
    };
    store.offline = step.action_taken == "Outage";
    let id = String::from("p-1");
    let mut out = Output::default();
    match step.action_taken.as_str() {
      | "Init" => {
        assert_eq!(store.polls.load(Ordering::Relaxed), 0, "init.polls");
        out.status = "idle".into();
      },
      | "Write" | "Outage" => {
        let batches = [vec![record(4, "B", false)], vec![], vec![record(5, "B", false)], vec![record(6, "B", false)]]
          .into_iter()
          .map(|rows| JournalWriteBatch::new(id.clone(), rows).unwrap())
          .collect();
        let polls = store.write_polls.load(Ordering::Relaxed);
        let result = if self.registry {
          self.run(lookup(store).write_messages_erased(batches))
        } else {
          self.run(store.write_messages(batches))
        };
        assert_eq!(store.write_polls.load(Ordering::Relaxed), polls + 2, "write.polls");
        match result {
          | Ok(results) => {
            out.status = "written".into();
            out.batch_results = results.into_iter().map(decision).collect();
          },
          | Err(JournalError::Unavailable(reason)) if &*reason == "offline" => out.status = "unavailable".into(),
          | Err(other) => panic!("unexpected write failure {other}"),
        }
      },
      | "Highest" => {
        let high = if self.registry {
          self.run(lookup(store).read_highest_sequence_nr_erased(&id, 99))
        } else {
          self.run(store.read_highest_sequence_nr(&id, 99))
        };
        out.status = format!("highest {}", high.unwrap());
      },
      | "Delete" => {
        if self.registry {
          self.run(lookup(store).delete_messages_to_erased(&id, 1)).unwrap();
        } else {
          self.run(store.delete_messages_to(&id, 1)).unwrap();
        }
        assert_eq!(*store.deletion.lock().unwrap(), Some((id, 1)), "delete request");
        out.status = "deleted".into();
      },
      | "Read" => return self.read(store, step, &id),
      | other => panic!("unknown stimulus {other}"),
    }
    out
  }
}

fn lookup(registry: &dyn PersistencePluginRegistry) -> &dyn ErasedJournal {
  registry.journal(&PersistencePluginId::new("journal").unwrap()).unwrap()
}

fn decision(result: Result<(), JournalError>) -> String {
  match result {
    | Ok(()) => "ok".into(),
    | Err(JournalError::Rejected(reason)) if &*reason == "empty" => "rejected".into(),
    | Err(other) => panic!("unexpected rejection {other}"),
  }
}

fn describe(rows: Vec<JournalRecord>) -> Vec<String> {
  rows
    .into_iter()
    .map(|row| {
      let suffix = if row.deleted { "/deleted" } else { "" };
      format!("{}/{}{suffix}", row.sequence_nr, row.writer_uuid)
    })
    .collect()
}

fn journal() -> Store {
  Store {
    rows: vec![record(1, "A", true), record(2, "A", false), record(2, "B", false), record(3, "B", false)],
    fault: None,
    offline: false,
    polls: AtomicUsize::new(0),
    write_polls: AtomicUsize::new(0),
    deletion: Mutex::new(None),
  }
}

#[test]
fn unpolled_registry_mutations_do_no_work() {
  let store = journal();
  drop(lookup(&store).write_messages_erased(Vec::new()));
  assert_eq!(store.write_polls.load(Ordering::Relaxed), 0);
  drop(lookup(&store).delete_messages_to_erased("p-1", 1));
  assert_eq!(*store.deletion.lock().unwrap(), None);
}

#[test]
fn unpolled_registry_read_is_lazy_and_raw_positions_are_repeatable() {
  let store = journal();
  let id = String::from("p-1");
  let read = ReplayRead {
    persistence_id: &id,
    session_id: 7,
    batch_id: 9,
    from_sequence_nr: 1,
    to_sequence_nr: 2,
    raw_offset: 2,
    max: u64::MAX,
  };
  drop(lookup(&store).replay_messages_erased(read));
  assert_eq!(store.polls.load(Ordering::Relaxed), 0);
  let plugin: &dyn ErasedJournal = lookup(&store);
  for _ in 0..2 {
    let route = Route { registry: true, awaiting: false };
    assert_eq!(route.run(plugin.replay_messages_erased(read)), Ok(vec![record(2, "B", false)]));
  }
}

impl Subject for Store {
  type Output = Output;
  type Route = Route;

  fn call(&mut self, route: Route, step: &Step) -> Output {
    route.observe(self, step)
  }
}

impl Routes for Route {
  fn all() -> Vec<Self> {
    let mut routes = Vec::new();
    for registry in [false, true] {
      routes.extend([false, true].map(|awaiting| Self { registry, awaiting }));
    }
    routes
  }
}

#[test]
fn all_routes_are_listed_once() {
  let fields = |Route { registry, awaiting }: Route| [registry, awaiting].len();
  let mut routes = Route::all();
  routes.sort_unstable();
  routes.dedup();
  assert_eq!(routes.len(), 1 << fields(routes[0]));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn journal_replays_all_runs() {
  let runs = [
    ("writeTest", 3),
    ("metadataTest", 3),
    ("pagesTest", 4),
    ("zeroTest", 2),
    ("emptyFailureTest", 2),
    ("prefixTest", 3),
  ];
  replay_mbt(SPEC, &runs, || AllRoutes::new(|_| journal()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn journal_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugLostPrefix",
      run: "prefixTest",
      edits: &[("else page(start, after)", "else []")],
      violates: ("preservesPrefix", "read"),
      diverges: r#"prefixTest step 2 Read.prefix: expected [], got ["2/B"]"#,
    },
    Mutant {
      name: "BugSkippedTie",
      run: "pagesTest",
      edits: &[("page(start, count) else []", "page(if (start == 2) 3 else start, count) else []")],
      violates: ("preservesTie", "read"),
      diverges: r#"pagesTest step 2 Read.rawRows: expected [], got ["2/B"]"#,
    },
    Mutant {
      name: "BugLostRejection",
      run: "writeTest",
      edits: &[(r#"batchResults' = ["ok", "rejected", "ok", "ok"]"#, r#"batchResults' = ["ok", "ok", "ok"]"#)],
      violates: ("orderedDecisions", "write"),
      diverges: r#"writeTest step 1 Write.batchResults: expected ["ok","ok","ok"], got ["ok","rejected","ok","ok"]"#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, || AllRoutes::new(|_| journal()));
}
