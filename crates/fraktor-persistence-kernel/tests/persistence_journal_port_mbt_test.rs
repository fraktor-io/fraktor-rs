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
  collections::BTreeMap,
  future::{ready, Future, Ready},
  marker::PhantomPinned,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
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
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  offset: u64,
  limit: u64,
  fault: i64,
  #[serde(flatten)]
  expected: Output,
}

#[derive(Debug, Default, Deserialize, Serialize)]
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
  write_polls: usize,
  deletion: Option<(String, u64)>,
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
  store: &'a mut Store,
  batches: Vec<JournalWriteBatch>,
  started: bool,
}

impl Future for Write<'_> {
  type Output = WriteResult;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<WriteResult> {
    self.store.write_polls += 1;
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
  store: &'a mut Store,
  id: &'a str,
  to: u64,
}

impl Future for Delete<'_> {
  type Output = Result<(), JournalError>;

  fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
    self.store.deletion = Some((self.id.into(), self.to));
    Poll::Ready(Ok(()))
  }
}

impl JournalPort for Store {
  type WriteFuture<'a> = Write<'a>;
  type ReplayFuture<'a> = Read<'a>;
  type DeleteFuture<'a> = Delete<'a>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;

  fn write_messages(&mut self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    Write { store: self, batches, started: false }
  }

  fn replay_messages<'a>(&'a self, request: ReplayRead<'a>) -> Self::ReplayFuture<'a> {
    Read { store: self, request, started: AtomicBool::new(false), _pin: PhantomPinned }
  }

  fn delete_messages_to<'a>(&'a mut self, id: &'a str, to: u64) -> Self::DeleteFuture<'a> {
    Delete { store: self, id, to }
  }

  fn read_highest_sequence_nr<'a>(&'a self, id: &'a str, from: u64) -> Self::HighestSeqNrFuture<'a> {
    assert_eq!((id, from), ("p-1", 99), "highest request");
    ready(Ok(self.rows.iter().map(|r| r.sequence_nr).max().unwrap_or(0)))
  }
}

impl PersistencePluginRegistry for Store {
  fn journal(&mut self, id: &PersistencePluginId) -> Option<&mut dyn ErasedJournal> {
    (id.as_str() == "journal").then_some(self)
  }
  fn snapshot_store(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedSnapshotStore> {
    None
  }
  fn durable_state_store(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedDurableStateStore> {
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

#[derive(Clone, Copy, Debug)]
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

  fn read(self, store: &mut Store, step: &Step, id: &str) -> Output {
    let request = ReplayRead {
      persistence_id: id,
      session_id: 7,
      batch_id: 9,
      from_sequence_nr: 1,
      to_sequence_nr: 2,
      raw_offset: step.offset,
      max: step.limit,
    };
    let polls = store.polls.load(Ordering::Relaxed);
    let result = if self.registry {
      self.run(lookup(store).replay_messages_erased(request))
    } else {
      self.run(store.replay_messages(request))
    };
    assert_eq!(store.polls.load(Ordering::Relaxed), polls + if step.limit == 0 { 1 } else { 2 }, "read.polls");
    match result {
      | Ok(rows) => Output { raw_rows: describe(rows), status: "page".into(), ..Output::default() },
      | Err(err) => {
        assert_eq!(err.cause, JournalError::IoFailure("disk".into()), "read.cause");
        Output { prefix: describe(err.prefix), status: "io failure".into(), ..Output::default() }
      },
    }
  }

  fn observe(self, store: &mut Store, step: &Step) -> Output {
    store.fault = usize::try_from(step.fault).ok();
    store.offline = step.action == "outage";
    let id = String::from("p-1");
    let mut out = Output::default();
    match step.action.as_str() {
      | "init" => {
        assert_eq!(store.polls.load(Ordering::Relaxed), 0, "init.polls");
        out.status = "idle".into();
      },
      | "write" | "outage" => {
        let batches = [vec![record(4, "B", false)], vec![], vec![record(5, "B", false)], vec![record(6, "B", false)]]
          .into_iter()
          .map(|rows| JournalWriteBatch::new(id.clone(), rows).unwrap())
          .collect();
        let polls = store.write_polls;
        let result = if self.registry {
          self.run(lookup(store).write_messages_erased(batches))
        } else {
          self.run(store.write_messages(batches))
        };
        assert_eq!(store.write_polls, polls + 2, "write.polls");
        match result {
          | Ok(results) => {
            out.status = "written".into();
            out.batch_results = results.into_iter().map(decision).collect();
          },
          | Err(JournalError::Unavailable(reason)) if &*reason == "offline" => out.status = "unavailable".into(),
          | Err(other) => panic!("unexpected write failure {other}"),
        }
      },
      | "highest" => {
        let high = if self.registry {
          self.run(lookup(store).read_highest_sequence_nr_erased(&id, 99))
        } else {
          self.run(store.read_highest_sequence_nr(&id, 99))
        };
        out.status = format!("highest {}", high.unwrap());
      },
      | "delete" => {
        if self.registry {
          self.run(lookup(store).delete_messages_to_erased(&id, 1)).unwrap();
        } else {
          self.run(store.delete_messages_to(&id, 1)).unwrap();
        }
        assert_eq!(store.deletion, Some((id, 1)), "delete request");
        out.status = "deleted".into();
      },
      | name if name == format!("read({}, {}, {})", step.offset, step.limit, step.fault) => {
        return self.read(store, step, &id)
      },
      | other => panic!("unknown stimulus {other}"),
    }
    out
  }
}

fn lookup(registry: &mut dyn PersistencePluginRegistry) -> &mut dyn ErasedJournal {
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
    write_polls: 0,
    deletion: None,
  }
}

#[test]
fn unpolled_registry_mutations_release_the_owner_without_work() {
  let mut store = journal();
  drop(lookup(&mut store).write_messages_erased(Vec::new()));
  assert_eq!(store.write_polls, 0);
  drop(lookup(&mut store).delete_messages_to_erased("p-1", 1));
  assert_eq!(store.deletion, None);
}

#[test]
fn unpolled_registry_read_is_lazy_and_raw_positions_are_repeatable() {
  let mut store = journal();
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
  drop(lookup(&mut store).replay_messages_erased(read));
  assert_eq!(store.polls.load(Ordering::Relaxed), 0);
  let plugin: &dyn ErasedJournal = lookup(&mut store);
  for _ in 0..2 {
    let route = Route { registry: true, awaiting: false };
    assert_eq!(route.run(plugin.replay_messages_erased(read)), Ok(vec![record(2, "B", false)]));
  }
}

fn replay(json: &str, route: Route) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  for (name, steps) in runs {
    let mut store = journal();
    for (index, step) in steps.iter().enumerate() {
      let actual = serde_json::to_value(route.observe(&mut store, step)).unwrap();
      let expected = serde_json::to_value(&step.expected).unwrap();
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

fn routes() -> impl Iterator<Item = Route> {
  [false, true].into_iter().flat_map(|registry| [false, true].map(|awaiting| Route { registry, awaiting }))
}

#[test]
fn journal_replays_all_runs() {
  let traces = include_str!("persistence_journal_port_traces.json");
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 6);
  for route in routes() {
    assert_eq!(replay(traces, route), Ok(()), "{route:?}");
  }
}

#[test]
fn journal_rejects_broken_traces() {
  for route in routes() {
    assert_eq!(
      replay(include_str!("persistence_journal_port_BugLostPrefix_traces.json"), route),
      Err(r#"prefixTest step 2 read.prefix: expected [], got ["2/B"]"#.into()),
      "{route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_journal_port_BugSkippedTie_traces.json"), route),
      Err(r#"pagesTest step 2 read.rawRows: expected [], got ["2/B"]"#.into()),
      "{route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_journal_port_BugLostRejection_traces.json"), route),
      Err(r#"writeTest step 1 write.batchResults: expected ["ok","ok","ok"], got ["ok","rejected","ok","ok"]"#.into()),
      "{route:?}"
    );
  }
}
