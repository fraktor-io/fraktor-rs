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

//! Replay finite read-journal queries through the typed and registry interfaces.

use std::{
  fmt::Debug,
  future::Future,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::{
  read_journal::{
    QueryPage, ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort,
  },
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  PersistencePluginId, PersistencePluginRegistry, PortFuture,
};
use fraktor_testkit_itf::replay::StepView;
use serde::{Deserialize, Serialize};

use crate::{
  all_routes::{AllRoutes, Subject},
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_route::{Route, Signal},
};

const SPEC: &str = "../port/specs/interface/persistence_read_journal_port_contract.qnt";

const IDS: [&str; 3] = ["cart", "item", "order"];

fn event(n: u64) -> ReadJournalEnvelope {
  ReadJournalEnvelope {
    offset: ReadJournalOffset::Sequence(n),
    persistence_id: "cart".into(),
    sequence_nr: n,
    payload: n.to_le_bytes().to_vec(),
    serializer_id: 7,
    manifest: "item".into(),
    timestamp_millis: 10 + n,
    tags: vec!["red".into()],
  }
}

fn change(n: u64) -> ReadJournalChange {
  ReadJournalChange {
    offset: ReadJournalOffset::Sequence(n),
    persistence_id: "cart".into(),
    revision: n,
    payload: (n != 2).then(|| n.to_le_bytes().to_vec()),
    serializer_id: 4,
    manifest: "cart".into(),
    tag: "red".into(),
    timestamp_millis: 20 + n,
  }
}

enum Filter<'a> {
  Range(&'a str, u64, u64),
  Tag(&'a str, &'a ReadJournalOffset),
  Ids(Option<&'a str>),
}

impl Filter<'_> {
  fn accepts(&self, index: usize) -> Result<bool, ReadJournalError> {
    let n = u64::try_from(index + 1).unwrap();
    match self {
      | Self::Range(id, low, high) => Ok(*id == "cart" && (*low..=*high).contains(&n)),
      | Self::Tag(tag, offset) => match offset {
        | ReadJournalOffset::NoOffset => Ok(*tag == "red"),
        | ReadJournalOffset::Sequence(cursor) => Ok(*tag == "red" && n > *cursor),
        | _ => Err(ReadJournalError::InvalidOffset("cursor".into())),
      },
      | Self::Ids(cursor) => Ok(cursor.is_none_or(|id| IDS[index] > id)),
    }
  }
}

#[derive(Default)]
struct Delayed {
  wake: Mutex<Option<Waker>>,
  delivered: AtomicUsize,
}

struct Page<'a, T> {
  rows: &'a [T],
  filter: Filter<'a>,
  limit: usize,
  pending: bool,
  delayed: Option<&'a Delayed>,
}

impl<T: Clone> Future for Page<'_, T> {
  type Output = Result<Vec<T>, ReadJournalError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    if self.pending {
      self.pending = false;
      if let Some(reply) = self.delayed {
        *reply.wake.lock().unwrap() = Some(cx.waker().clone());
      } else {
        cx.waker().wake_by_ref();
      }
      return Poll::Pending;
    }
    let mut page = Vec::new();
    for (index, row) in self.rows.iter().enumerate() {
      if page.len() == self.limit {
        break;
      }
      if self.filter.accepts(index)? {
        page.push(row.clone());
      }
    }
    if let Some(reply) = self.delayed {
      reply.delivered.fetch_add(page.len(), Ordering::Relaxed);
    }
    Poll::Ready(Ok(page))
  }
}

/// A page of events or names with the position of the third and last one.
struct Marked<'a, T, M>(Page<'a, T>, M);

impl<T: Clone, M: Clone + Unpin> Future for Marked<'_, T, M> {
  type Output = Result<QueryPage<T, M>, ReadJournalError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let page = Pin::new(&mut self.0).poll(cx);
    page.map_ok(|rows| QueryPage { rows, highest: self.1.clone() })
  }
}

struct Journal {
  events: [ReadJournalEnvelope; 3],
  changes: [ReadJournalChange; 3],
  ids: [String; 3],
  deferred: bool,
  delayed: Option<Delayed>,
}

impl Journal {
  fn new(deferred: bool) -> Self {
    Self {
      events: [1, 2, 3].map(event),
      changes: [1, 2, 3].map(change),
      ids: IDS.map(String::from),
      deferred,
      delayed: None,
    }
  }

  fn page<'a, T>(&'a self, rows: &'a [T], filter: Filter<'a>, limit: usize) -> Page<'a, T> {
    Page { rows, filter, limit, pending: self.deferred || self.delayed.is_some(), delayed: self.delayed.as_ref() }
  }
}

impl ReadJournalPort for Journal {
  type EventsByIdFuture<'a> = Marked<'a, ReadJournalEnvelope, u64>;
  type EventsByTagFuture<'a> = Marked<'a, ReadJournalEnvelope, ReadJournalOffset>;
  type IdsFuture<'a> = Marked<'a, String, ReadJournalOffset>;
  type ChangesFuture<'a> = Marked<'a, ReadJournalChange, ReadJournalOffset>;

  fn events_by_persistence_id<'a>(
    &'a self,
    id: &'a str,
    low: u64,
    high: u64,
    limit: usize,
  ) -> Self::EventsByIdFuture<'a> {
    Marked(self.page(&self.events, Filter::Range(id, low, high), limit), 3)
  }

  fn events_by_tag<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::EventsByTagFuture<'a> {
    assert_eq!(to, None);
    Marked(self.page(&self.events, Filter::Tag(tag, offset), limit), ReadJournalOffset::Sequence(3))
  }

  fn persistence_ids<'a>(
    &'a self,
    cursor: Option<&'a str>,
    to: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::IdsFuture<'a> {
    assert_eq!(to, None);
    Marked(self.page(&self.ids, Filter::Ids(cursor), limit), ReadJournalOffset::Sequence(3))
  }

  fn durable_state_changes<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    to: Option<&'a ReadJournalOffset>,
    limit: usize,
  ) -> Self::ChangesFuture<'a> {
    assert_eq!(to, None);
    Marked(self.page(&self.changes, Filter::Tag(tag, offset), limit), ReadJournalOffset::Sequence(3))
  }
}

impl PersistencePluginRegistry for Journal {
  fn read_journal(&self, id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    (id.as_str() == "query").then_some(self)
  }
  fn journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    None
  }
  fn snapshot_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    None
  }
  fn durable_state_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    None
  }
}

fn lookup(registry: &dyn PersistencePluginRegistry) -> &dyn ErasedReadJournal {
  registry.read_journal(&PersistencePluginId::new("query").unwrap()).unwrap()
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Output {
  first_offset: u64,
  second_offset: u64,
  emitted: usize,
  result: String,
}

fn events<M: PartialEq + Debug>(page: QueryPage<ReadJournalEnvelope, M>, highest: M) -> Vec<u64> {
  assert_eq!(page.highest, highest, "page.highest");
  page
    .rows
    .into_iter()
    .map(|row| {
      assert_eq!(row, event(row.sequence_nr), "page.envelope");
      row.sequence_nr
    })
    .collect()
}

impl Route {
  fn query(self, journal: &Journal, step: &dyn StepView) -> Result<Vec<u64>, ReadJournalError> {
    let kind: String = pick(step, "kind");
    let (low, high, limit): (u64, u64, usize) = (pick(step, "low"), pick(step, "high"), pick(step, "cap"));
    let tag = String::from("red");
    let offset = match kind.as_str() {
      | "invalid" => ReadJournalOffset::Opaque("expired".into()),
      | _ if low == 0 => ReadJournalOffset::NoOffset,
      | _ => ReadJournalOffset::Sequence(low),
    };
    match kind.as_str() {
      | "id" => {
        let id = String::from("cart");
        if self.registry {
          self.run(lookup(journal).events_by_persistence_id_erased(&id, low, high, limit))
        } else {
          self.run(journal.events_by_persistence_id(&id, low, high, limit))
        }
        .map(|page| events(page, 3))
      },
      | "tag" | "invalid" => if self.registry {
        self.run(lookup(journal).events_by_tag_erased(&tag, &offset, None, limit))
      } else {
        self.run(journal.events_by_tag(&tag, &offset, None, limit))
      }
      .map(|page| events(page, ReadJournalOffset::Sequence(3))),
      | "changes" => {
        let page = if self.registry {
          self.run(lookup(journal).durable_state_changes_erased(&tag, &offset, None, limit))
        } else {
          self.run(journal.durable_state_changes(&tag, &offset, None, limit))
        }?;
        assert_eq!(page.highest, ReadJournalOffset::Sequence(3), "page.highest");
        Ok(
          page
            .rows
            .into_iter()
            .map(|row| {
              assert_eq!(row, change(row.revision), "page.change");
              row.revision
            })
            .collect(),
        )
      },
      | "ids" => {
        let cursor = low.checked_sub(1).map(|i| IDS[usize::try_from(i).unwrap()].to_owned());
        let ids = if self.registry {
          self.run(lookup(journal).persistence_ids_erased(cursor.as_deref(), None, limit))
        } else {
          self.run(journal.persistence_ids(cursor.as_deref(), None, limit))
        }?;
        assert_eq!(ids.highest, ReadJournalOffset::Sequence(3), "page.highest");
        Ok(ids.rows.iter().map(|id| u64::try_from(IDS.iter().position(|s| s == id).unwrap() + 1).unwrap()).collect())
      },
      | other => panic!("unknown query {other}"),
    }
  }

  fn interrupt<F: PortFuture>(self, op: F, signal: &Arc<Signal>) {
    let waker = Waker::from(signal.clone());
    let result = if self.awaiting {
      let consumer = async {
        op.await;
      };
      drive(consumer, &waker, || Err("stop"))
    } else {
      drive(op, &waker, || Err("stop")).map(drop)
    };
    assert_eq!(result, Err("stop"), "cancel.driver");
  }
}

struct Subjected {
  journal: Journal,
  signal: Arc<Signal>,
}

impl Subjected {
  fn new(route: Route) -> Self {
    Self { journal: Journal::new(route.deferred), signal: Arc::new(Signal::default()) }
  }

  fn cancel(&mut self, route: Route) {
    self.journal.delayed = Some(Delayed::default());
    let offset = ReadJournalOffset::NoOffset;
    if route.registry {
      route.interrupt(lookup(&self.journal).events_by_tag_erased("red", &offset, None, 1), &self.signal);
    } else {
      route.interrupt(self.journal.events_by_tag("red", &offset, None, 1), &self.signal);
    }
    assert_eq!(self.signal.0.load(Ordering::Relaxed), 0, "cancel.wakes");
  }

  fn deliver_late(&mut self) -> usize {
    let reply = self.journal.delayed.take().unwrap();
    let wake = reply.wake.into_inner().unwrap().unwrap();
    wake.wake();
    assert_eq!(self.signal.0.load(Ordering::Relaxed), 1, "late.wakes");
    reply.delivered.load(Ordering::Relaxed)
  }
}

impl Subject for Subjected {
  type Output = Output;
  type Route = Route;

  fn call(&mut self, route: Route, step: &dyn StepView) -> Output {
    let (status, rows) = match step.action_taken() {
      | "Init" => ("idle", vec![]),
      | "Cancel" => {
        self.cancel(route);
        ("idle", vec![])
      },
      | "Late" => ("idle", vec![0; self.deliver_late()]),
      | "Page" => match route.query(&self.journal, step) {
        | Ok(rows) => ("ok", rows),
        | Err(ReadJournalError::InvalidOffset(reason)) if &*reason == "cursor" => ("invalid", vec![]),
        | Err(other) => panic!("unexpected error {other}"),
      },
      | other => panic!("unknown action {other}"),
    };
    let at = |i| rows.get(i).copied().unwrap_or(0);
    Output { first_offset: at(0), second_offset: at(1), emitted: rows.len(), result: status.into() }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn read_journal_replays_all_runs() {
  let runs =
    [("rangeTest", 3), ("tagTest", 4), ("idsTest", 4), ("changesTest", 3), ("invalidTest", 2), ("cancelTest", 4)];
  replay_mbt(SPEC, &runs, || AllRoutes::new(Subjected::new));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn read_journal_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugInclusive",
      run: "tagTest",
      edits: &[("else low + 1", "else if (low == 0) 1 else low")],
      violates: ("cursor", "page"),
      diverges: "tagTest step 2 Page.firstOffset: expected 1, got 2",
    },
    Mutant {
      name: "BugIgnoreLimit",
      run: "rangeTest",
      edits: &[("cap else available", "1 else available")],
      violates: ("bounded", "page"),
      diverges: "rangeTest step 2 Page.emitted: expected 1, got 0",
    },
    Mutant {
      name: "BugLateDelivery",
      run: "cancelTest",
      edits: &[(r#"empty("late", 0)"#, r#"empty("late", 1)"#)],
      violates: ("bounded", "late"),
      diverges: "cancelTest step 2 Late.emitted: expected 1, got 0",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, || AllRoutes::new(Subjected::new));
}
