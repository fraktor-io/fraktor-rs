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

mod support {
  mod port_route;

  pub(super) use port_route::{routes, Route, Signal};
}

use std::{
  collections::BTreeMap,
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
  read_journal::{ReadJournalChange, ReadJournalEnvelope, ReadJournalError, ReadJournalOffset, ReadJournalPort},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  PersistencePluginId, PersistencePluginRegistry, PortFuture,
};
use serde::Deserialize;
use support::{routes, Route, Signal};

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
  type EventsByIdFuture<'a> = Page<'a, ReadJournalEnvelope>;
  type EventsByTagFuture<'a> = Page<'a, ReadJournalEnvelope>;
  type IdsFuture<'a> = Page<'a, String>;
  type ChangesFuture<'a> = Page<'a, ReadJournalChange>;

  fn events_by_persistence_id<'a>(
    &'a self,
    id: &'a str,
    low: u64,
    high: u64,
    limit: usize,
  ) -> Self::EventsByIdFuture<'a> {
    self.page(&self.events, Filter::Range(id, low, high), limit)
  }

  fn events_by_tag<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    limit: usize,
  ) -> Self::EventsByTagFuture<'a> {
    self.page(&self.events, Filter::Tag(tag, offset), limit)
  }

  fn persistence_ids<'a>(&'a self, cursor: Option<&'a str>, limit: usize) -> Self::IdsFuture<'a> {
    self.page(&self.ids, Filter::Ids(cursor), limit)
  }

  fn durable_state_changes<'a>(
    &'a self,
    tag: &'a str,
    offset: &'a ReadJournalOffset,
    limit: usize,
  ) -> Self::ChangesFuture<'a> {
    self.page(&self.changes, Filter::Tag(tag, offset), limit)
  }
}

impl PersistencePluginRegistry for Journal {
  fn read_journal(&self, id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    (id.as_str() == "query").then_some(self)
  }
  fn journal(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedJournal> {
    None
  }
  fn snapshot_store(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedSnapshotStore> {
    None
  }
  fn durable_state_store(&mut self, _: &PersistencePluginId) -> Option<&mut dyn ErasedDurableStateStore> {
    None
  }
}

fn lookup(registry: &dyn PersistencePluginRegistry) -> &dyn ErasedReadJournal {
  registry.read_journal(&PersistencePluginId::new("query").unwrap()).unwrap()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Step {
  action: String,
  query: String,
  start: u64,
  end: u64,
  limit: usize,
  first_offset: u64,
  second_offset: u64,
  emitted: usize,
  result: String,
}

fn events(rows: Vec<ReadJournalEnvelope>) -> Vec<u64> {
  rows
    .into_iter()
    .map(|row| {
      assert_eq!(row, event(row.sequence_nr), "page.envelope");
      row.sequence_nr
    })
    .collect()
}

impl Route {
  fn query(self, journal: &Journal, step: &Step) -> Result<Vec<u64>, ReadJournalError> {
    let (low, high, limit) = (step.start, step.end, step.limit);
    let tag = String::from("red");
    let offset = match step.query.as_str() {
      | "invalid" => ReadJournalOffset::Opaque("expired".into()),
      | _ if low == 0 => ReadJournalOffset::NoOffset,
      | _ => ReadJournalOffset::Sequence(low),
    };
    match step.query.as_str() {
      | "id" => {
        let id = String::from("cart");
        if self.registry {
          self.run(lookup(journal).events_by_persistence_id_erased(&id, low, high, limit))
        } else {
          self.run(journal.events_by_persistence_id(&id, low, high, limit))
        }
        .map(events)
      },
      | "tag" | "invalid" => if self.registry {
        self.run(lookup(journal).events_by_tag_erased(&tag, &offset, limit))
      } else {
        self.run(journal.events_by_tag(&tag, &offset, limit))
      }
      .map(events),
      | "changes" => {
        let rows = if self.registry {
          self.run(lookup(journal).durable_state_changes_erased(&tag, &offset, limit))
        } else {
          self.run(journal.durable_state_changes(&tag, &offset, limit))
        }?;
        Ok(
          rows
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
          self.run(lookup(journal).persistence_ids_erased(cursor.as_deref(), limit))
        } else {
          self.run(journal.persistence_ids(cursor.as_deref(), limit))
        }?;
        Ok(ids.iter().map(|id| u64::try_from(IDS.iter().position(|s| s == id).unwrap() + 1).unwrap()).collect())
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

fn replay(json: &str, route: Route) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  for (name, steps) in runs {
    let mut journal = Journal::new(route.deferred);
    let signal = Arc::new(Signal::default());
    for (index, step) in steps.iter().enumerate() {
      let action = step.action.split('(').next().unwrap();
      let (status, rows) = match action {
        | "init" => ("idle", vec![]),
        | "cancel" => {
          journal.delayed = Some(Delayed::default());
          let offset = ReadJournalOffset::NoOffset;
          if route.registry {
            route.interrupt(lookup(&journal).events_by_tag_erased("red", &offset, 1), &signal);
          } else {
            route.interrupt(journal.events_by_tag("red", &offset, 1), &signal);
          }
          assert_eq!(signal.0.load(Ordering::Relaxed), 0, "cancel.wakes");
          ("idle", vec![])
        },
        | "late" => {
          let reply = journal.delayed.take().unwrap();
          let wake = reply.wake.into_inner().unwrap().unwrap();
          wake.wake();
          assert_eq!(signal.0.load(Ordering::Relaxed), 1, "late.wakes");
          ("idle", vec![1; reply.delivered.load(Ordering::Relaxed)])
        },
        | "page" => match route.query(&journal, step) {
          | Ok(rows) => ("ok", rows),
          | Err(ReadJournalError::InvalidOffset(reason)) if &*reason == "cursor" => ("invalid", vec![]),
          | Err(other) => panic!("unexpected error {other}"),
        },
        | other => panic!("unknown action {other}"),
      };
      let at = |i| rows.get(i).copied().unwrap_or(0);
      for (field, want, got) in [
        ("result", step.result.clone(), status.into()),
        ("emitted", step.emitted.to_string(), rows.len().to_string()),
        ("firstOffset", step.first_offset.to_string(), at(0).to_string()),
        ("secondOffset", step.second_offset.to_string(), at(1).to_string()),
      ] {
        if want != got {
          return Err(format!("{name} step {index} {action}.{field}: expected {want}, got {got}"));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn read_journal_replays_all_runs() {
  let traces = include_str!("persistence_read_journal_port_traces.json");
  let runs: BTreeMap<String, Vec<Step>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 6);
  for route in routes() {
    assert_eq!(replay(traces, route), Ok(()), "{route:?}");
  }
}

#[test]
fn read_journal_rejects_broken_traces() {
  for route in routes() {
    assert_eq!(
      replay(include_str!("persistence_read_journal_port_BugInclusive_traces.json"), route),
      Err("tagTest step 2 page.firstOffset: expected 1, got 2".into()),
      "{route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_read_journal_port_BugIgnoreLimit_traces.json"), route),
      Err("rangeTest step 2 page.emitted: expected 1, got 0".into()),
      "{route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_read_journal_port_BugLateDelivery_traces.json"), route),
      Err("cancelTest step 2 late.emitted: expected 1, got 0".into()),
      "{route:?}"
    );
  }
}
