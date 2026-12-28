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

//! Replays `specs/impl/file_state_change_order_impl.qnt` on a [`FileDurableStateStore`] and a
//! [`FileReadJournal`] in a real directory.

use std::{collections::BTreeMap, fmt::Debug, io, path::Path};

use fraktor_persistence_port::{
  durable_state::{DurableStateRecord, DurableStateStorePort},
  read_journal::{QueryPage, ReadJournalChange, ReadJournalOffset, ReadJournalPort},
  PortFuture,
};
use fraktor_persistence_testkit::tck::file_dispatcher;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::Result as ReplayResult;
use serde::{Deserialize, Serialize};

use super::{driver, record, TempDir};
use crate::storage::{
  file_durable_state_store::FileDurableStateStore,
  mbt_support_test::{pick, run_mbt},
  tag_index::offset_at,
  FileJournal, FileReadJournal,
};

const SPEC: &str = "specs/impl/file_state_change_order_impl.qnt";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  file_a: u64,
  file_b: u64,
  highest: u64,
  cursor: u64,
  got_a: u64,
  got_b: u64,
}

struct Scene {
  /// Taken only while the store is opened again.
  store: Option<(FileDurableStateStore, FileReadJournal)>,
  cursor: u64,
  got: BTreeMap<String, u64>,
  dir: TempDir,
}

fn sync_fails(_: &Path) -> io::Result<()> {
  Err(io::Error::other("sync failed"))
}

fn done<T, E: Debug>(call: impl PortFuture<Output = Result<T, E>>) -> T {
  driver().drive(call).expect("driver").expect("the call succeeds")
}

fn position(offset: &ReadJournalOffset) -> u64 {
  match offset {
    | ReadJournalOffset::NoOffset => 0,
    | ReadJournalOffset::Sequence(position) => *position,
    | other => panic!("unexpected offset {other:?}"),
  }
}

impl Scene {
  fn new() -> Self {
    let got = ["a", "b"].map(|id| (id.to_owned(), 0)).into();
    let mut scene = Self { store: None, cursor: 0, got, dir: TempDir::new("change-order-mbt") };
    scene.reopen();
    scene
  }

  fn reopen(&mut self) {
    drop(self.store.take());
    let journal = FileJournal::open(self.dir.path().join("journal"), file_dispatcher()).expect("open the journal");
    let store = FileDurableStateStore::open(self.dir.path().join("states"), file_dispatcher()).expect("open the store");
    let reader = FileReadJournal::new(&journal).with_durable_state(&store);
    self.store = Some((store, reader));
  }

  fn store(&self) -> &FileDurableStateStore {
    &self.store.as_ref().expect("an open store").0
  }

  /// The update that follows the change in the file of `id`.
  fn next(&self, id: &str) -> DurableStateRecord {
    record(id, self.store().core.load_slot(id).expect("slot").revision + 1)
  }

  fn upsert_fails(&self, id: &str) {
    let failed = self.store().core.exec_upsert_with(self.next(id), sync_fails).expect_err("no sync");
    assert!(failed.to_string().contains("sync failed"), "{failed}");
  }

  fn page(&self, after: u64) -> QueryPage<ReadJournalChange, ReadJournalOffset> {
    let (_, reader) = self.store.as_ref().expect("an open store");
    done(reader.durable_state_changes("t1", &offset_at(after), None, 10))
  }

  fn follow(&mut self) {
    for row in self.page(self.cursor).rows {
      self.cursor = position(&row.offset);
      self.got.insert(row.persistence_id, self.cursor);
    }
  }
}

impl ReplayDriver for Scene {
  type State = Observed;

  /// A mutant changes what the model expects. The store gets the input of the rule that the mutant breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let id = || pick::<String>(step, "id");
    match step.action_taken() {
      | "init" => *self = Self::new(),
      | "upsert" => done(self.store().upsert_object(self.next(&id()))),
      | "delete" => done(self.store().delete_object(&id(), None)),
      | "upsertUnsynced" | "upsertRefused" | "mutantPublishUnsynced" => self.upsert_fails(&id()),
      | "load" | "mutantFlushForgets" => drop(done(self.store().get_object(&id()))),
      | "follow" | "mutantFollowUnsynced" => self.follow(),
      | "reopen" => self.reopen(),
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Observed> {
    let file = |id| self.store().core.load_slot(id).expect("slot").offset;
    Ok(Observed {
      file_a: file("a"),
      file_b: file("b"),
      highest: position(&self.page(0).highest),
      cursor: self.cursor,
      got_a: self.got["a"],
      got_b: self.got["b"],
    })
  }
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn file_state_change_order_matches_quint_spec() {
  let actions = run_mbt(SPEC, "step", Scene::new).unwrap_or_else(|divergence| panic!("{divergence}"));
  let expected = ["delete", "follow", "init", "load", "reopen", "upsert", "upsertRefused", "upsertUnsynced"];
  assert_eq!(actions, expected.map(str::to_owned).into());
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn file_state_change_order_rejects_mutants() {
  let steps = ["mutantFollowStep", "mutantFlushStep", "mutantPublishStep"];
  let divergences = steps.map(|step| run_mbt(SPEC, step, Scene::new).expect_err(step));
  assert_eq!(
    divergences,
    [
      "mutantFollowUnsynced cursor: model 3, storage 2",
      "mutantFlushForgets highest: model 5, storage 6",
      "mutantPublishUnsynced highest: model 3, storage 2",
    ]
  );
}
