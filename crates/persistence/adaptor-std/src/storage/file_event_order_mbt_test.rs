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

//! Replays `specs/impl/file_event_order_impl.qnt` on a [`FileJournal`] and a [`FileReadJournal`] in a real
//! directory. A write stays open while its file work waits on a thread of its own.

use std::{
  collections::BTreeMap,
  fs::File,
  io::{self, Write},
  mem,
  panic::resume_unwind,
  sync::{
    mpsc::{channel, Sender},
    Arc,
  },
  thread::{spawn, JoinHandle, Result as ThreadResult},
};

use fraktor_persistence_port::{
  journal::{JournalWriteBatch, WriteResult},
  read_journal::{QueryPage, ReadJournalEnvelope, ReadJournalOffset, ReadJournalPort},
};
use fraktor_persistence_testkit::tck::file_dispatcher;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::Result as ReplayResult;
use serde::{Deserialize, Serialize};

use super::{driver, record, TempDir};
use crate::storage::{
  file_journal::{write_and_sync, FileJournal},
  mbt_support_test::{pick, run_mbt},
  tag_index::offset_at,
  FileReadJournal,
};

const SPEC: &str = "specs/impl/file_event_order_impl.qnt";

/// Whether the reader has got the event at each offset.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Got {
  o1: bool,
  o2: bool,
  o3: bool,
  o4: bool,
}

impl Got {
  fn at(&mut self, offset: u64) -> &mut bool {
    match offset {
      | 1 => &mut self.o1,
      | 2 => &mut self.o2,
      | 3 => &mut self.o3,
      | 4 => &mut self.o4,
      | other => panic!("offset {other} is outside the model"),
    }
  }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Observed {
  last: u64,
  highest: u64,
  cursor: u64,
  got: Got,
}

/// How the file work of an open write ends.
enum Ending {
  Stored,
  HalfWritten,
  Panic,
}

struct OpenWrite {
  ending: Sender<Ending>,
  thread: JoinHandle<WriteResult>,
}

impl OpenWrite {
  /// Returns once the write has its offsets and is in its file work.
  fn begin(journal: &FileJournal, batch: JournalWriteBatch) -> Self {
    let (core, (ending, ended), (begun, begins)) = (Arc::clone(&journal.core), channel(), channel());
    let persist = move |file: &mut File, frame: &[u8]| {
      begun.send(()).expect("the replay waits for the write");
      match ended.recv() {
        | Ok(Ending::Stored) => write_and_sync(file, frame),
        | Ok(Ending::Panic) => resume_unwind(Box::new("the file work panics")),
        | Ok(Ending::HalfWritten) | Err(_) => {
          file.write_all(&frame[..frame.len() / 2])?;
          Err(io::Error::other("disk full"))
        },
      }
    };
    let thread = spawn(move || core.exec_write_with(vec![batch], persist));
    begins.recv().expect("the write begins");
    Self { ending, thread }
  }

  fn end(self, ending: Ending) -> ThreadResult<WriteResult> {
    self.ending.send(ending).expect("the write is open");
    self.thread.join()
  }
}

struct Scene {
  /// Taken only while the journal is opened again.
  journal: Option<(FileJournal, FileReadJournal)>,
  writes: BTreeMap<String, OpenWrite>,
  sequence_nr: u64,
  cursor: u64,
  got: Got,
  dir: TempDir,
}

impl Scene {
  fn new() -> Self {
    let (dir, got) = (TempDir::new("event-order-mbt"), Got::default());
    let mut scene = Self { journal: None, writes: BTreeMap::new(), sequence_nr: 0, cursor: 0, got, dir };
    scene.reopen();
    scene
  }

  fn reopen(&mut self) {
    drop(self.journal.take());
    let journal = FileJournal::open(self.dir.path(), file_dispatcher()).expect("open the journal");
    let reader = FileReadJournal::new(&journal);
    self.journal = Some((journal, reader));
  }

  fn journal(&self) -> &(FileJournal, FileReadJournal) {
    self.journal.as_ref().expect("an open journal")
  }

  fn begin_write(&mut self, id: String, count: u64) {
    let records = (0..count).map(|n| record(&id, self.sequence_nr + n + 1)).collect();
    self.sequence_nr += count;
    let batch = JournalWriteBatch::new(id.as_str().into(), records).expect("batch");
    let write = OpenWrite::begin(&self.journal().0, batch);
    self.writes.insert(id, write);
  }

  fn end_write(&mut self, id: &str, ending: Ending) -> ThreadResult<WriteResult> {
    self.writes.remove(id).expect("an open write").end(ending)
  }

  fn page(&self, after: u64) -> QueryPage<ReadJournalEnvelope, ReadJournalOffset> {
    let query = self.journal().1.events_by_tag("tag", &offset_at(after), None, 10);
    driver().drive(query).expect("driver").expect("page")
  }

  fn follow(&mut self) {
    for row in self.page(self.cursor).rows {
      self.cursor = position(&row.offset);
      assert!(!mem::replace(self.got.at(self.cursor), true), "an event comes once");
    }
  }
}

fn position(offset: &ReadJournalOffset) -> u64 {
  match offset {
    | ReadJournalOffset::NoOffset => 0,
    | ReadJournalOffset::Sequence(position) => *position,
    | other => panic!("unexpected offset {other:?}"),
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    for (_, OpenWrite { ending, thread }) in mem::take(&mut self.writes) {
      drop(ending);
      drop(thread.join());
    }
  }
}

impl ReplayDriver for Scene {
  type State = Observed;

  /// A mutant changes what the model expects. The journal gets the input of the rule that the mutant breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "init" => *self = Self::new(),
      | "beginWrite" => self.begin_write(pick(step, "id"), pick(step, "count")),
      | "endWrite" => {
        let written = self.end_write(&pick::<String>(step, "id"), Ending::Stored);
        assert_eq!(written.expect("no panic"), Ok(vec![Ok(())]));
      },
      | "failWrite" | "mutantFailHoldsBack" => {
        let failed = self.end_write(&pick::<String>(step, "id"), Ending::HalfWritten);
        assert!(failed.expect("no panic").expect_err("a failed write").to_string().contains("disk full"));
      },
      | "unwindWrite" => {
        let panic = self.end_write(&pick::<String>(step, "id"), Ending::Panic).expect_err("a panic");
        assert_eq!(panic.downcast_ref(), Some(&"the file work panics"));
      },
      | "follow" | "mutantFollowPastOpen" => self.follow(),
      | "reopen" | "mutantReopenForgets" => self.reopen(),
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Observed> {
    let last = self.journal().0.core.meta.lock().expect("meta").events.last();
    Ok(Observed { last, highest: position(&self.page(0).highest), cursor: self.cursor, got: self.got })
  }
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn file_event_order_matches_quint_spec() {
  let actions = run_mbt(SPEC, "step", Scene::new).unwrap_or_else(|divergence| panic!("{divergence}"));
  let expected = ["beginWrite", "endWrite", "failWrite", "follow", "init", "reopen", "unwindWrite"];
  assert_eq!(actions, expected.map(str::to_owned).into());
}

#[test]
#[ignore = "requires the cached Quint trace or the Quint executable"]
fn file_event_order_rejects_mutants() {
  let steps = ["mutantFollowStep", "mutantFailStep", "mutantReopenStep"];
  let divergences = steps.map(|step| run_mbt(SPEC, step, Scene::new).expect_err(step));
  assert_eq!(
    divergences,
    [
      "mutantFollowPastOpen cursor: model 2, storage 0",
      "mutantFailHoldsBack highest: model 0, storage 2",
      "mutantReopenForgets last: model 0, storage 2",
    ]
  );
}
