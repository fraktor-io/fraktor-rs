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

//! Replays the contract of a journal plugin on the bundled journals (#2587).
//!
//! The walks are those of `settledStep`: each call gets its answer in the same step. What a journal may
//! do when its store fails is not part of them. The caller is an actor as in Pekko. It reads the
//! highest sequence number of the journal, writes behind it, and never replays above it.
//!
//! The contract numbers the events of a walk. The replay writes that number as the payload.

use std::{
  collections::BTreeSet,
  env, fs,
  path::PathBuf,
  process,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_persistence_adaptor_std::storage::FileJournal;
use fraktor_persistence_port::{
  journal::{JournalError, JournalRecord, JournalWriteBatch},
  registry::{ErasedJournal, RegistryFuture},
};
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::{dilated, memory::InMemoryJournal};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{pick, run_mbt, Walks};

const SPEC: &str = "../bundle/specs/interface/persistence_journal_plugin_contract.qnt";
/// The contract writes `Long.MaxValue` as this number.
const NO_BOUND: u64 = 9;

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

/// The directory of a file journal, removed after its walk.
struct Directory(PathBuf);

impl Directory {
  fn new() -> Self {
    let number = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-journal-contract-{}-{number}", process::id()));
    fs::create_dir_all(&path).expect("create the directory of a journal");
    Self(path)
  }
}

impl Drop for Directory {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// A journal and the directory that it may need. The journal goes first.
struct Opened {
  journal: Box<dyn ErasedJournal>,
  _directory: Option<Directory>,
}

fn file_journal() -> Opened {
  let directory = Directory::new();
  let journal = Box::new(FileJournal::open(&directory.0, file_dispatcher()).expect("open the file journal"));
  Opened { journal, _directory: Some(directory) }
}

/// Its futures are not ready when they are polled first, as with a real store.
fn journal_in_memory() -> Opened {
  Opened { journal: Box::new(InMemoryJournal::new().with_pending_polls(1)), _directory: None }
}

type JournalFactory = (&'static str, fn() -> Opened);

const JOURNALS: [JournalFactory; 2] = [("FileJournal", file_journal), ("InMemoryJournal", journal_in_memory)];

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Deletion {
  how: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Read {
  how: String,
  number: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Replay {
  how: String,
  shown: Vec<usize>,
  late: bool,
}

/// What the journal has answered. The contract also keeps what its caller asked for, which
/// says nothing about the journal and is left out here.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Answers {
  open: BTreeSet<usize>,
  failed: BTreeSet<usize>,
  rejected: BTreeSet<usize>,
  miscounted: bool,
  deletions: Vec<Deletion>,
  reads: Vec<Read>,
  replays: Vec<Replay>,
}

#[derive(Clone, Copy, Deserialize)]
struct Window {
  from: u64,
  to: u64,
  max: u64,
}

/// What the callback of one replay has heard.
#[derive(Default)]
struct Heard {
  events: Vec<JournalRecord>,
  ended: bool,
  late: bool,
}

const fn bound(number: u64) -> u64 {
  if number == NO_BOUND {
    u64::MAX
  } else {
    number
  }
}

fn name_of(owner: u64) -> String {
  format!("owner-{owner}")
}

/// A journal that one caller after the other uses.
struct Walk {
  opened: Opened,
  timeout: Duration,
  written: Vec<JournalRecord>,
  answers: Answers,
  /// What each replay has heard, by its place in `answers`.
  heard: Vec<Arc<Mutex<Heard>>>,
}

impl Walk {
  fn start(open: fn() -> Opened) -> Self {
    Self {
      opened: open(),
      timeout: dilated(Duration::from_secs(5)),
      written: Vec::new(),
      answers: Answers::default(),
      heard: Vec::new(),
    }
  }

  /// The answer to a call, or `None` when it does not come.
  fn answer<T: 'static>(&self, call: RegistryFuture<'_, Result<T, JournalError>>) -> Option<Result<T, JournalError>> {
    drive_port_future(call, self.timeout)
  }

  /// The highest sequence number that an actor starts with.
  fn recovered(&self, owner: u64) -> u64 {
    let name = name_of(owner);
    let asked = self.opened.journal.read_highest_sequence_nr_erased(&name, 0);
    drive_port_future(asked, self.timeout).expect("an answer").expect("the highest sequence number")
  }

  /// The next event of a request that began with event `write`.
  fn event(&mut self, owner: u64, sequence_nr: u64, write: usize) -> JournalRecord {
    let id = self.written.len();
    let event = JournalRecord {
      persistence_id: name_of(owner).into(),
      sequence_nr,
      payload: id.to_be_bytes().to_vec(),
      serializer_id: 7,
      manifest: format!("manifest-{id}").into(),
      adapter_manifest: format!("adapter-{id}").into(),
      writer_uuid: format!("writer-{write}").into(),
      timestamp_millis: 1_000 + sequence_nr,
      tags: vec![format!("tag-{id}")],
      deleted: false,
    };
    self.written.push(event.clone());
    event
  }

  fn write(&mut self, owner: u64, shape: &str) {
    let sizes: &[u64] = match shape {
      | "one" => &[1],
      | "pair" => &[2],
      | "two" => &[1, 1],
      | other => panic!("unknown shape {other}"),
    };
    let write = self.written.len();
    let mut number = self.recovered(owner);
    let mut units = Vec::new();
    let mut batches = Vec::new();
    for size in sizes {
      units.push(self.written.len());
      let events = (1..=*size).map(|place| self.event(owner, number + place, write)).collect();
      number += size;
      batches.push(JournalWriteBatch::new(name_of(owner).into(), events).expect("events of one persistence id"));
    }
    match self.answer(self.opened.journal.write_messages_erased(batches)) {
      | None => drop(self.answers.open.insert(write)),
      | Some(Err(_)) => drop(self.answers.failed.insert(write)),
      | Some(Ok(results)) => {
        self.answers.miscounted |= !results.is_empty() && results.len() != units.len();
        let rejected = units.iter().zip(&results).filter(|(_, result)| result.is_err());
        self.answers.rejected.extend(rejected.map(|(unit, _)| *unit));
      },
    }
  }

  fn delete(&mut self, owner: u64, up_to: u64) {
    let name = name_of(owner);
    let answer = self.answer(self.opened.journal.delete_messages_to_erased(&name, bound(up_to)));
    self.answers.deletions.push(Deletion { how: how(answer.as_ref()) });
  }

  fn read_the_highest(&mut self, owner: u64) {
    let name = name_of(owner);
    let answer = self.answer(self.opened.journal.read_highest_sequence_nr_erased(&name, 0));
    let how = how(answer.as_ref());
    self.answers.reads.push(Read { how, number: answer.and_then(Result::ok).unwrap_or(0) });
  }

  fn replay(&mut self, owner: u64, window: Window) {
    let to = bound(window.to).min(self.recovered(owner));
    let heard = Arc::new(Mutex::new(Heard::default()));
    let hears = Arc::clone(&heard);
    let callback = Box::new(move |event| {
      let mut heard = hears.lock().expect("what a replay has heard");
      heard.late |= heard.ended;
      heard.events.push(event);
      Ok(())
    });
    let name = name_of(owner);
    let asked = self.opened.journal.replay_messages_erased(&name, window.from, to, bound(window.max), callback);
    let answer = self.answer(asked);
    heard.lock().expect("what a replay has heard").ended = matches!(answer, Some(Ok(())));
    self.answers.replays.push(Replay { how: how(answer.as_ref()), shown: Vec::new(), late: false });
    self.heard.push(heard);
  }

  /// The answers so far, with everything that the replays have heard until now.
  fn answers(&self) -> Answers {
    let mut answers = self.answers.clone();
    for (replay, heard) in answers.replays.iter_mut().zip(&self.heard) {
      let heard = heard.lock().expect("what a replay has heard");
      replay.shown = heard.events.iter().map(|event| self.place_of(event)).collect();
      replay.late = heard.late;
    }
    answers
  }

  /// The place of an event in the walk. It has to come back as it was written.
  fn place_of(&self, event: &JournalRecord) -> usize {
    let id = usize::from_be_bytes(event.payload.as_slice().try_into().expect("the payload of an event"));
    assert_eq!(*event, self.written[id], "event {id} has changed in the journal");
    id
  }
}

fn how<T>(answer: Option<&Result<T, JournalError>>) -> String {
  match answer {
    | None => "open",
    | Some(Ok(_)) => "done",
    | Some(Err(_)) => "failed",
  }
  .into()
}

struct JournalPlugin {
  open: fn() -> Opened,
  walk: Option<Walk>,
}

impl ReplayDriver for JournalPlugin {
  type State = Answers;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["s"], nondet: &[] }
  }

  /// A broken version makes the call of the sound one. The names of the calls are told by their
  /// beginning.
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if action == "init" {
      self.walk = Some(Walk::start(self.open));
      return Ok(());
    }
    let walk = self.walk.as_mut().expect("a walk begins with init");
    let owner = pick(step, "owner");
    match action {
      // These two exist for one shape only.
      | "writeBugStoresTheFirst" | "writeBugStoresTheSecond" | "writeBugCountsTheEvents" => walk.write(owner, "pair"),
      | "writeBugStoresTheRejected" => walk.write(owner, "two"),
      | write if write.starts_with("write") => walk.write(owner, &pick::<String>(step, "shape")),
      | delete if delete.starts_with("delet") => walk.delete(owner, pick(step, "upTo")),
      | read if read == "tellsTheHighest" || read.starts_with("readBug") => walk.read_the_highest(owner),
      | replay if replay.starts_with("replay") => walk.replay(owner, pick(step, "window")),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.walk.as_ref().expect("a walk begins with init").answers())
  }
}

impl Driver for JournalPlugin {
  type State = Answers;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<JournalPlugin> for Answers {
  fn from_driver(driver: &JournalPlugin) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn follow(open: fn() -> Opened, step: &str, count: usize) -> Result<usize, String> {
  run_mbt(SPEC, &Walks { step, count, steps: 10 }, JournalPlugin { open, walk: None })
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bundled_journals_keep_the_contract_of_a_journal_plugin() {
  let min_states = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Live { 300 } else { 1 };
  for (name, open) in JOURNALS {
    let states = follow(open, "settledStep", 300).unwrap_or_else(|difference| panic!("{name}: {difference}"));
    assert!(states > min_states, "{name}: the walks have no call");
  }
}

/// Each broken version of the contract differs from the bundled journals in the answer that
/// the version gets wrong.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bundled_journals_leave_each_broken_contract_where_it_differs() {
  // The answers to the calls that come after a broken one.
  const NUMBER: &str = "tellsTheHighest.reads";
  const EVENTS: &str = "replays.replays";
  let versions: [(&str, &[&str]); 23] = [
    ("writeBugStoresNothing", &[NUMBER, EVENTS]),
    ("writeBugReportsTooEarly", &[EVENTS]),
    ("writeBugStoresTheFirst", &["writeBugStoresTheFirst.failed"]),
    ("writeBugStoresTheSecond", &["writeBugStoresTheSecond.failed"]),
    ("writeBugStoresTheRejected", &["writeBugStoresTheRejected.rejected"]),
    ("writeBugCountsTheEvents", &["writeBugCountsTheEvents.miscounted"]),
    ("writeBugNeverEnds", &["writeBugNeverEnds.open"]),
    ("deletionBugKeepsTheLast", &[EVENTS]),
    ("deletionBugTakesOneMore", &[EVENTS]),
    ("deletionBugIgnoresTheOwner", &[EVENTS]),
    ("deletionBugLowersTheHighest", &[NUMBER, EVENTS]),
    ("readBugCountsTheEvents", &["readBugCountsTheEvents.reads"]),
    ("readBugIgnoresTheOwner", &["readBugIgnoresTheOwner.reads"]),
    ("replayBugLeavesOutTheFirst", &["replayBugLeavesOutTheFirst.replays"]),
    ("replayBugHidesAnEvent", &["replayBugHidesAnEvent.replays"]),
    ("replayBugIgnoresTheUpperBound", &["replayBugIgnoresTheUpperBound.replays"]),
    ("replayBugIgnoresTheOwner", &["replayBugIgnoresTheOwner.replays"]),
    ("replayBugIgnoresTheLimit", &["replayBugIgnoresTheLimit.replays"]),
    ("replayBugNewestFirst", &["replayBugNewestFirst.replays"]),
    ("replayBugShowsOneTwice", &["replayBugShowsOneTwice.replays"]),
    ("replayBugShowsTheDeleted", &["replayBugShowsTheDeleted.replays"]),
    ("replayBugEndsTooEarly", &["replayBugEndsTooEarly.replays"]),
    ("replayBugNeverEnds", &["replayBugNeverEnds.replays"]),
  ];
  for (name, open) in JOURNALS {
    for (broken, answers) in versions {
      let difference = follow(open, &format!("any {{ settledStep, {broken} }}"), 100).expect_err(broken);
      let named = answers.iter().any(|answer| difference.contains(&format!(" {answer}: expected ")));
      assert!(named, "{name} leaves {broken} elsewhere: {difference}");
    }
  }
}
