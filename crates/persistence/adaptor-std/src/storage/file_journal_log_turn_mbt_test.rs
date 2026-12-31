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

//! Replays `specs/impl/file_journal_log_turn_impl.qnt` on a [`FileJournal`] whose writes and deletes overlap
//! on real threads (#3062).
//!
//! A thread that has taken the turn with [`FileJournalCore::log_turn`] stands for a change in the middle of its
//! file work. The writes and the deletes are the public calls, each on a thread of its own.

use std::{
  cell::RefCell,
  collections::BTreeMap,
  mem,
  panic::{self, AssertUnwindSafe},
  path::Path,
  rc::Rc,
  sync::{mpsc, Arc},
  thread::{self, JoinHandle},
  time::Duration,
};

use fraktor_persistence_port::journal::{JournalPort, JournalWriteBatch};
use fraktor_persistence_tck::file_dispatcher;
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

use super::{driver, record, replay_all, TempDir};
use crate::storage::file_journal::FileJournal;

const SPEC: &str = "specs/impl/file_journal_log_turn_impl.qnt";
const SEED: &str = "0x3062";
const SAMPLES: usize = 15;
const STEPS: usize = 15;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Log {
  held: bool,
  waiting_writes: usize,
  waiting_deletes: usize,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  logs: BTreeMap<String, Log>,
  /// The events that a replay of the logs finds.
  writes_done: usize,
  deletes_done: usize,
  /// Where the state of the real journal notes how it first differs from the model.
  #[serde(skip)]
  first: Option<Rc<RefCell<Watch>>>,
}

/// The action of the replay, and the first state of the model that the journal does not have.
#[derive(Debug, Default)]
struct Watch {
  action: String,
  difference: Option<Difference>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observed,
  real: Observed,
}

impl Difference {
  /// The logs that differ, as the model and the journal have them.
  fn logs(&self) -> Vec<(Log, Log)> {
    let pairs = self.model.logs.iter().map(|(id, model)| (*model, self.real.logs[id]));
    pairs.filter(|(model, real)| model != real).collect()
  }
}

impl PartialEq for Observed {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.first.is_none() { (self, other) } else { (other, self) };
    let same =
      (&model.logs, model.writes_done, model.deletes_done) == (&real.logs, real.writes_done, real.deletes_done);
    if let Some(watch) = real.first.as_ref().filter(|_| !same) {
      let mut watch = watch.borrow_mut();
      let action = watch.action.clone();
      let real = Self { first: None, ..real.clone() };
      watch.difference.get_or_insert(Difference { action, model: model.clone(), real });
    }
    same
  }
}

#[derive(Clone, Copy)]
enum Change {
  Write,
  Delete,
}

/// A thread that has the turn of a log until it is told how to end it.
struct Holder {
  /// Whether the thread unwinds.
  end: mpsc::Sender<bool>,
  thread: JoinHandle<()>,
}

impl Holder {
  fn take(journal: &Arc<FileJournal>, id: &str) -> Self {
    let (end, ended) = mpsc::channel();
    let (taken, has_taken) = mpsc::channel();
    let (journal, id) = (Arc::clone(journal), id.to_owned());
    let thread = thread::spawn(move || {
      let unwinding = panic::catch_unwind(AssertUnwindSafe(|| {
        let _turn = journal.core.log_turn(&id);
        taken.send(()).expect("the replay waits for the turn");
        if ended.recv().unwrap_or_default() {
          panic::resume_unwind(Box::new("the change panics"));
        }
      }));
      drop(unwinding);
    });
    has_taken.recv_timeout(limit()).expect("the turn of a free log");
    Self { end, thread }
  }

  fn end(self, unwinds: bool) {
    self.end.send(unwinds).expect("the thread has the turn");
    self.thread.join().expect("the turn ends");
  }
}

/// How long a call that has to run may take.
fn limit() -> Duration {
  dilated(Duration::from_secs(5))
}

struct Scene {
  journal: Arc<FileJournal>,
  holders: BTreeMap<String, Holder>,
  /// The writes and the deletes of each log that have not returned.
  open: BTreeMap<String, (usize, usize)>,
  deletes_done: usize,
  sequence_nr: u64,
  returned: mpsc::Receiver<(String, Change)>,
  returns: mpsc::Sender<(String, Change)>,
  watch: Rc<RefCell<Watch>>,
  _dir: TempDir,
}

impl Scene {
  fn new(watch: Rc<RefCell<Watch>>) -> Self {
    let dir = TempDir::new("log-turn-mbt");
    let (returns, returned) = mpsc::channel();
    Self {
      journal: Arc::new(FileJournal::open(dir.path(), file_dispatcher()).expect("open the journal")),
      holders: BTreeMap::new(),
      open: ["orders", "payments"].map(|id| (id.to_owned(), (0, 0))).into(),
      deletes_done: 0,
      sequence_nr: 0,
      returned,
      returns,
      watch,
      _dir: dir,
    }
  }

  /// Starts `change` on a thread of its own. A delete takes no event away, so each write stays visible.
  fn start(&mut self, id: String, change: Change) {
    self.sequence_nr += 1;
    let calls = self.open.get_mut(&id).expect("a log of the model");
    match change {
      | Change::Write => calls.0 += 1,
      | Change::Delete => calls.1 += 1,
    }
    let (journal, returns, sequence_nr) = (Arc::clone(&self.journal), self.returns.clone(), self.sequence_nr);
    thread::spawn(move || {
      match change {
        | Change::Write => {
          let batch = JournalWriteBatch::new(id.as_str().into(), vec![record(&id, sequence_nr)]).expect("batch");
          assert_eq!(driver().drive(journal.write_messages(vec![batch])), Ok(Ok(vec![Ok(())])));
        },
        | Change::Delete => assert_eq!(driver().drive(journal.delete_messages_to(&id, 0)), Ok(Ok(()))),
      }
      drop(journal);
      // The replay may have ended.
      drop(returns.send((id, change)));
    });
  }

  fn end_turn(&mut self, id: &str, unwinds: bool) {
    self.holders.remove(id).expect("a change has the turn").end(unwinds);
  }

  /// Takes the next call that returns within `time`.
  fn call_returns(&mut self, time: Duration) -> bool {
    let Ok((id, change)) = self.returned.recv_timeout(time) else {
      return false;
    };
    let calls = self.open.get_mut(&id).expect("a log of the model");
    match change {
      | Change::Write => calls.0 -= 1,
      | Change::Delete => {
        calls.1 -= 1;
        self.deletes_done += 1;
      },
    }
    true
  }

  /// Waits until every call of a free log has returned. A call that never does stays in the observed state.
  /// Then gives the calls of the held logs the time to return, which they must not use.
  fn settle(&mut self) {
    while self.open.iter().any(|(id, calls)| *calls != (0, 0) && !self.holders.contains_key(id)) {
      if !self.call_returns(limit()) {
        return;
      }
    }
    while self.open.values().any(|calls| *calls != (0, 0)) && self.call_returns(dilated(Duration::from_millis(10))) {}
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    for (_, holder) in mem::take(&mut self.holders) {
      holder.end(false);
    }
    while self.open.values().any(|calls| *calls != (0, 0)) && self.call_returns(limit()) {}
  }
}

impl ReplayDriver for Scene {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    action.clone_into(&mut self.watch.borrow_mut().action);
    if action == "init" {
      *self = Self::new(Rc::clone(&self.watch));
      return Ok(());
    }
    let id = String::deserialize(step.nondet_pick("id").expect("a persistence ID").clone())?;
    match action {
      | "takeTurn" => {
        let holder = Holder::take(&self.journal, &id);
        self.holders.insert(id, holder);
      },
      | "writeRuns" | "writeWaits" | "mutantWriteOverlaps" | "mutantSharesTurn" => self.start(id, Change::Write),
      | "deleteRuns" | "deleteWaits" | "mutantDeleteOverlaps" => self.start(id, Change::Delete),
      | "endTurn" | "mutantWakesNobody" => self.end_turn(&id, false),
      | "unwindTurn" => self.end_turn(&id, true),
      | other => panic!("unexpected action {other}"),
    }
    self.settle();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Scene {
  type State = Observed;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Scene> for Observed {
  fn from_driver(scene: &Scene) -> QuintResult<Self> {
    let log = |(id, (writes, deletes)): (&String, &(usize, usize))| {
      let held = scene.journal.core.meta.lock().expect("meta").changing.contains(id);
      (id.clone(), Log { held, waiting_writes: *writes, waiting_deletes: *deletes })
    };
    let events = |id| replay_all(&scene.journal, id).expect("replay").len();
    Ok(Self {
      logs: scene.open.iter().map(log).collect(),
      writes_done: scene.open.keys().map(|id| events(id)).sum(),
      deletes_done: scene.deletes_done,
      first: Some(Rc::clone(&scene.watch)),
    })
  }
}

/// Replays walks of the model that take `step`, and returns its first difference from the journal.
fn replay(step: &str) -> Result<(), Difference> {
  let watch = Rc::new(RefCell::new(Watch::default()));
  let config = Config {
    test_name: step.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: None,
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  let scene = Scene::new(Rc::clone(&watch));
  let verdict = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => {
      let entry = format!("file_journal_log_turn_impl/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, scene)
    },
    | ReplayMode::Live => run_test(scene, config),
  };
  let difference = watch.borrow_mut().difference.take();
  match (verdict, difference) {
    | (Ok(()), None) => Ok(()),
    | (Err(_), Some(difference)) => Err(difference),
    | (verdict, _) => panic!("{step}: the replay stopped without a difference: {verdict:?}"),
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn file_journal_log_turns_match_quint_spec() {
  if let Err(difference) = replay("step") {
    panic!("the journal leaves its model: {difference:?}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn file_journal_log_turns_reject_mutants() {
  // A write that takes no turn runs next to the change that has it. The real one waits.
  let difference = replay("mutantWriteStep").expect_err("a write overlaps a change");
  assert_eq!(difference.action, "mutantWriteOverlaps");
  assert_eq!(difference.model.writes_done, difference.real.writes_done + 1);
  let [(model, real)] = difference.logs()[..] else { panic!("one log differs: {difference:?}") };
  assert_eq!(real, Log { waiting_writes: model.waiting_writes + 1, ..model });

  // The same for a delete.
  let difference = replay("mutantDeleteStep").expect_err("a delete overlaps a change");
  assert_eq!(difference.action, "mutantDeleteOverlaps");
  assert_eq!(difference.model.deletes_done, difference.real.deletes_done + 1);
  let [(model, real)] = difference.logs()[..] else { panic!("one log differs: {difference:?}") };
  assert_eq!(real, Log { waiting_deletes: model.waiting_deletes + 1, ..model });

  // A turn that ends without a wakeup strands its waiters. The real ones run.
  let difference = replay("mutantWakeStep").expect_err("a turn wakes nobody");
  assert_eq!(difference.action, "mutantWakesNobody");
  let [(model, real)] = difference.logs()[..] else { panic!("one log differs: {difference:?}") };
  assert!(!model.held && model.waiting_writes + model.waiting_deletes > 0, "{model:?}");
  assert_eq!(real, Log::default());

  // One turn for all logs holds up a write of a free log. The real one runs.
  let difference = replay("mutantSharedStep").expect_err("a change holds up another log");
  assert_eq!(difference.action, "mutantSharesTurn");
  assert_eq!(difference.model.writes_done + 1, difference.real.writes_done);
  let [(model, real)] = difference.logs()[..] else { panic!("one log differs: {difference:?}") };
  assert_eq!((model.held, model.waiting_writes, real), (false, 1, Log::default()));
}
