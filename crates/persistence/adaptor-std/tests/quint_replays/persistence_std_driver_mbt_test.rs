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

//! Real-path MBT replay of `persistence_std_driver.qnt` over `SyncDriver`, `FileJournal`,
//! and `StdPluginRegistry` across both direct and registry paths (#945).

use std::{
  env, fs,
  future::Future,
  path::{Path, PathBuf},
  pin::Pin,
  process,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll},
  thread,
  time::Duration,
};

use fraktor_persistence_adaptor_std::{
  driver::{DriverError, DriverShutdown, SyncDriver},
  storage::FileJournal,
  StdPluginRegistry,
};
use fraktor_persistence_kernel::replay::collect_replay;
use fraktor_persistence_port::{
  journal::{JournalPort, JournalRecord, JournalWriteBatch},
  registry::ErasedJournal,
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_std_driver_contract.qnt";

static NEXT_MBT_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new() -> Self {
    let id = NEXT_MBT_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-persist-mbt-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).ok();
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Route {
  Direct,
  Registry,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Frame {
  phase: String,
  polls: usize,
  waits: usize,
  notified: bool,
  wake_issued: bool,
  deliveries: usize,
  next_number: u64,
  delivered_rows: u64,
  last_batch: String,
  saw_boundary_writer: bool,
}

fn record(seq: u64, writer: &str) -> JournalRecord {
  JournalRecord {
    persistence_id: "orders".into(),
    sequence_nr: seq,
    payload: vec![seq as u8],
    serializer_id: 1,
    manifest: "mbt".into(),
    adapter_manifest: String::new(),
    writer_uuid: writer.into(),
    timestamp_millis: seq * 10,
    tags: Vec::new(),
    deleted: false,
  }
}

fn seed_journal(dir: &Path, driver: &SyncDriver) -> FileJournal {
  let journal = FileJournal::open(dir).expect("open file journal");
  let rows = vec![record(1, "A"), record(2, "A"), record(2, "B"), record(3, "B")];
  let batch = JournalWriteBatch::new("orders".into(), rows).expect("batch");
  assert_eq!(driver.drive(journal.write_messages(vec![batch])).expect("driver").expect("write"), vec![Ok(())]);
  journal
}

fn push_frame(frames: &Mutex<Vec<Frame>>, update: impl FnOnce(&mut Frame)) {
  let mut log = frames.lock().expect("frames lock");
  let mut frame = log.last().cloned().unwrap_or_default();
  update(&mut frame);
  log.push(frame);
}

struct ScriptedFuture {
  actions: Vec<String>,
  frames: Arc<Mutex<Vec<Frame>>>,
  parked: Arc<AtomicBool>,
}

impl ScriptedFuture {
  fn next_action(&self) -> Option<String> {
    let idx = self.frames.lock().expect("frames lock").len();
    self.actions.get(idx).cloned()
  }
}

impl Future for ScriptedFuture {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.get_mut();
    match this.next_action().as_deref() {
      | Some("pollReady") => {
        push_frame(&this.frames, |f| {
          (f.phase, f.polls, f.notified, f.wake_issued, f.deliveries) =
            ("ready".into(), f.polls + 1, false, false, f.deliveries + 1);
        });
        Poll::Ready(())
      },
      | Some("pollPending") => {
        push_frame(&this.frames, |f| (f.phase, f.polls) = ("pending".into(), f.polls + 1));
        while this.next_action().as_deref() == Some("wake") {
          cx.waker().wake_by_ref();
          push_frame(&this.frames, |f| (f.notified, f.wake_issued) = (true, true));
        }
        if this.next_action().as_deref() == Some("enterWait") {
          push_frame(&this.frames, |f| (f.phase, f.waits) = ("waiting".into(), f.waits + 1));
          this.parked.store(true, Ordering::SeqCst);
        }
        Poll::Pending
      },
      | Some("resumeWait") => {
        push_frame(&this.frames, |f| (f.phase, f.notified, f.wake_issued) = ("pollable".into(), false, false));
        if this.next_action().as_deref() == Some("pollReady") {
          push_frame(&this.frames, |f| {
            (f.phase, f.polls, f.notified, f.wake_issued, f.deliveries) =
              ("ready".into(), f.polls + 1, false, false, f.deliveries + 1);
          });
          return Poll::Ready(());
        }
        if this.next_action().is_none() {
          return Poll::Ready(());
        }
        Poll::Pending
      },
      | None => Poll::Ready(()),
      | other => panic!("unexpected scripted action during poll: {other:?}"),
    }
  }
}

/// Runs the driver once over `actions` and gives the state after the last one. When no action is
/// left, the operation must complete without a record, or time out if nothing has woken it.
fn observe(route: Route, actions: &[String]) -> Frame {
  let frames = Arc::new(Mutex::new(vec![Frame { phase: "pollable".into(), next_number: 1, ..Frame::default() }]));
  let parked = Arc::new(AtomicBool::new(false));
  let shutdown = DriverShutdown::new();
  let timeout = if actions.iter().any(|a| a == "wake" || a == "interruptShutdown") {
    dilated(Duration::from_secs(5))
  } else {
    dilated(Duration::from_millis(15))
  };
  let driver = SyncDriver::new().with_shutdown(shutdown.clone()).with_timeout(timeout);

  let trigger = actions.iter().any(|a| a == "interruptShutdown").then(|| {
    let parked_flag = Arc::clone(&parked);
    thread::spawn(move || {
      while !parked_flag.load(Ordering::SeqCst) {
        thread::sleep(dilated(Duration::from_millis(2)));
      }
      shutdown.trigger();
    })
  });

  let outcome = driver.drive(ScriptedFuture { actions: actions.to_vec(), frames: Arc::clone(&frames), parked });
  if let Some(handle) = trigger {
    handle.join().expect("join shutdown trigger");
  }
  let last = {
    let log = frames.lock().expect("frames lock");
    (log.len() == actions.len()).then(|| log.last().cloned().expect("a record"))
  };
  match outcome {
    // Every action is recorded before the driver waits, so its result is the only sign of a lost wake.
    | outcome if last.is_some() => {
      let parked = last.is_some_and(|f| matches!(f.phase.as_str(), "pending" | "waiting") && !f.notified);
      let expected = if parked { Err(DriverError::TimedOut) } else { Ok(()) };
      assert_eq!(outcome, expected, "{route:?}: the result of the driver after {actions:?}");
    },
    | Ok(()) => {},
    | Err(DriverError::TimedOut) => {
      push_frame(&frames, |f| (f.phase, f.notified, f.wake_issued) = ("timeout".into(), false, false));
    },
    | Err(DriverError::Shutdown) => {
      push_frame(&frames, |f| (f.phase, f.notified, f.wake_issued) = ("shutdown".into(), false, false));
    },
    | Err(DriverError::Panicked) => panic!("driver unexpectedly panicked during MBT replay"),
  }

  let batch_steps = actions.iter().filter(|a| a.as_str() == "readBatch").count();
  if batch_steps > 0 {
    let (temp, batch_driver) = (TempDir::new(), SyncDriver::new().with_timeout(dilated(Duration::from_secs(5))));
    let journal = seed_journal(&temp.0, &batch_driver);
    let plugin_id = PersistencePluginId::new("std.journal.mbt").expect("valid id");
    let mut registry = StdPluginRegistry::new();
    let direct_journal = match route {
      | Route::Direct => Some(journal),
      | Route::Registry => {
        registry.register_journal(plugin_id.clone(), journal);
        registry.set_default_journal(plugin_id.clone());
        None
      },
    };
    let (mut next_number, mut delivered_rows, mut saw_boundary) = (1u64, 0u64, false);
    for _ in 0..batch_steps {
      let journal: &dyn ErasedJournal = match &direct_journal {
        | Some(journal) => journal,
        | None => registry.journal(&plugin_id).expect("registered journal"),
      };
      let end = (next_number + 1).min(3);
      let rows = batch_driver
        .drive(collect_replay(journal, "orders", next_number, end, u64::MAX))
        .expect("driver")
        .expect("batch");
      next_number = end + 1;
      delivered_rows = delivered_rows.saturating_add(rows.len() as u64);
      saw_boundary |= rows.iter().any(|r| r.sequence_nr == 2 && r.writer_uuid == "B");
      let text = rows.iter().map(|r| format!("{}/{}", r.sequence_nr, r.writer_uuid)).collect::<Vec<_>>().join(",");
      push_frame(&frames, |f| {
        (f.next_number, f.delivered_rows, f.last_batch, f.saw_boundary_writer) =
          (next_number, delivered_rows, text, saw_boundary);
      });
    }
  }
  let mut log = frames.lock().expect("frames lock");
  assert_eq!(log.len(), actions.len(), "one record for each of {actions:?}");
  log.pop().expect("a record")
}

/// The driver returns only at the end of an operation, so each step runs it again from the start
/// over the actions so far, through both routes to the journal.
#[derive(Default)]
struct Replayed {
  actions: Vec<String>,
  frame: Frame,
}

impl ReplayDriver for Replayed {
  type State = Frame;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.actions.push(match step.action_taken() {
      | "Init" => "init".into(),
      | "PollPending" => "pollPending".into(),
      | "Wake" => "wake".into(),
      | "EnterWait" => "enterWait".into(),
      | "ResumeWait" => "resumeWait".into(),
      | "PollReady" => "pollReady".into(),
      | "ReadBatch" => "readBatch".into(),
      | "Interrupt" => match pick::<String>(step, "reason").as_str() {
        | "timeout" => "interruptTimeout".into(),
        | "shutdown" => "interruptShutdown".into(),
        | other => panic!("unknown interrupt {other}"),
      },
      | other => panic!("unknown action {other}"),
    });
    self.frame = observe(Route::Direct, &self.actions);
    let registry = observe(Route::Registry, &self.actions);
    assert_eq!(registry, self.frame, "{:?} answers as {:?}", Route::Registry, Route::Direct);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.frame.clone())
  }
}

impl Driver for Replayed {
  type State = Frame;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replayed> for Frame {
  fn from_driver(driver: &Replayed) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_driver_and_file_journal_replay_all_runs() {
  let runs: [(&str, usize); 5] = [
    ("immediateDeliveryTest", 2),
    ("wakeBeforeWaitLatchTest", 4),
    ("coalescedWakeAndBatchBoundaryTest", 9),
    ("timeoutInterruptTest", 4),
    ("shutdownInterruptTest", 4),
  ];
  replay_mbt(SPEC, &runs, Replayed::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn std_driver_and_file_journal_reject_broken_traces() {
  let mutants: [Mutant<'_>; 3] = [
    Mutant {
      name: "BugMissedWake",
      run: "wakeBeforeWaitLatchTest",
      edits: &[(r#"pure val BUG: str = "Fixed""#, r#"pure val BUG: str = "BugMissedWake""#)],
      violates: ("wakeNeverMissed", "wake"),
      diverges: "wakeBeforeWaitLatchTest step 2 Wake.notified: expected false, got true",
    },
    Mutant {
      name: "BugDuplicateDelivery",
      run: "immediateDeliveryTest",
      edits: &[(r#"pure val BUG: str = "Fixed""#, r#"pure val BUG: str = "BugDuplicateDelivery""#)],
      violates: ("singleDelivery", "pollReady"),
      diverges: "immediateDeliveryTest step 1 PollReady.deliveries: expected 2, got 1",
    },
    Mutant {
      name: "BugSkippedBoundaryWriter",
      run: "coalescedWakeAndBatchBoundaryTest",
      edits: &[(r#"pure val BUG: str = "Fixed""#, r#"pure val BUG: str = "BugSkippedBoundaryWriter""#)],
      violates: ("noSkippedBoundaryWriter", "readBatch"),
      diverges: "coalescedWakeAndBatchBoundaryTest step 7 ReadBatch.deliveredRows: expected 2, got 3",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Replayed::default);
}

#[test]
fn every_observed_field_is_compared() {
  let observed = serde_json::to_value(Frame::default()).expect("a state");
  assert_eq!(observed.as_object().expect("named fields").len(), 10);
}
