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
  collections::BTreeMap,
  env, fs,
  future::Future,
  path::{Path, PathBuf},
  pin::Pin,
  process,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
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
use fraktor_persistence_port::{
  journal::{JournalPort, JournalRecord, JournalWriteBatch, ReplayRead},
  PersistencePluginId,
};
use fraktor_persistence_testkit::dilated;
use serde::{Deserialize, Serialize};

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

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Frame {
  action: String,
  phase: String,
  polls: usize,
  waits: usize,
  notified: bool,
  wake_issued: bool,
  deliveries: usize,
  raw_offset: u64,
  delivered_rows: u64,
  last_page: String,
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
  let mut journal = FileJournal::open(dir).expect("open file journal");
  let rows = vec![record(1, "A"), record(2, "A"), record(2, "B"), record(3, "B")];
  let batch = JournalWriteBatch::new("orders".into(), rows).expect("batch");
  assert_eq!(driver.drive(journal.write_messages(vec![batch])).expect("driver").expect("write"), vec![Ok(())]);
  journal
}

fn push_frame(frames: &Mutex<Vec<Frame>>, action: &str, update: impl FnOnce(&mut Frame)) {
  let mut log = frames.lock().expect("frames lock");
  let mut frame = log.last().cloned().unwrap_or_default();
  frame.action = action.into();
  update(&mut frame);
  log.push(frame);
}

struct ScriptedFuture {
  actions: Vec<String>,
  frames: Arc<Mutex<Vec<Frame>>>,
  parked: Arc<AtomicBool>,
  polls: Arc<AtomicUsize>,
  stop_after_wait: bool,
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
    if this.stop_after_wait && this.polls.fetch_add(1, Ordering::SeqCst) == 1 {
      return Poll::Ready(());
    }
    match this.next_action().as_deref() {
      | Some("pollReady") => {
        push_frame(&this.frames, "pollReady", |f| {
          (f.phase, f.polls, f.notified, f.wake_issued, f.deliveries) =
            ("ready".into(), f.polls + 1, false, false, f.deliveries + 1);
        });
        Poll::Ready(())
      },
      | Some("pollPending") => {
        push_frame(&this.frames, "pollPending", |f| (f.phase, f.polls) = ("pending".into(), f.polls + 1));
        while this.next_action().as_deref() == Some("wake") {
          cx.waker().wake_by_ref();
          push_frame(&this.frames, "wake", |f| (f.notified, f.wake_issued) = (true, true));
        }
        if this.next_action().as_deref() == Some("enterWait") {
          push_frame(&this.frames, "enterWait", |f| (f.phase, f.waits) = ("waiting".into(), f.waits + 1));
          this.parked.store(true, Ordering::SeqCst);
        }
        Poll::Pending
      },
      | Some("resumeWait") => {
        push_frame(&this.frames, "resumeWait", |f| {
          (f.phase, f.notified, f.wake_issued) = ("pollable".into(), false, false)
        });
        if this.next_action().as_deref() == Some("pollReady") {
          push_frame(&this.frames, "pollReady", |f| {
            (f.phase, f.polls, f.notified, f.wake_issued, f.deliveries) =
              ("ready".into(), f.polls + 1, false, false, f.deliveries + 1);
          });
          return Poll::Ready(());
        }
        Poll::Pending
      },
      | other => panic!("unexpected scripted action during poll: {other:?}"),
    }
  }
}

fn observe(route: Route, steps: &[Frame]) -> Vec<Frame> {
  let actions: Vec<String> = steps.iter().map(|s| s.action.clone()).collect();
  let frames =
    Arc::new(Mutex::new(vec![Frame { action: "init".into(), phase: "pollable".into(), ..Frame::default() }]));
  let (parked, polls) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicUsize::new(0)));
  let shutdown = DriverShutdown::new();
  let timeout = if actions.iter().any(|a| a == "interruptTimeout") {
    dilated(Duration::from_millis(15))
  } else {
    dilated(Duration::from_secs(5))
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

  let outcome = driver.drive(ScriptedFuture {
    actions: actions.clone(),
    frames: Arc::clone(&frames),
    parked,
    polls,
    stop_after_wait: actions.last().map(String::as_str) == Some("enterWait"),
  });
  if let Some(handle) = trigger {
    handle.join().expect("join shutdown trigger");
  }
  match outcome {
    | Ok(()) => {},
    | Err(DriverError::TimedOut) => {
      push_frame(&frames, "interruptTimeout", |f| {
        (f.phase, f.notified, f.wake_issued) = ("timeout".into(), false, false)
      });
    },
    | Err(DriverError::Shutdown) => {
      push_frame(&frames, "interruptShutdown", |f| {
        (f.phase, f.notified, f.wake_issued) = ("shutdown".into(), false, false)
      });
    },
  }

  let page_steps = actions.iter().filter(|a| a.as_str() == "readPage").count();
  if page_steps > 0 {
    let (temp, page_driver) = (TempDir::new(), SyncDriver::new().with_timeout(dilated(Duration::from_secs(5))));
    let journal = seed_journal(&temp.0, &page_driver);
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
    let (mut raw_offset, mut delivered_rows, mut saw_boundary) = (0u64, 0u64, false);
    for _ in 0..page_steps {
      let req = ReplayRead {
        persistence_id: "orders",
        session_id: 1,
        batch_id: 1,
        from_sequence_nr: 1,
        to_sequence_nr: 3,
        raw_offset,
        max: 2,
      };
      let rows = match route {
        | Route::Direct => page_driver
          .drive(direct_journal.as_ref().expect("journal").replay_messages(req))
          .expect("driver")
          .expect("page"),
        | Route::Registry => page_driver
          .drive_journal_replay(&mut registry, Some(&plugin_id), |j| j.replay_messages_erased(req))
          .expect("driver")
          .expect("page"),
      };
      raw_offset = raw_offset.saturating_add(rows.len() as u64);
      delivered_rows = delivered_rows.saturating_add(rows.len() as u64);
      saw_boundary |= rows.iter().any(|r| r.sequence_nr == 2 && r.writer_uuid == "B");
      let page_text = rows.iter().map(|r| format!("{}/{}", r.sequence_nr, r.writer_uuid)).collect::<Vec<_>>().join(",");
      push_frame(&frames, "readPage", |f| {
        (f.raw_offset, f.delivered_rows, f.last_page, f.saw_boundary_writer) =
          (raw_offset, delivered_rows, page_text, saw_boundary);
      });
    }
  }
  let out = frames.lock().expect("frames lock").clone();
  out
}

fn replay(json: &str, route: Route) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("valid trace json");
  if runs.is_empty() {
    return Err("empty trace set".into());
  }
  for (name, steps) in runs {
    let actual = observe(route, &steps);
    if steps.len() != actual.len() {
      return Err(format!("{name}: expected {} frames, got {}", steps.len(), actual.len()));
    }
    for (index, (expected, observed)) in steps.iter().zip(actual).enumerate() {
      let want_map = serde_json::to_value(expected).expect("serialize expected");
      let got_map = serde_json::to_value(observed).expect("serialize observed");
      for (field, want) in want_map.as_object().expect("json object") {
        let got = &got_map[field];
        if want != got {
          return Err(format!("{name} step {index} {}.{field}: expected {want}, got {got}", expected.action));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn std_driver_and_file_journal_replay_all_runs() {
  let traces = include_str!("persistence_std_driver_traces.json");
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(traces).expect("parse positive traces");
  assert_eq!(runs.len(), 5);
  for route in [Route::Direct, Route::Registry] {
    assert_eq!(replay(traces, route), Ok(()), "positive replay failed for {route:?}");
  }
}

#[test]
fn std_driver_and_file_journal_reject_broken_traces() {
  for route in [Route::Direct, Route::Registry] {
    assert_eq!(
      replay(include_str!("persistence_std_driver_BugMissedWake_traces.json"), route),
      Err("wakeBeforeWaitLatchTest step 2 wake.notified: expected false, got true".into()),
      "missed wake mutant must diverge for {route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_std_driver_BugDuplicateDelivery_traces.json"), route),
      Err("immediateDeliveryTest step 1 pollReady.deliveries: expected 2, got 1".into()),
      "duplicate delivery mutant must diverge for {route:?}"
    );
    assert_eq!(
      replay(include_str!("persistence_std_driver_BugSkippedBoundaryWriter_traces.json"), route),
      Err("coalescedWakeAndPagedBoundaryTest step 8 readPage.deliveredRows: expected 3, got 4".into()),
      "skipped boundary writer mutant must diverge for {route:?}"
    );
  }
}
