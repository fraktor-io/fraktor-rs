// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/fatal_stop_unwind.qnt` against the executor (#983, #1265).
//!
//! The named runs come from `tests/fatal_stop_unwind_traces.json`, written by
//! `scripts/quint_run_fixtures.py`. `failFatally` marks the system fatal and
//! `drive` enters the system once under its permit, catching the unwind of a
//! cell's drop. The model splits the stop of a drive at its lock, the drop
//! and the unwind; those steps happen inside the drive, so the replay
//! compares the state only where the model is idle again. There the drive
//! must have unwound if the model took `unwind`, and returned otherwise.
//!
//! The negative control replays the mutant `unwind_leaves_fatal_clear`, the
//! behavior before #983: the stop of a drive had no guard, so the unwind of
//! the drop left the fatal mark clear. Its run ends at the unwind, and the
//! executor must differ from the mutant there.

use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use std::panic::{catch_unwind, AssertUnwindSafe};

use serde::Deserialize;

use super::*;
use crate::kernel::actor::actor_path::RootActorPath;
use fraktor_actor_kernel_domain::actor::Address;

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Envelope;
use std::sync::Arc;
use std::sync::Mutex;
use std::vec::Vec;
type DropLog = Arc<Mutex<Vec<&'static str>>>;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Idle,
  Taken,
  Dropping,
  Unwinding,
  Closing,
  Completing,
}

/// The observable part of the model's state.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Phase,
  fatal: bool,
  routes_closed: bool,
  cell_dropped: bool,
  boundary_closed: bool,
  completed: bool,
}

#[derive(Deserialize)]
struct FixtureStep {
  action: String,
  state: Observed,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Runs {
  ends_without_panic_test: Vec<FixtureStep>,
  drop_panic_ends_at_the_next_drive_test: Vec<FixtureStep>,
}

impl Runs {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the fatal stop traces")
  }

  fn all(&self) -> [(&'static str, &[FixtureStep]); 2] {
    [
      ("endsWithoutPanicTest", self.ends_without_panic_test.as_slice()),
      ("dropPanicEndsAtTheNextDriveTest", self.drop_panic_ends_at_the_next_drive_test.as_slice()),
    ]
  }
}

/// A boundary that records its close.
struct LoggingBoundary {
  channel: ChannelBoundary,
  log: DropLog,
}

impl ShardBoundary for LoggingBoundary {
  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.log.lock().unwrap().push("boundary closed");
    self.channel.close();
  }
}

/// An idle actor whose drop is logged and, when `panics`, panics once. It
/// does not panic while the thread already unwinds.
struct DroppedActor {
  log: DropLog,
  panics: bool,
}

impl Drop for DroppedActor {
  fn drop(&mut self) {
    self.log.lock().unwrap().push("cell dropped");
    assert!(!self.panics || std::thread::panicking(), "the cell's drop failed");
  }
}

impl Actor for DroppedActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A system with one idle actor whose cell waits in its mailbox.
struct StopDriver {
  executor: Executor,
  log: DropLog,
  future: TerminationFuture,
  // Whether the last drive unwound.
  unwound: bool,
}

impl StopDriver {
  fn new(drop_panics: bool) -> Self {
    let log = DropLog::default();
    let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "FatalStopUnwind")));
    let executor = Executor::new(root, Arc::new(LoggingBoundary { channel: ChannelBoundary::new(), log: log.clone() }));
    let for_actor = log.clone();
    executor
      .try_spawn_user(Props::new(move || DroppedActor { log: for_actor.clone(), panics: drop_panics }), Some("held"))
      .unwrap();
    executor.run_until_idle();
    let mut future = executor.shared_arc().termination_future();
    assert!(matches!(Pin::new(&mut future).poll(&mut Context::from_waker(Waker::noop())), Poll::Pending));
    Self { executor, log, future, unwound: false }
  }

  fn logged(&self, entry: &str) -> bool {
    self.log.lock().unwrap().contains(&entry)
  }

  fn observe(&self) -> Observed {
    let shared = self.executor.shared_arc();
    Observed {
      phase: Phase::Idle,
      fatal: shared.fatal.load(Ordering::Acquire),
      routes_closed: shared.is_terminated(),
      cell_dropped: self.logged("cell dropped"),
      boundary_closed: self.logged("boundary closed"),
      completed: self.future.is_completed(),
    }
  }

  /// Applies an action of the model; the steps inside a drive do nothing.
  fn apply(&mut self, action: &str) {
    match action {
      | "failFatally" => self.executor.shared_arc().mark_fatal(),
      | "drive" => {
        let executor = &self.executor;
        let result = catch_unwind(AssertUnwindSafe(|| Executor::lend(executor, |_| ())));
        self.unwound = result.is_err();
      },
      | "release" | "dropCell" | "unwind" | "closeBoundary" | "complete" => {},
      | action => panic!("unknown fatal stop action: {action}"),
    }
  }
}

fn driver_for(action: &str) -> StopDriver {
  match action {
    | "initWith(true)" => StopDriver::new(true),
    | "initWith(false)" => StopDriver::new(false),
    | action => panic!("a run starts with initWith, not {action}"),
  }
}

/// The first idle step of `run` where the executor differs from the model,
/// with both states.
fn first_difference(run: &[FixtureStep]) -> Option<(usize, Observed, Observed)> {
  let (first, rest) = run.split_first().expect("a run has its init");
  let mut driver = driver_for(&first.action);
  for (index, step) in rest.iter().enumerate() {
    driver.apply(&step.action);
    if step.state.phase != Phase::Idle {
      continue;
    }
    // A drive that the model ends by `unwind` panics, and any other returns.
    assert_eq!(driver.unwound, step.action == "unwind", "the drive before step {} ({})", index + 1, step.action);
    let rust = driver.observe();
    if rust != step.state {
      return Some((index + 1, step.state.clone(), rust));
    }
  }
  None
}

#[test]
fn fatal_stop_replays_every_run_of_the_spec() {
  let runs = Runs::load(include_str!("../../../../fraktor-actor/tests/fatal_stop_unwind_traces.json"));
  for (run, steps) in runs.all() {
    assert!(!steps.is_empty(), "{run} is in the fixture");
    assert_eq!(first_difference(steps), None, "{run}");
  }
}

#[test]
fn fatal_stop_rejects_the_unwind_that_leaves_the_mark_clear() {
  let runs =
    Runs::load(include_str!("../../../../fraktor-actor/tests/fatal_stop_unwind_unwind_leaves_fatal_clear_traces.json"));
  let steps = runs.drop_panic_ends_at_the_next_drive_test.as_slice();
  assert!(!steps.is_empty(), "the mutant's run is in its fixture");
  let Some((index, model, rust)) = first_difference(steps) else {
    panic!("the executor follows the mutant");
  };
  // The last step is the one the mutant changes.
  assert_eq!(index, steps.len() - 1, "the executor differs from the mutant at another step");
  assert_eq!(steps[index].action, "unwind");
  assert!(!model.fatal && rust.fatal, "the mutant leaves the mark clear and the executor keeps it");
}
