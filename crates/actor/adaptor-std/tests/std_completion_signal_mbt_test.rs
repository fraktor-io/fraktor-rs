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

//! Replays the named runs of `crates/actor/adaptor-std/specs/interface/std_completion_signal_contract.qnt`
//! from `std_completion_signal_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_completion_signal`) on the
//! completion signal of the real [`StdExecutionHost`] (#2598).

use std::{
  collections::BTreeMap,
  sync::{
    mpsc::{channel, Receiver},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_adaptor_std::StdExecutionHost;
use fraktor_actor_port::{CompletionSignal, ExecutionHost};
use serde::Deserialize;

mod test_support;
use test_support::dilated;

/// How long a waiter that is about to call `wait` gets to return wrongly where
/// the model expects it to block. The replay does not see the condition
/// variable start waiting; it counts the waiter as blocked when it has not
/// returned by then, and the next notification must release this same waiter.
const BLOCKED_GRACE: Duration = Duration::from_millis(300);
/// How long a waiter gets to report that it is calling `wait`, or to return
/// where the model expects it to return.
const WAKE_LIMIT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  notifies: usize,
  waiting: bool,
  returned: usize,
}

#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  s: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  model: Observed,
  real: Observed,
}

struct Replay {
  signal: Arc<dyn CompletionSignal>,
  notifies: usize,
  returned: usize,
  blocked: Option<Receiver<()>>,
}

impl Replay {
  fn new() -> Self {
    let signal = StdExecutionHost.new_completion_signal().expect("the standard host can wait without a deadline");
    Self { signal: Arc::from(signal), notifies: 0, returned: 0, blocked: None }
  }

  fn notify(&mut self) {
    self.signal.notify();
    self.notifies += 1;
    if let Some(blocked) = self.blocked.take() {
      blocked.recv_timeout(dilated(WAKE_LIMIT)).expect("the notification wakes the blocked waiter");
      self.returned += 1;
    }
  }

  /// Waits on a thread of its own. The waiter reports right before it calls
  /// `wait`, and the replay reads the outcome only after that report: the
  /// report shows the waiter thread runs and is about to wait, not that the
  /// condition variable inside has started waiting. Where `expected` returns,
  /// the waiter gets `WAKE_LIMIT` to return; where it blocks, a waiter that
  /// has not returned after `BLOCKED_GRACE` counts as blocked, and `notify`
  /// then requires this waiter to return. A waiter no notification releases
  /// is left behind, so the test still ends.
  fn begin_wait(&mut self, expected: &Observed) {
    let signal = Arc::clone(&self.signal);
    let (calling, called) = channel();
    let (returned, waited) = channel();
    drop(thread::spawn(move || {
      calling.send(()).unwrap_or(());
      signal.wait();
      returned.send(()).unwrap_or(());
    }));
    called.recv_timeout(dilated(WAKE_LIMIT)).expect("the waiter is about to call wait");
    let limit = if expected.waiting { BLOCKED_GRACE } else { WAKE_LIMIT };
    match waited.recv_timeout(dilated(limit)) {
      | Ok(()) => self.returned += 1,
      | Err(_) => self.blocked = Some(waited),
    }
  }

  fn step(&mut self, action: &str, expected: &Observed) {
    match action {
      | "notify" => self.notify(),
      | "beginWait" => self.begin_wait(expected),
      | other if other.starts_with("initWith(") => {},
      | other => panic!("unknown action in std_completion_signal trace: {other}"),
    }
  }

  fn observed(&self) -> Observed {
    Observed { notifies: self.notifies, waiting: self.blocked.is_some(), returned: self.returned }
  }
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(include_str!("std_completion_signal_traces.json"))
    .expect("std_completion_signal fixture decodes");
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (step, row) in rows.iter().enumerate() {
    replay.step(&row.action, &row.s);
    let real = replay.observed();
    if real != row.s {
      return Err(Diverged { step, action: row.action.clone(), model: row.s.clone(), real });
    }
  }
  Ok(())
}

#[test]
fn std_completion_signal_replays_positive_runs() {
  for run in ["waitBlocksUntilNotifyTest", "notifyBeforeWaitIsKeptTest", "laterWaitsReturnTest"] {
    replay(run).unwrap_or_else(|error| {
      panic!("{run} diverged at step {} ({}): model {:?}, real {:?}", error.step, error.action, error.model, error.real)
    });
  }
}

#[test]
fn std_completion_signal_rejects_negative_control_runs() {
  // Each broken run must leave the real signal at its action: a lost or
  // consumed notification blocks a wait the real signal lets return, and a
  // wait without a notification returns where the real one blocks.
  for (run, action, model_waits, real_waits) in [
    ("forgetEarlyNotifyViolatesInvariantTest", "beginWait", true, false),
    ("oneShotWakeViolatesInvariantTest", "beginWait", true, false),
    ("wakeWithoutNotifyViolatesInvariantTest", "beginWait", false, true),
  ] {
    let error = replay(run).expect_err(&format!("broken run {run} must diverge from the real signal"));
    assert_eq!(error.action, action, "unexpected divergence for {run}: {error:?}");
    assert_eq!((error.model.waiting, error.real.waiting), (model_waits, real_waits), "{run}: {error:?}");
  }
}
