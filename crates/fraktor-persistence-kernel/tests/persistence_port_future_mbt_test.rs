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

//! Each action has an observation at construction, poll, wake, wait or return.
//! The script supplies only stimuli. The worker records the observed frames.

use std::{
  collections::BTreeMap,
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Wake, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::PortFuture;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Frame {
  action: String,
  phase: String,
  polls: usize,
  waits: usize,
  notified: bool,
  terminal_count: usize,
}

struct Worker {
  actions: Vec<String>,
  observations: Mutex<Vec<Frame>>,
}

impl Worker {
  fn next(&self) -> Option<&str> {
    self.actions.get(self.observations.lock().unwrap().len()).map(String::as_str)
  }

  fn record(&self, action: &str, phase: &str) {
    let mut log = self.observations.lock().unwrap();
    let mut frame = log.last().cloned().unwrap_or_default();
    frame.action = action.into();
    frame.phase = phase.into();
    match action {
      | "init" => {},
      | "pending" => frame.polls += 1,
      | "wait" => frame.waits += 1,
      | "resume" => frame.notified = false,
      | "ready" => {
        frame.polls += 1;
        frame.terminal_count += 1;
      },
      | "shutdown" | "timeout" => frame.terminal_count += 1,
      | other => panic!("unexpected driver action {other}"),
    }
    log.push(frame);
  }

  fn fire_wakes(&self, waker: &Waker) {
    let start = self.observations.lock().unwrap().len();
    for _ in self.actions[start..].iter().take_while(|action| *action == "wake") {
      waker.wake_by_ref();
    }
  }

  fn wait(&self, waker: &Waker) -> Result<(), &'static str> {
    self.record("wait", "waiting");
    self.fire_wakes(waker);
    match self.next() {
      | Some("shutdown") => Err("shutdown"),
      | Some("timeout") => Err("timeout"),
      | _ => {
        assert!(self.observations.lock().unwrap().last().unwrap().notified, "resume without a wake");
        self.record("resume", "pollable");
        Ok(())
      },
    }
  }

  fn run(&self, op: impl PortFuture<Output = ()>, waker: &Waker) {
    self.record("init", "pollable");
    let outcome = drive(op, waker, || self.wait(waker)).err().unwrap_or("ready");
    self.record(outcome, outcome);
    self.fire_wakes(waker);
  }
}

impl Wake for Worker {
  fn wake(self: Arc<Self>) {
    let mut log = self.observations.lock().unwrap();
    let mut frame = log.last().unwrap().clone();
    frame.action = "wake".into();
    frame.notified = true;
    log.push(frame);
  }
}

struct Operation<'a>(&'a Worker);

impl Future for Operation<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    match self.0.next() {
      | Some("pending") => {
        self.0.record("pending", "pending");
        self.0.fire_wakes(cx.waker());
        Poll::Pending
      },
      | Some("ready") => Poll::Ready(()),
      | other => panic!("unexpected poll before {other:?}"),
    }
  }
}

fn observe(steps: &[Frame]) -> Vec<Frame> {
  let actions = steps.iter().map(|step| step.action.clone()).collect();
  let worker = Arc::new(Worker { actions, observations: Mutex::new(Vec::new()) });
  let waker = Waker::from(Arc::clone(&worker));
  worker.run(Operation(&worker), &waker);
  drop(waker);
  Arc::into_inner(worker).unwrap().observations.into_inner().unwrap()
}

fn replay(json: &str) -> Result<(), String> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).unwrap();
  if runs.is_empty() {
    return Err("empty trace set".into());
  }
  for (name, steps) in runs {
    let actual = observe(&steps);
    if steps.len() != actual.len() {
      return Err(format!("{name}: expected {} frames, got {}", steps.len(), actual.len()));
    }
    for (index, (expected, observed)) in steps.iter().zip(actual).enumerate() {
      let fields = serde_json::to_value(expected).unwrap();
      let actual = serde_json::to_value(observed).unwrap();
      for (field, want) in fields.as_object().unwrap() {
        let got = &actual[field];
        if want != got {
          return Err(format!("{name} step {index} {}.{field}: expected {want}, got {got}", expected.action));
        }
      }
    }
  }
  Ok(())
}

#[test]
fn synchronous_driver_replays_all_runs() {
  let traces = include_str!("persistence_port_future_traces.json");
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(traces).unwrap();
  assert_eq!(runs.len(), 5);
  assert_eq!(replay(traces), Ok(()));
}

#[test]
fn synchronous_driver_rejects_broken_traces() {
  assert_eq!(
    replay(include_str!("persistence_port_future_BugWakeCompletes_traces.json")),
    Err("wakeBeforeWaitTest step 2 wake.terminalCount: expected 1, got 0".into())
  );
  assert_eq!(
    replay(include_str!("persistence_port_future_BugSkippedWait_traces.json")),
    Err("delayedWakeTest step 2 wait.waits: expected 0, got 1".into())
  );
  assert_eq!(
    replay(include_str!("persistence_port_future_BugStickyWake_traces.json")),
    Err("wakeBeforeWaitTest step 5 resume.notified: expected true, got false".into())
  );
}
