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

//! Replays `crates/actor/kernel/specs/interface/serialized_suspendable_execution_context_contract.qnt`
//! (written by `scripts/quint_fixtures/serialized_suspendable_execution_context.py`)
//! against a real `SerializedSuspendableExecutionContext` on an underlying
//! context that holds each submitted sweep until the trace runs it (#69).

use core::num::NonZeroUsize;
use fraktor_actor_port::ExecutionFailure;
use std::{
  collections::{BTreeMap, VecDeque},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::{
  actor::scheduler::TaskExecutor, execution_context::SerializedSuspendableExecutionContext,
};
use serde::Deserialize;

type Task = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct ManualContext {
  sweeps: Mutex<VecDeque<Task>>,
  submissions: AtomicUsize,
}

impl TaskExecutor for ManualContext {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.submissions.fetch_add(1, Ordering::SeqCst);
    self.sweeps.lock().expect("sweeps lock").push_back(task);
    Ok(())
  }
}

#[derive(Debug, PartialEq, Eq)]
enum Operation {
  Execute(bool),
  Suspend,
  Resume,
  Sweep,
}

impl Operation {
  fn parse(action: &str) -> Self {
    match action {
      | "execute(true)" => Self::Execute(true),
      | "execute(false)" => Self::Execute(false),
      | "suspend" => Self::Suspend,
      | "resume" => Self::Resume,
      | "sweep" => Self::Sweep,
      | _ => panic!("unknown Quint action {action}"),
    }
  }
}

struct Runtime {
  context: Arc<ManualContext>,
  sec: SerializedSuspendableExecutionContext,
  ran: Arc<Mutex<Vec<usize>>>,
  next_id: usize,
}

impl Runtime {
  fn new(throughput: usize) -> Self {
    let context = Arc::new(ManualContext::default());
    let throughput = NonZeroUsize::new(throughput).expect("a positive throughput");
    let sec = SerializedSuspendableExecutionContext::new(throughput, context.clone());
    Self { context, sec, ran: Arc::default(), next_id: 0 }
  }

  fn apply(&mut self, operation: &Operation) {
    match operation {
      | Operation::Execute(suspends) => {
        let (id, ran, sec, suspends) = (self.next_id, self.ran.clone(), self.sec.clone(), *suspends);
        self.next_id += 1;
        self
          .sec
          .execute(Box::new(move || {
            ran.lock().expect("ran lock").push(id);
            if suspends {
              sec.suspend();
            }
          }))
          .expect("the executor takes the task");
      },
      | Operation::Suspend => self.sec.suspend(),
      | Operation::Resume => self.sec.resume().expect("the context takes the sweep"),
      | Operation::Sweep => {
        let sweep = self.context.sweeps.lock().expect("sweeps lock").pop_front().expect("a submitted sweep");
        sweep();
      },
    }
  }

  fn observe(&self) -> Observation {
    Observation {
      size: self.sec.size(),
      is_empty: self.sec.is_empty(),
      state: self.sec.to_string(),
      pending: self.context.sweeps.lock().expect("sweeps lock").len(),
      submissions: self.context.submissions.load(Ordering::SeqCst),
      ran: self.ran.lock().expect("ran lock").clone(),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
  size: usize,
  is_empty: bool,
  state: String,
  pending: usize,
  submissions: usize,
  ran: Vec<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueuedTask {
  #[serde(rename = "id")]
  _id: usize,
  #[serde(rename = "suspends")]
  _suspends: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  queued: Vec<QueuedTask>,
  on: bool,
  suspended: bool,
  pending: usize,
  submissions: usize,
  ran: Vec<usize>,
}

impl Step {
  fn expected(&self) -> Observation {
    let state = match (self.on, self.suspended) {
      | (false, false) => "Off",
      | (true, false) => "On",
      | (false, true) => "Off & Suspended",
      | (true, true) => "On & Suspended",
    };
    Observation {
      size: self.queued.len(),
      is_empty: self.queued.is_empty(),
      state: state.to_owned(),
      pending: self.pending,
      submissions: self.submissions,
      ran: self.ran.clone(),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct ReplayDifference {
  step: usize,
  expected: Observation,
  actual: Observation,
}

fn replay(steps: &[Step]) -> Option<ReplayDifference> {
  let init = steps.first().expect("a Quint run starts with initWith");
  let throughput = init.action.strip_prefix("initWith(").and_then(|rest| rest.strip_suffix(')')).expect("initWith");
  let mut runtime = Runtime::new(throughput.parse().expect("Quint throughput"));
  for (step, state) in steps.iter().enumerate() {
    if step > 0 {
      runtime.apply(&Operation::parse(&state.action));
    }
    let (expected, actual) = (state.expected(), runtime.observe());
    if expected != actual {
      return Some(ReplayDifference { step, expected, actual });
    }
  }
  None
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Traces {
  be_suspendable_and_resumable_test: Option<Vec<Step>>,
  execute_throughput_per_sweep_test: Option<Vec<Step>>,
  execute_in_serial_test: Option<Vec<Step>>,
  relinquish_when_suspended_test: Option<Vec<Step>>,
  suspend_before_sweep_test: Option<Vec<Step>>,
  resubmits_for_tasks_left_test: Option<Vec<Step>>,
}

fn traces(fixture: &str) -> BTreeMap<&'static str, Vec<Step>> {
  let runs: Traces = itf::from_str(fixture).expect("decode the Quint traces");
  [
    ("beSuspendableAndResumableTest", runs.be_suspendable_and_resumable_test),
    ("executeThroughputPerSweepTest", runs.execute_throughput_per_sweep_test),
    ("executeInSerialTest", runs.execute_in_serial_test),
    ("relinquishWhenSuspendedTest", runs.relinquish_when_suspended_test),
    ("suspendBeforeSweepTest", runs.suspend_before_sweep_test),
    ("resubmitsForTasksLeftTest", runs.resubmits_for_tasks_left_test),
  ]
  .into_iter()
  .filter_map(|(name, steps)| steps.map(|steps| (name, steps)))
  .collect()
}

#[test]
fn serialized_suspendable_execution_context_replays_every_run_of_the_spec() {
  let runs = traces(include_str!("serialized_suspendable_execution_context_traces.json"));
  assert_eq!(runs.len(), 6, "all six Quint runs must be replayed");
  for (run, steps) in runs {
    assert_eq!(replay(&steps), None, "{run}");
  }
}

#[test]
fn serialized_suspendable_execution_context_rejects_each_mutant() {
  let mutants = [
    (
      include_str!("serialized_suspendable_execution_context_ignores_throughput_traces.json"),
      "executeThroughputPerSweepTest",
      9,
    ),
    (
      include_str!("serialized_suspendable_execution_context_runs_while_suspended_traces.json"),
      "relinquishWhenSuspendedTest",
      7,
    ),
    (
      include_str!("serialized_suspendable_execution_context_no_resubmit_after_sweep_traces.json"),
      "resubmitsForTasksLeftTest",
      3,
    ),
  ];
  for (fixture, run, step) in mutants {
    let mut runs = traces(fixture);
    let steps = runs.remove(run).unwrap_or_else(|| panic!("missing mutant run {run}"));
    assert!(runs.is_empty(), "unexpected mutant runs");
    assert_eq!(steps[step].action, "sweep", "{run}");
    let difference = replay(&steps).unwrap_or_else(|| panic!("Rust accepted mutant run {run}"));
    assert_eq!(difference.step, step, "{run}: {difference:?}");
  }
}
