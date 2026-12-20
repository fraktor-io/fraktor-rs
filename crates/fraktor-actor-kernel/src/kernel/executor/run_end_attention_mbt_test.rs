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

//! 1:1 model-based tests replaying `specs/run_end_attention.qnt` against a
//! real [`Executor`] (#2323).
//!
//! Each of the model's two threads is a real thread of its own, so it is an
//! execution context of its own, and every action runs the code the system
//! runs there:
//!
//! - `startRun(t)`: thread `t` enters a run frame with
//!   [`InRunGuard::try_enter`], nested in its own frame at depth 2.
//! - `leaveRun(t)`: thread `t` leaves its innermost frame with
//!   `InRunGuard::finish`, as `run_task` does.
//! - `settleAfterRun(t)`: thread `t` settles as `run_task` does after it
//!   leaves (`finish_requested_fatal_shutdown`, then `settle_termination`,
//!   which is `settle_after_run`).
//! - `requestEnd`: the test thread asks for the end with
//!   `begin_termination`, as `terminate` does.
//! - `requesterSettles`: the test thread settles with `settle_after_run`, as
//!   `Executor::lend` does.
//!
//! After each action every state variable is read from the executor: the
//! runs and each thread's depth from `active_runs` and `run_frames`, the
//! request and the drive from the lifecycle, the attention from
//! `SettleAttention`. A settle's decision is what it did: `Drive` when the
//! end started in it, `Skipped` when it read the attention lowered (the
//! attention is read on the test thread before the settle, while no other
//! thread moves), and `Idle` otherwise. Only `settle1`, `settle2` and
//! `requester` are the driver's bookkeeping, as they name which action may
//! come next and no field of the system holds them.
//!
//! Every action stops the real code at its own boundary (the command's
//! answer, or the call's return), so each row is checked where it happens.
//! The rows of the spec's runs (row 0 is the `init`):
//!
//! | run | checked at its own row | rejected at | cannot happen on the real code |
//! |---|---|---|---|
//! | `fixedRunInFrameDrivesTheEndTest` | 0-5 | | |
//! | `fixedSkippedRunLeavesTheEndToTheRequesterTest` | 0-5 | | |
//! | `fixedRequestInFlightDrivesTheEndTest` | 0-5 | | |
//! | `fixedNestedRunLeavesTheEndToTheOuterRunTest` | 0-8 | | |
//! | `checkBeforeLeaveStrandsTheEndTest` | 0-5 | 6 (`settleAfterRun`) | 2 (`peek`): no run reads the attention in its frame, so the row only reads the state |
//! | `raiseLateStrandsTheEndTest` | 0 | 1 (`requestEnd`) | 3 (`raiseAttention`): the request raises the attention in its own section |
//!
//! The order inside `run_task`, the frame left before the attention is read,
//! has no place to stop the real code between the two, so the replay calls
//! the two halves in that order and
//! `run_task_leaves_its_frame_before_it_settles` checks that `run_task`
//! calls them in the same order.
//!
//! Measured on the negative controls: the real executor drives the end at
//! `settleAfterRun` of `checkBeforeLeaveStrandsTheEndTest`, where the model
//! skips, and shows the attention raised at `requestEnd` of
//! `raiseLateStrandsTheEndTest`, where the model has it lowered. Broken real
//! code is rejected too: with `SystemLifecycle::request_end` not raising the
//! attention, the replay fails at `fixedRunInFrameDrivesTheEndTest`; with
//! `run_task` settling before it leaves its frame,
//! `run_task_leaves_its_frame_before_it_settles` fails.

use alloc::{format, string::String, vec::Vec};
use fraktor_actor_kernel_domain::actor::Address;

use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::{actor_path, ChannelBoundary};
use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::executor::executor_value::{Executor, InRunGuard};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  assert_all_rejected, assert_rejects_mutants, pick_i64, rejected_as_named, run_mbt, TraceMutant,
};

use std::io;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::thread::{self, JoinHandle};
const SPEC: &str = "../../crates/fraktor-actor/specs/run_end_attention.qnt";
const SEED: &str = "0x2323";
const SAMPLES: usize = 300;
const STEPS: usize = 14;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RunEndAttentionState {
  active_runs: i64,
  depth1: i64,
  depth2: i64,
  settle1: bool,
  settle2: bool,
  end_requested: bool,
  attention: bool,
  requester: i64,
  driven: bool,
  last_action: String,
  last_decision: String,
}

/// What the test thread asks a model thread to do on its own context.
enum Command {
  Start,
  Leave,
  Settle,
}

/// A thread of the model: a real thread that keeps its run frames and runs
/// each command on its own execution context.
struct ModelThread {
  context: usize,
  commands: Option<Sender<Command>>,
  done: Receiver<()>,
  handle: Option<JoinHandle<()>>,
}

impl ModelThread {
  fn spawn(executor: &Arc<Executor>) -> Self {
    let executor = Arc::clone(executor);
    let (commands, inbox) = channel::<Command>();
    let (done_tx, done) = channel::<()>();
    let (context_tx, context_rx) = channel::<usize>();
    let handle = thread::spawn(move || {
      let mut frames: Vec<InRunGuard<'_>> = Vec::new();
      context_tx.send(executor.effective_context_key()).expect("the test thread waits for the context");
      for command in inbox {
        match command {
          | Command::Start => frames.push(InRunGuard::try_enter(&executor).expect("the executor takes runs")),
          | Command::Leave => {
            let frame = frames.pop().expect("a run frame to leave");
            let _released = frame.finish();
          },
          | Command::Settle => executor.settle_after_run(),
        }
        done_tx.send(()).expect("the test thread waits for each command");
      }
    });
    let context = context_rx.recv().expect("the model thread names its context");
    Self { context, commands: Some(commands), done, handle: Some(handle) }
  }

  fn run(&self, command: Command) {
    self.commands.as_ref().expect("the thread is running").send(command).expect("the model thread runs");
    self.done.recv().expect("the model thread answers");
  }
}

impl Drop for ModelThread {
  fn drop(&mut self) {
    drop(self.commands.take());
    if let Some(handle) = self.handle.take() {
      let _joined = handle.join();
    }
  }
}

struct RunEndAttentionDriver {
  threads: [ModelThread; 2],
  executor: Arc<Executor>,
  settle: [bool; 2],
  requester: i64,
  last_action: &'static str,
  last_decision: &'static str,
}

impl Default for RunEndAttentionDriver {
  fn default() -> Self {
    let root = ActorPath::from_root(actor_path::RootActorPath::new(Address::new("pekko", "RunEndAttention")));
    let executor = Arc::new(Executor::new(root, Arc::new(ChannelBoundary::new())));
    let threads = [ModelThread::spawn(&executor), ModelThread::spawn(&executor)];
    Self { threads, executor, settle: [false; 2], requester: 0, last_action: "init", last_decision: "none" }
  }
}

impl RunEndAttentionDriver {
  fn slot(thread: i64) -> Result<usize> {
    match thread {
      | 1 | 2 => Ok(usize::try_from(thread - 1).expect("thread 1 or 2")),
      | other => Err(io::Error::other(format!("unexpected thread `{other}`")).into()),
    }
  }

  fn driven(&self) -> bool {
    self.executor.inner.with(|s| s.lifecycle.end().is_some())
  }

  /// Runs `settle` and names its decision by what it did.
  fn settle_with(&self, settle: impl FnOnce()) -> &'static str {
    let seen = self.executor.settle_attention.needs_settle();
    let driven = self.driven();
    settle();
    if !seen {
      "Skipped"
    } else if !driven && self.driven() {
      "Drive"
    } else {
      "Idle"
    }
  }
}

impl Driver for RunEndAttentionDriver {
  type State = RunEndAttentionState;

  fn config() -> DriverConfig {
    DriverConfig { state: &[], nondet: &["lastStep"] }
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    self.last_decision = "none";
    self.last_action = match step.action_taken.as_str() {
      | "Init" => {
        *self = Self::default();
        return Ok(());
      },
      | "StartRun" => {
        self.threads[Self::slot(pick_i64(step, "t")?)?].run(Command::Start);
        "startRun"
      },
      | "Peek" => "peek",
      | "LeaveRun" => {
        let slot = Self::slot(pick_i64(step, "t")?)?;
        self.threads[slot].run(Command::Leave);
        self.settle[slot] = true;
        "leaveRun"
      },
      | "SettleAfterRun" => {
        let slot = Self::slot(pick_i64(step, "t")?)?;
        self.settle[slot] = false;
        let thread = &self.threads[slot];
        self.last_decision = self.settle_with(|| thread.run(Command::Settle));
        "settleAfterRun"
      },
      | "RequestEnd" => {
        self.executor.begin_termination();
        self.requester = 1;
        "requestEnd"
      },
      | "RaiseAttention" => "raiseAttention",
      | "RequesterSettles" => {
        let executor = Arc::clone(&self.executor);
        self.last_decision = self.settle_with(|| executor.settle_after_run());
        self.requester = 2;
        "requesterSettles"
      },
      | "Stutter" => "stutter",
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    };
    Ok(())
  }
}

impl State<RunEndAttentionDriver> for RunEndAttentionState {
  fn from_driver(driver: &RunEndAttentionDriver) -> Result<Self> {
    let contexts = [driver.threads[0].context, driver.threads[1].context];
    let (active_runs, depth) = driver.executor.inner.with(|s| {
      let depth = contexts.map(|context| s.run_frames.iter().filter(|(frame, _)| *frame == context).count());
      (s.active_runs, depth)
    });
    let count = |n: usize| i64::try_from(n).expect("a count of runs");
    let end_requested = driver.executor.inner.with(|s| s.lifecycle.is_end_requested() || s.lifecycle.end().is_some());
    Ok(Self {
      active_runs: count(active_runs),
      depth1: count(depth[0]),
      depth2: count(depth[1]),
      settle1: driver.settle[0],
      settle2: driver.settle[1],
      end_requested,
      attention: driver.executor.settle_attention.needs_settle(),
      requester: driver.requester,
      driven: driver.driven(),
      last_action: String::from(driver.last_action),
      last_decision: String::from(driver.last_decision),
    })
  }
}

fn named_run(run: &str) -> Config<TestConfig> {
  Config {
    test_name: run.into(),
    gen_config: TestConfig { spec: SPEC.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn run_end_attention_matches_quint_spec() {
  for run in [
    "fixedRunInFrameDrivesTheEndTest",
    "fixedSkippedRunLeavesTheEndToTheRequesterTest",
    "fixedRequestInFlightDrivesTheEndTest",
    "fixedNestedRunLeavesTheEndToTheOuterRunTest",
  ] {
    if let Err(error) = run_test(RunEndAttentionDriver::default(), named_run(run)) {
      panic!("{run}: {error:#}");
    }
  }
  run_mbt(
    stringify!(run_end_attention_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    RunEndAttentionDriver::default(),
  );
}

/// `run_task` leaves its frame before it reads the attention: the replay
/// calls the two halves in this order, which no stop in the real code can
/// show between them.
#[test]
fn run_task_leaves_its_frame_before_it_settles() {
  let source = include_str!("executor_value.rs");
  let start = source.find("pub(super) fn run_task(").expect("run_task");
  let body = &source[start..start + source[start..].find("\n  }\n").expect("the end of run_task")];
  let leave = body.find("in_run.finish()").expect("run_task leaves its frame");
  let fatal = body.find("self.finish_requested_fatal_shutdown()").expect("run_task settles a fatal shutdown");
  let settle = body.find("self.settle_termination()").expect("run_task settles the end");
  assert!(leave < fatal && fatal < settle, "run_task must leave its frame before it reads the attention");
}

type Mutant = TraceMutant<'static, RunEndAttentionState>;

/// The model that reads the attention in the frame skips a settle that the
/// real executor, reading it after the leave, lets through.
fn check_before_leave_differs(model: &RunEndAttentionState, rust: &RunEndAttentionState) -> bool {
  model.last_action == "settleAfterRun" && model.last_decision == "Skipped" && rust.last_decision != "Skipped"
}

/// The model that raises the attention after the request's section shows it
/// lowered where the real request has raised it.
fn raise_late_differs(model: &RunEndAttentionState, rust: &RunEndAttentionState) -> bool {
  model.last_action == "requestEnd" && !model.attention && rust.attention
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn run_end_attention_rejects_each_mutant() {
  assert_all_rejected([
    rejected_as_named(
      "checkBeforeLeaveStrandsTheEndTest",
      RunEndAttentionDriver::default(),
      Some("SettleAfterRun"),
      check_before_leave_differs,
      |driver| run_test(driver, named_run("checkBeforeLeaveStrandsTheEndTest")),
    ),
    rejected_as_named(
      "raiseLateStrandsTheEndTest",
      RunEndAttentionDriver::default(),
      Some("RequestEnd"),
      raise_late_differs,
      |driver| run_test(driver, named_run("raiseLateStrandsTheEndTest")),
    ),
  ]);
  assert_rejects_mutants(
    stringify!(run_end_attention_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "check-before-leave",
        from: "action init = initWith(\"fixed\")",
        to: "action init = initWith(\"checkBeforeLeave\")",
        differs: check_before_leave_differs,
      },
      Mutant {
        name: "raise-late",
        from: "action init = initWith(\"fixed\")",
        to: "action init = initWith(\"raiseLate\")",
        differs: raise_late_differs,
      },
    ],
    RunEndAttentionDriver::default,
  );
}
