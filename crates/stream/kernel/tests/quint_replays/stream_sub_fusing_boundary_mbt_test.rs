// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Real-path `quint-connect` MBT replay of `specs/interface/stream_sub_fusing_boundary_contract.qnt`
//! exercising `ActorGraphInterpreter`, `GraphInterpreterShell`, `ShellEventBudget`, and
//! `OutputBatchPolicy` (#2788).

use fraktor_stream_kernel::kernel::fusing::{ActorGraphInterpreter, GraphInterpreterShell};
use fraktor_stream_kernel_domain::{
  boundary::{OutputBatchFlushKind, OutputBatchPolicy},
  interpreter::ShellEventBudget,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/stream_sub_fusing_boundary_contract.qnt";
const ACTOR_LIMIT: u32 = 4;
const SHELL_LIMIT: u32 = 2;
const MAX_BATCH: u32 = 2;

const RUNS: &[(&str, usize)] =
  &[("subFusingAndTwoTierBudgetTest", 8), ("outputBatchAndCancelTest", 8), ("asyncCallbackShortCircuitTest", 3)];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "MissingShellLimitCapMutant",
    run: "subFusingAndTwoTierBudgetTest",
    edits: &[("val step = minInt(actorQuota, SHELL_LIMIT)", "val step = actorQuota")],
    violates: ("quotaBounded", "runTwoTierBatch"),
    diverges: "subFusingAndTwoTierBudgetTest step 3 RunTwoTierBatch.actorQuota: expected 0, got 2",
  },
  Mutant {
    name: "SingleAsBatchFlushMutant",
    run: "outputBatchAndCancelTest",
    edits: &[(
      "singleFlushes' = if (batchBuffered == 1) singleFlushes + 1 else singleFlushes,\n    batchFlushes' = if (batchBuffered >= 2) batchFlushes + 1 else batchFlushes,",
      "singleFlushes' = singleFlushes,\n    batchFlushes' = batchFlushes + 1,",
    )],
    violates: ("batchBounded", "flushOutputs"),
    diverges: "outputBatchAndCancelTest step 2 FlushOutputs.singleFlushes: expected 0, got 1",
  },
  Mutant {
    name: "CancelRetainsBatchMutant",
    run: "outputBatchAndCancelTest",
    edits: &[("boundaryCancelled' = true,\n    batchBuffered' = 0,", "boundaryCancelled' = true,\n    batchBuffered' = batchBuffered,")],
    violates: ("cancelledHasEmptyBatch", "cancelOutputBoundary"),
    diverges: "outputBatchAndCancelTest step 7 CancelOutputBoundary.batchBuffered: expected 1, got 0",
  },
];

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Wave2State {
  actor_stopped: bool,
  active_shells: i64,
  new_shells: i64,
  short_circuit_len: i64,
  actor_quota: i64,
  resume_pending: bool,
  batch_buffered: i64,
  single_flushes: i64,
  batch_flushes: i64,
  boundary_cancelled: bool,
  upstream_completed: bool,
  same_actor_short_circuits: i64,
  cross_actor_sends: i64,
}

struct Wave2Harness {
  actor: ActorGraphInterpreter,
  next_shell_id: u64,
  short_circuit_len: i64,
  actor_quota: u32,
  resume_pending: bool,
  batch_buffered: u32,
  single_flushes: i64,
  batch_flushes: i64,
  boundary_cancelled: bool,
  upstream_completed: bool,
  same_actor_short_circuits: i64,
  cross_actor_sends: i64,
}

impl Wave2Harness {
  fn new() -> Self {
    let initial = GraphInterpreterShell::new(1, "initial").with_input_buffer_max(1);
    Self {
      actor: ActorGraphInterpreter::new("default", ACTOR_LIMIT, initial),
      next_shell_id: 2,
      short_circuit_len: 0,
      actor_quota: ACTOR_LIMIT,
      resume_pending: false,
      batch_buffered: 0,
      single_flushes: 0,
      batch_flushes: 0,
      boundary_cancelled: false,
      upstream_completed: false,
      same_actor_short_circuits: 0,
      cross_actor_sends: 0,
    }
  }

  fn register_sub_shell(&mut self) {
    let id = self.next_shell_id;
    self.next_shell_id += 1;
    self.actor.register_shell(GraphInterpreterShell::new(id, "subfused").with_input_buffer_max(1));
    self.short_circuit_len += 1;
  }

  fn finish_shell_reg(&mut self) {
    assert!(self.actor.finish_shell_registration());
    self.short_circuit_len -= 1;
  }

  fn run_two_tier_batch(&mut self) {
    let step = ShellEventBudget::interpreter_limit(self.actor_quota, SHELL_LIMIT);
    let next_quota = ShellEventBudget::remaining_actor_quota(self.actor_quota, step, 0);
    self.actor_quota = next_quota;
    if ShellEventBudget::should_yield_turn(next_quota) {
      self.resume_pending = true;
    } else {
      self.short_circuit_len += 1;
    }
  }

  fn handle_resume(&mut self) {
    self.actor_quota = ACTOR_LIMIT;
    self.resume_pending = false;
  }

  fn enqueue_output_element(&mut self) {
    if self.batch_buffered >= MAX_BATCH {
      self.batch_flushes += 1;
      self.batch_buffered = 1;
    } else {
      self.batch_buffered += 1;
    }
  }

  fn flush_outputs(&mut self) {
    match OutputBatchPolicy::flush_kind(self.batch_buffered) {
      | OutputBatchFlushKind::None => {},
      | OutputBatchFlushKind::Single => self.single_flushes += 1,
      | OutputBatchFlushKind::Batch => self.batch_flushes += 1,
    }
    self.batch_buffered = 0;
  }

  fn cancel_output_boundary(&mut self) {
    self.boundary_cancelled = true;
    self.batch_buffered = 0;
  }

  fn same_actor_async_callback(&mut self) {
    self.same_actor_short_circuits += 1;
    self.short_circuit_len += 1;
  }

  fn cross_actor_async_callback(&mut self) {
    self.cross_actor_sends += 1;
  }

  fn complete_shell(&mut self) {
    assert!(self.actor.complete_oldest_shell());
    if self.actor.is_stopped() {
      self.resume_pending = false;
      self.short_circuit_len = 0;
    }
  }

  fn observe(&self) -> Wave2State {
    Wave2State {
      actor_stopped: self.actor.is_stopped(),
      active_shells: self.actor.active_shell_count() as i64,
      new_shells: self.actor.new_shell_count() as i64,
      short_circuit_len: self.short_circuit_len,
      actor_quota: i64::from(self.actor_quota),
      resume_pending: self.resume_pending,
      batch_buffered: i64::from(self.batch_buffered),
      single_flushes: self.single_flushes,
      batch_flushes: self.batch_flushes,
      boundary_cancelled: self.boundary_cancelled,
      upstream_completed: self.upstream_completed,
      same_actor_short_circuits: self.same_actor_short_circuits,
      cross_actor_sends: self.cross_actor_sends,
    }
  }
}

#[derive(Default)]
struct Wave2Driver {
  harness: Option<Wave2Harness>,
  observed: Option<Wave2State>,
}

impl ReplayDriver for Wave2Driver {
  type State = Wave2State;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &[] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {
        let h = Wave2Harness::new();
        self.observed = Some(h.observe());
        self.harness = Some(h);
      },
      | "RegisterSubShell" => {
        let h = self.harness.as_mut().expect("initialized");
        h.register_sub_shell();
        self.observed = Some(h.observe());
      },
      | "FinishShellReg" => {
        let h = self.harness.as_mut().expect("initialized");
        h.finish_shell_reg();
        self.observed = Some(h.observe());
      },
      | "RunTwoTierBatch" => {
        let h = self.harness.as_mut().expect("initialized");
        h.run_two_tier_batch();
        self.observed = Some(h.observe());
      },
      | "HandleResume" => {
        let h = self.harness.as_mut().expect("initialized");
        h.handle_resume();
        self.observed = Some(h.observe());
      },
      | "EnqueueOutputElement" => {
        let h = self.harness.as_mut().expect("initialized");
        h.enqueue_output_element();
        self.observed = Some(h.observe());
      },
      | "FlushOutputs" => {
        let h = self.harness.as_mut().expect("initialized");
        h.flush_outputs();
        self.observed = Some(h.observe());
      },
      | "CancelOutputBoundary" => {
        let h = self.harness.as_mut().expect("initialized");
        h.cancel_output_boundary();
        self.observed = Some(h.observe());
      },
      | "SameActorAsyncCallback" => {
        let h = self.harness.as_mut().expect("initialized");
        h.same_actor_async_callback();
        self.observed = Some(h.observe());
      },
      | "CrossActorAsyncCallback" => {
        let h = self.harness.as_mut().expect("initialized");
        h.cross_actor_async_callback();
        self.observed = Some(h.observe());
      },
      | "CompleteShell" => {
        let h = self.harness.as_mut().expect("initialized");
        h.complete_shell();
        self.observed = Some(h.observe());
      },
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.observed.clone().expect("state observed after every step"))
  }
}

impl State<Wave2Driver> for Wave2State {
  fn from_driver(driver: &Wave2Driver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for Wave2Driver {
  type State = Wave2State;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn stream_sub_fusing_boundary_replays_all_runs() {
  replay_mbt(SPEC, RUNS, Wave2Driver::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn stream_sub_fusing_boundary_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Wave2Driver::default);
}
