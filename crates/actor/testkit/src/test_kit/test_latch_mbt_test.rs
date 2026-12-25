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

//! Model-based tests that replay `specs/interface/test_latch_contract.qnt` traces against a real
//! [`TestLatch`] via `quint-connect`.
//!
//! `init` makes a latch with the picked count; `countDown`, `openLatch`, and
//! `reset` call `count_down`, `open`, and `reset`. The compared state is
//! `count`, `remaining`, and whether the latch has an opening moment
//! (`openedAt >= 0`), read from the latch under its lock.
//!
//! The waiter half of the model (`startReady`, `readClock`,
//! `readLatchAndDecide`, `tick`) is not replayed. `ready` reads
//! `Instant::now()`, so a test cannot set the clock it reads between its two
//! reads; `test_latch_test.rs` checks it on real time.
//!
//! The negative control replays a copy of the spec whose `reset` opens the
//! latch instead of restoring the count.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::TestLatch;
use crate::{
  test_kit_extension::TestKitSettings,
  tests::{assert_rejected_as_named, pick, run_mbt, Mutant},
};

use std::io;
const SPEC: &str = "specs/interface/test_latch_contract.qnt";
const SEED: &str = "0x1a7c";
const SAMPLES: usize = 60;
const STEPS: usize = 20;

#[derive(Deserialize)]
struct SpecLatch {
  count: i64,
  remaining: i64,
  #[serde(rename = "openedAt")]
  opened_at: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(from = "SpecLatch")]
struct TestLatchState {
  count: i64,
  remaining: i64,
  opened: bool,
}

impl From<SpecLatch> for TestLatchState {
  fn from(spec: SpecLatch) -> Self {
    Self { count: spec.count, remaining: spec.remaining, opened: spec.opened_at >= 0 }
  }
}

struct TestLatchDriver {
  system: ActorSystem,
  latch: Option<TestLatch>,
}

impl Default for TestLatchDriver {
  fn default() -> Self {
    Self { system: ActorSystem::new("TestLatchMbt", Arc::new(ChannelBoundary::new())), latch: None }
  }
}

impl TestLatchDriver {
  fn latch(&self) -> Result<&TestLatch> {
    self.latch.as_ref().ok_or_else(|| io::Error::other("no latch before init").into())
  }
}

impl State<TestLatchDriver> for TestLatchState {
  fn from_driver(driver: &TestLatchDriver) -> Result<Self> {
    let latch = driver.latch()?;
    let state = latch.lock();
    Ok(Self {
      count: i64::try_from(latch.count)?,
      remaining: i64::try_from(state.remaining)?,
      opened: state.opened_at.is_some(),
    })
  }
}

impl ReplayDriver for TestLatchDriver {
  type State = TestLatchState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => {
        let count = usize::try_from(pick::<i64>(step, "c")?)?;
        self.latch = Some(TestLatch::new(count, TestKitSettings::from_system(&self.system)));
      },
      | "countDown" => self.latch()?.count_down(),
      | "openLatch" => self.latch()?.open(),
      | "reset" => self.latch()?.reset(),
      | "startReady" | "readClock" | "readLatchAndDecide" | "tick" => {},
      | other => return Err(io::Error::other(format!("unexpected latch action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TestLatchDriver {
  type State = TestLatchState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn test_latch_matches_quint_spec() {
  run_mbt("test_latch_matches_quint_spec", SPEC, SEED, SAMPLES, STEPS, TestLatchDriver::default())
    .expect("the latch follows the model");
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_whose_reset_opens_the_latch() {
  let mutant =
    Mutant::new("reset_opens", SPEC, "action reset = latchOp(ResetOp, count)", "action reset = latchOp(ResetOp, 0)");
  // The real reset restores the count (#979).
  assert_rejected_as_named(
    "test_latch_reset_opens",
    TestLatchDriver::default(),
    |model, rust| model.remaining != rust.remaining,
    |observed| run_mbt("test_latch_reset_opens", mutant.spec(), SEED, SAMPLES, STEPS, observed),
  );
}
