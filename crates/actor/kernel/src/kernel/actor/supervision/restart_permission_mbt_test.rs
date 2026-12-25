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

//! Model-based tests that replay `specs/restart_permission.qnt` traces against
//! [`RestartHistory::request_permission`] via `quint-connect`.
//!
//! - `advanceStep`: moves the driver's clock on by `d` nanoseconds.
//! - `requestStep`: asks for one restart with the picked limit and window, -1
//!   standing for an omitted one, at the driver's clock.
//!
//! The negative controls replay the spec's broken requests, and the real
//! history rejects their traces.

use alloc::format;
use core::time::Duration;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use fraktor_actor_kernel_domain::supervision::{RestartHistory, RetryLimit};

use crate::kernel::tests::{assert_rejects_mutants, pick_i64, run_mbt, TraceMutant};

use std::io;
const SPEC: &str = "../../crates/actor/bundle/specs/interface/restart_permission_contract.qnt";
const SEED: &str = "0x1687";
const SAMPLES: usize = 200;
const STEPS: usize = 20;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct RestartPermissionState {
  #[serde(rename = "maxNrOfRetriesCount")]
  count: i64,
  #[serde(rename = "restartTimeWindowStartNanos")]
  window_start: i64,
  now: i64,
  requested: bool,
  #[serde(rename = "lastPermitted")]
  last_permitted: bool,
}

struct RestartPermissionDriver {
  history: RestartHistory,
  now: i64,
  requested: bool,
  last_permitted: bool,
}

impl Default for RestartPermissionDriver {
  fn default() -> Self {
    Self { history: RestartHistory::new(), now: 1, requested: false, last_permitted: false }
  }
}

fn nanos(value: i64) -> Result<Duration> {
  Ok(Duration::from_nanos(u64::try_from(value)?))
}

impl State<RestartPermissionDriver> for RestartPermissionState {
  fn from_driver(driver: &RestartPermissionDriver) -> Result<Self> {
    let window_start = match driver.history.window_start() {
      | Some(start) => i64::try_from(start.as_nanos())?,
      | None => 0,
    };
    Ok(Self {
      count: i64::from(driver.history.count()),
      window_start,
      now: driver.now,
      requested: driver.requested,
      last_permitted: driver.last_permitted,
    })
  }
}

impl ReplayDriver for RestartPermissionDriver {
  type State = RestartPermissionState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "init" => *self = Self::default(),
      | "advanceStep" => self.now += pick_i64(step, "d")?,
      | "requestStep" => {
        let retries = pick_i64(step, "retries")?;
        let window = pick_i64(step, "window")?;
        let limit = if retries < 0 { RetryLimit::unlimited() } else { RetryLimit::new(u32::try_from(retries)?) };
        let window = if window < 0 { None } else { Some(nanos(window)?) };
        self.last_permitted = self.history.request_permission(limit, window, nanos(self.now)?);
        self.requested = true;
      },
      | action => {
        return Err(io::Error::other(format!("unexpected action `{action}`")).into());
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RestartPermissionDriver {
  type State = RestartPermissionState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_permission_matches_quint_spec() {
  run_mbt(
    stringify!(restart_permission_matches_quint_spec),
    SPEC,
    None,
    SEED,
    SAMPLES,
    STEPS,
    RestartPermissionDriver::default(),
  );
}

type Mutant = TraceMutant<'static, RestartPermissionState>;

fn answer_or_state_differs(model: &RestartPermissionState, rust: &RestartPermissionState) -> bool {
  (model.last_permitted, model.count, model.window_start) != (rust.last_permitted, rust.count, rust.window_start)
}

// Negative controls: the requests of the model take one of the defects the
// spec names, and the real history rejects their traces.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn restart_permission_rejects_each_mutant() {
  let mutant =
    |name, to| Mutant { name, from: "requestWith(\"none\", retries, window)", to, differs: answer_or_state_differs };
  assert_rejects_mutants(
    stringify!(restart_permission_matches_quint_spec),
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      // The window boundary does not count.
      mutant("exclusive", "requestWith(\"exclusive\", retries, window)"),
      // An expired window keeps counting instead of starting over.
      mutant("no-reset", "requestWith(\"noReset\", retries, window)"),
      // A refused request without a window is not counted.
      mutant("plain-no-count", "requestWith(\"plainNoCount\", retries, window)"),
      // A limit below one does not deny.
      mutant("zero-allows", "requestWith(\"zeroAllows\", retries, window)"),
      // An omitted limit with a window permits always.
      mutant("window-unlimited", "requestWith(\"windowUnlimited\", retries, window)"),
    ],
    RestartPermissionDriver::default,
  );
}
