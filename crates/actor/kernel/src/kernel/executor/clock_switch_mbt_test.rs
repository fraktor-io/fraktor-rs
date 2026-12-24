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

//! #2301: replays `crates/actor/bundle/specs/clock_switch.qnt` traces on a real
//! executor, via `quint-connect`.
//!
//! `readInstalled(t)` starts `set_clock` on a thread of its own and returns
//! once that thread holds the time of the installed clock. `readOwn(t)` lets it
//! go on to the read of the clock it installs, and `install(t)` lets it take
//! the executor's lock. The thread then ends, or stands in a new read of the
//! installed clock. After every step the replay compares where the two threads
//! stand, the time the installed clock shows, and when each of the four kinds
//! of reservation fired.
//!
//! The control replays the spec's broken step, which installs a clock from a
//! time that no longer belongs to the installed one. The executor reads again
//! instead.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use core::result;
use std::io;

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{Deserialize, Deserializer};

use super::clock_switch_test::{ClockSwitchWorld, HeldThread, Stop, KINDS};
use crate::kernel::tests::{assert_all_rejected, pick_i64, rejected_as_named, run_mbt_with_step};

const SPEC: &str = "../../crates/actor/bundle/specs/clock_switch.qnt";
const SEED: &str = "0x2301";
const SAMPLES: usize = 200;
const STEPS: usize = 16;

/// `offsetOf` of the spec, by clock.
const OFFSETS: [u32; 3] = [5, 0, 9];

/// The time each kind of reservation fired at.
type FiredAt = BTreeMap<String, i64>;

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ClockSwitchState {
  #[serde(rename = "switch1", deserialize_with = "phase_of")]
  first: String,
  #[serde(rename = "switch2", deserialize_with = "phase_of")]
  second: String,
  #[serde(deserialize_with = "offset_of")]
  installed: u32,
  #[serde(rename = "firedAt", deserialize_with = "every_kind_at")]
  fired_at: FiredAt,
}

#[derive(Deserialize)]
struct Switch {
  phase: String,
}

fn phase_of<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<String, D::Error> {
  Switch::deserialize(deserializer).map(|switch| switch.phase)
}

fn offset_of<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<u32, D::Error> {
  usize::deserialize(deserializer).map(|clock| OFFSETS[clock])
}

fn every_kind_at<'de, D: Deserializer<'de>>(deserializer: D) -> result::Result<FiredAt, D::Error> {
  let at = i64::deserialize(deserializer)?;
  Ok(KINDS.iter().filter(|_| at >= 0).map(|&kind| (String::from(kind), at)).collect())
}

/// A switching thread and the name the spec gives to where it stands.
struct Switching {
  thread: HeldThread,
  phase: &'static str,
}

struct Replay {
  world: ClockSwitchWorld,
  switches: BTreeMap<i64, Switching>,
}

impl Replay {
  fn new() -> Self {
    Self { world: ClockSwitchWorld::new(OFFSETS[0]), switches: BTreeMap::new() }
  }

  fn read_installed(&mut self, t: i64) -> Result {
    let thread = self.world.start_switch(OFFSETS[usize::try_from(t)?]);
    self.switches.insert(t, Switching { thread, phase: "installedRead" });
    Ok(())
  }

  fn go_on(&mut self, t: i64, next_read: &'static str) -> Result {
    let mut switch =
      self.switches.remove(&t).ok_or_else(|| io::Error::other(format!("thread {t} switches no clock")))?;
    if switch.thread.go_on() == Stop::Read {
      switch.phase = next_read;
      self.switches.insert(t, switch);
    }
    self.world.drive();
    Ok(())
  }

  fn phase(&self, t: i64) -> String {
    String::from(self.switches.get(&t).map_or("idle", |switch| switch.phase))
  }
}

impl Drop for Replay {
  /// A trace may end with a thread that is still held.
  fn drop(&mut self) {
    while let Some((_, switch)) = self.switches.pop_first() {
      switch.thread.finish();
    }
  }
}

#[derive(Default)]
struct ClockSwitchDriver {
  replay: Option<Replay>,
}

impl State<ClockSwitchDriver> for ClockSwitchState {
  fn from_driver(driver: &ClockSwitchDriver) -> Result<Self> {
    let replay = driver.replay.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    Ok(Self {
      first: replay.phase(1),
      second: replay.phase(2),
      installed: replay.world.installed_offset(),
      fired_at: replay.world.fired().into_iter().map(|(kind, at)| (String::from(kind), i64::from(at))).collect(),
    })
  }
}

impl Driver for ClockSwitchDriver {
  type State = ClockSwitchState;

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "init" {
      self.replay = Some(Replay::new());
      return Ok(());
    }
    let replay = self.replay.as_mut().ok_or_else(|| io::Error::other("no system before init"))?;
    match step.action_taken.as_str() {
      | "arm" => replay.world.arm(u32::try_from(pick_i64(step, "delay")?)?),
      | "elapse" => replay.world.advance(1),
      | "readInstalled" => replay.read_installed(pick_i64(step, "t")?)?,
      | "readOwn" => replay.go_on(pick_i64(step, "t")?, "ownRead")?,
      | "install" | "bugInstallStale" => replay.go_on(pick_i64(step, "t")?, "installedRead")?,
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn clock_switch_matches_quint_spec() {
  run_mbt_with_step("clock_switch", SPEC, "step", SEED, SAMPLES, STEPS, ClockSwitchDriver::default());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rust_rejects_traces_that_install_a_clock_from_a_stale_time() {
  let step = "stepBugInstallStale";
  let config = Config {
    test_name: format!("clock_switch_{step}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: None,
      step: Some(String::from(step)),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed: String::from(SEED),
    },
  };
  let differs = |model: &ClockSwitchState, rust: &ClockSwitchState| {
    (&model.first, &model.second) != (&rust.first, &rust.second) && model.installed != rust.installed
  };
  let driver = ClockSwitchDriver::default();
  assert_all_rejected([rejected_as_named(step, driver, Some("bugInstallStale"), differs, |observed| {
    run_test(observed, config)
  })]);
}
