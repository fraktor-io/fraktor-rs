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

//! #2486: replays `crates/actor/bundle/specs/clock_switch_timer_start.qnt` traces
//! on a real executor, via `quint-connect`.
//!
//! `startTimer` has a thread reserve the state timeout of a machine and returns
//! once that thread holds the time it has read for the wheel. `switchClock(t)`
//! runs `set_clock` on a thread of its own. That thread ends, or it holds the
//! time of the clock it has installed when the timer still waits to be filed.
//! `file(t)` lets thread `t` use its time. It then ends, or holds a new one.
//! After every step the replay compares which threads hold a time, which clock
//! is installed, and when the timer fired.
//!
//! The controls replay the spec's broken steps. One files the timer at the time
//! of a replaced clock, where the executor reads the installed clock. The other
//! switches the clock and leaves the deadline of the timer as it was, where the
//! executor fires the timer after its delay.

use alloc::collections::BTreeMap;
use alloc::format;
use alloc::string::String;
use core::result;
use std::io;

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

use super::clock_switch_test::{ClockSwitchWorld, HeldThread, Stop};
use crate::kernel::tests::{assert_all_rejected, pick_i64, rejected_as_named, run_mbt_with_step};

const SPEC: &str = "../../crates/actor/bundle/specs/clock_switch_timer_start.qnt";
const SEED: &str = "0x2486";
const SAMPLES: usize = 200;
const STEPS: usize = 12;

/// `offsetOf` of the spec, by clock.
const OFFSETS: [u32; 3] = [5, 0, 9];

/// The thread that starts the timer. The spec numbers the switching ones from 1.
const STARTER: i64 = 0;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TimerStartState {
  readings: BTreeMap<i64, Reading>,
  installed: usize,
  fired_at: i64,
}

/// Whether a thread holds a time that it has read for the wheel.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Reading {
  held: bool,
}

struct Replay {
  world: ClockSwitchWorld,
  holding: BTreeMap<i64, HeldThread>,
}

impl Replay {
  fn new() -> Self {
    Self { world: ClockSwitchWorld::new(OFFSETS[0]), holding: BTreeMap::new() }
  }

  fn start_timer(&mut self, ticks: i64) -> Result {
    self.holding.insert(STARTER, self.world.start_timer(u32::try_from(ticks)?));
    Ok(())
  }

  fn switch_clock(&mut self, t: i64) -> Result {
    let switch = self.world.start_switch(OFFSETS[usize::try_from(t)?]);
    assert_eq!(switch.go_on(), Stop::Read, "it reads its own clock before it installs it");
    self.go_on(t, switch);
    Ok(())
  }

  fn file(&mut self, t: i64) -> Result {
    let thread = self.holding.remove(&t).ok_or_else(|| io::Error::other(format!("thread {t} holds no time")))?;
    self.go_on(t, thread);
    Ok(())
  }

  /// Lets a thread go on to its next clock read, or to its end and a drive.
  fn go_on(&mut self, t: i64, thread: HeldThread) {
    if thread.go_on() == Stop::Read {
      self.holding.insert(t, thread);
    } else {
      self.world.drive();
    }
  }
}

impl Drop for Replay {
  /// A trace may end with a thread that is still held.
  fn drop(&mut self) {
    while let Some((_, thread)) = self.holding.pop_first() {
      thread.finish();
    }
  }
}

#[derive(Default)]
struct TimerStartDriver {
  replay: Option<Replay>,
}

impl State<TimerStartDriver> for TimerStartState {
  fn from_driver(driver: &TimerStartDriver) -> Result<Self> {
    let replay = driver.replay.as_ref().ok_or_else(|| io::Error::other("no system before init"))?;
    let shown = replay.world.installed_offset();
    Ok(Self {
      readings: [STARTER, 1, 2].map(|t| (t, Reading { held: replay.holding.contains_key(&t) })).into(),
      installed: OFFSETS
        .iter()
        .position(|&offset| offset == shown)
        .ok_or_else(|| io::Error::other(format!("no clock has the offset {shown}")))?,
      fired_at: replay.world.fired().get("timer").map_or(-1, |&at| i64::from(at)),
    })
  }
}

impl Driver for TimerStartDriver {
  type State = TimerStartState;

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "init" {
      self.replay = Some(Replay::new());
      return Ok(());
    }
    let replay = self.replay.as_mut().ok_or_else(|| io::Error::other("no system before init"))?;
    match step.action_taken.as_str() {
      | "elapse" => replay.world.advance(1),
      | "startTimer" => replay.start_timer(pick_i64(step, "ticks")?)?,
      | "switchClock" | "bugSwitchKeepsTheDeadline" => replay.switch_clock(pick_i64(step, "t")?)?,
      | "file" | "bugFileStale" => replay.file(pick_i64(step, "filing")?)?,
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_timer_that_a_clock_switch_overtakes_matches_quint_spec() {
  run_mbt_with_step("clock_switch_timer_start", SPEC, "step", SEED, SAMPLES, STEPS, TimerStartDriver::default());
}

/// Only the executor reads the clock again. The model has filed the timer.
fn reads_again(model: &TimerStartState, rust: &TimerStartState) -> bool {
  let [filed, holding] = [model, rust].map(|state| state.readings.values().filter(|reading| reading.held).count());
  model.installed == rust.installed && holding == filed + 1
}

/// The timer of the model fires at another time than the executor's.
fn fires_at_another_time(model: &TimerStartState, rust: &TimerStartState) -> bool {
  (model.installed, &model.readings) == (rust.installed, &rust.readings) && model.fired_at != rust.fired_at
}

fn rejected(
  step: &str,
  at: &str,
  differs: fn(&TimerStartState, &TimerStartState) -> bool,
) -> result::Result<(), String> {
  let config = Config {
    test_name: format!("clock_switch_timer_start_{step}"),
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
  rejected_as_named(step, TimerStartDriver::default(), Some(at), differs, |observed| run_test(observed, config))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_executor_rejects_the_broken_clock_switches() {
  assert_all_rejected([
    rejected("stepBugFileStale", "bugFileStale", reads_again),
    rejected("stepBugSwitchKeepsTheDeadline", "elapse", fires_at_another_time),
  ]);
}
