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

//! Replays the runs of `specs/after_timeout.qnt` against the real `after` and
//! `timeout` (#1649).
//!
//! The value and the wait are futures the replay completes by hand, and each
//! counts how often it was started and records when it was dropped. Every
//! step ends with one poll of the combined future, as the model's actions
//! end with one look at it. `ElapseAndSucceed` makes the wait ready and the
//! value ready before that one poll. `SelfWake` makes the value wake its own
//! waker from inside its poll and stay pending.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll, Waker};
use core::time::Duration;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as MbtResult, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::pattern::{after, timeout};
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_run_mutants, RunMutant};

const SPEC: &str = "../../crates/actor/bundle/specs/interface/after_timeout_contract.qnt";
const SEED: &str = "0x1649";
const RUNS: [&str; 11] = [
  "afterSucceedsTest",
  "afterFailsTest",
  "afterZeroTest",
  "afterDroppedWaitingTest",
  "afterDroppedRunningTest",
  "timeoutValueFirstTest",
  "timeoutValueFailsTest",
  "timeoutExpiresTest",
  "timeoutSamePollTest",
  "timeoutReadyTest",
  "timeoutDroppedTest",
];
const DURATION: Duration = Duration::from_millis(100);

type ValueOutput = Result<u32, &'static str>;

/// What the value and the wait went through, and what the replay tells them.
#[derive(Default)]
struct Probe {
  value_starts: usize,
  value_dropped: bool,
  value_result: Option<ValueOutput>,
  wake_self: bool,
  wait_starts: usize,
  wait_dropped: bool,
  elapsed: bool,
}

type Shared = Arc<Mutex<Probe>>;

struct Value(Shared);

impl Future for Value {
  type Output = ValueOutput;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<ValueOutput> {
    let mut probe = self.0.lock();
    if probe.wake_self {
      probe.wake_self = false;
      drop(probe);
      context.waker().wake_by_ref();
      return Poll::Pending;
    }
    probe.value_result.take().map_or(Poll::Pending, Poll::Ready)
  }
}

impl Drop for Value {
  fn drop(&mut self) {
    self.0.lock().value_dropped = true;
  }
}

struct Wait(Shared);

impl Future for Wait {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<()> {
    if self.0.lock().elapsed {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  }
}

impl Drop for Wait {
  fn drop(&mut self) {
    self.0.lock().wait_dropped = true;
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq, Clone, Copy)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Succeeded,
  Failed,
  TimedOut,
}

type Race = Pin<Box<dyn Future<Output = Outcome>>>;

fn value_outcome(output: ValueOutput) -> Outcome {
  match output {
    | Ok(_) => Outcome::Succeeded,
    | Err(_) => Outcome::Failed,
  }
}

#[derive(Default)]
struct Fixture {
  probe: Shared,
  race: Option<Race>,
  outcome: Option<Outcome>,
  dropped: bool,
}

impl Fixture {
  fn wait_for(&self) -> impl FnOnce(Duration) -> Wait + 'static {
    let probe = self.probe.clone();
    move |_duration| {
      probe.lock().wait_starts += 1;
      Wait(probe)
    }
  }

  fn value(&self) -> impl FnOnce() -> Value + 'static {
    let probe = self.probe.clone();
    move || {
      probe.lock().value_starts += 1;
      Value(probe)
    }
  }

  fn start_after(&mut self, duration: Duration) {
    let race = after(duration, self.wait_for(), self.value());
    self.race = Some(Box::pin(async move { value_outcome(race.await) }));
  }

  fn start_timeout(&mut self) {
    let race = timeout(DURATION, self.wait_for(), self.value());
    self.race = Some(Box::pin(async move {
      match race.await {
        | Ok(output) => value_outcome(output),
        | Err(_) => Outcome::TimedOut,
      }
    }));
  }

  /// Whether the value has started and has not been dropped.
  fn value_running(&self) -> bool {
    let probe = self.probe.lock();
    probe.value_starts > 0 && !probe.value_dropped
  }

  fn poll(&mut self) {
    let Some(race) = self.race.as_mut() else {
      return;
    };
    let mut context = Context::from_waker(Waker::noop());
    if let Poll::Ready(outcome) = race.as_mut().poll(&mut context) {
      self.outcome = Some(outcome);
      self.race = None;
    }
  }

  fn step(&mut self, action: &str) -> MbtResult {
    match action {
      | "StartAfter" => self.start_after(DURATION),
      | "StartAfterZero" => self.start_after(Duration::ZERO),
      | "StartTimeout" => self.start_timeout(),
      | "StartTimeoutReady" => {
        self.probe.lock().value_result = Some(Ok(5));
        self.start_timeout();
      },
      | "Elapse" => self.probe.lock().elapsed = true,
      | "Succeed" | "Fail" => {
        if self.value_running() {
          self.probe.lock().value_result = Some(if action == "Succeed" { Ok(5) } else { Err("failed") });
        }
      },
      | "ElapseAndSucceed" => {
        let running = self.value_running();
        let mut probe = self.probe.lock();
        probe.elapsed = true;
        if running {
          probe.value_result = Some(Ok(5));
        }
      },
      | "SelfWake" => self.probe.lock().wake_self = true,
      | "DropFuture" => {
        self.race = None;
        self.dropped = true;
      },
      | other => return Err(IllegalStateException::new(format!("unexpected race action {other}")).into()),
    }
    self.poll();
    Ok(())
  }

  fn observe(&self) -> RaceState {
    let probe = self.probe.lock();
    RaceState {
      outcome: self.outcome.unwrap_or(Outcome::Pending),
      value_starts: probe.value_starts,
      value_dropped: probe.value_dropped,
      wait_starts: probe.wait_starts,
      wait_dropped: probe.wait_dropped,
      dropped: self.dropped,
    }
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct RaceState {
  outcome: Outcome,
  value_starts: usize,
  value_dropped: bool,
  wait_starts: usize,
  wait_dropped: bool,
  dropped: bool,
}

#[derive(Default)]
struct RaceDriver(Option<Fixture>);

impl ReplayDriver for RaceDriver {
  type State = RaceState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> MbtResult {
    if step.action_taken() == "Init" {
      self.0 = Some(Fixture::default());
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?.step(step.action_taken())
  }

  fn observe_state(&self) -> MbtResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for RaceDriver {
  type State = RaceState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> MbtResult {
    ReplayDriver::step(self, step)
  }
}

impl State<RaceDriver> for RaceState {
  fn from_driver(driver: &RaceDriver) -> MbtResult<Self> {
    Ok(driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?.observe())
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn after_and_timeout_follow_each_run_of_their_model() {
  let mut failures = Vec::new();
  for run in RUNS {
    let config = TestRunner {
      test_name: run.to_string(),
      gen_config: TestConfig {
        spec: SPEC.to_string(),
        main: None,
        test: run.to_string(),
        max_samples: Some(1),
        seed: SEED.to_string(),
      },
    };
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, RaceDriver::default())
    } else {
      run_test(RaceDriver::default(), config)
    };
    if let Err(error) = replay_result {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real after and timeout do not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls: each mutant breaks one rule of the model, and the real
// `after` or `timeout` rejects the run it changes, at the step it changes and
// on the field the rule decides.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn after_and_timeout_reject_each_mutant_of_their_model() {
  let wait_dropped: fn(&RaceState, &RaceState) -> bool = |model, rust| model.wait_dropped != rust.wait_dropped;
  let value_dropped: fn(&RaceState, &RaceState) -> bool = |model, rust| model.value_dropped != rust.value_dropped;
  let value_starts: fn(&RaceState, &RaceState) -> bool = |model, rust| model.value_starts != rust.value_starts;
  let wait_starts: fn(&RaceState, &RaceState) -> bool = |model, rust| model.wait_starts != rust.wait_starts;
  let outcome: fn(&RaceState, &RaceState) -> bool = |model, rust| model.outcome != rust.outcome;
  let mutants: [RunMutant<'_, RaceState>; 10] = [
    // The value wins a timeout and leaves its wait running.
    RunMutant {
      name: "value-win-keeps-wait",
      from: "    waitDropped: r.waitStarts == 1,",
      to: "    waitDropped: r.waitStarts == 1 and outcome == TimedOut,",
      run: "timeoutValueFirstTest",
      at: "Succeed",
      differs: wait_dropped,
    },
    // The timeout wins and leaves the value running.
    RunMutant {
      name: "timeout-keeps-value",
      from: "    valueDropped: r.valueStarts == 1,",
      to: "    valueDropped: r.valueStarts == 1 and outcome != TimedOut,",
      run: "timeoutExpiresTest",
      at: "Elapse",
      differs: value_dropped,
    },
    // `after` starts the value before its wait ends.
    RunMutant {
      name: "after-starts-early",
      from: "transition({ ...s, waitStarts: 1 }, AfterKind, StartAfter)",
      to: "transition({ ...s, waitStarts: 1, valueStarts: 1 }, AfterKind, StartAfter)",
      run: "afterFailsTest",
      at: "StartAfter",
      differs: value_starts,
    },
    // `after` with a zero duration waits anyway.
    RunMutant {
      name: "after-zero-waits",
      from: "transition({ ...s, valueStarts: 1 }, AfterKind, StartAfterZero)",
      to: "transition({ ...s, waitStarts: 1 }, AfterKind, StartAfterZero)",
      run: "afterZeroTest",
      at: "StartAfterZero",
      differs: wait_starts,
    },
    // A value that wakes itself inside its poll starts a second wait.
    RunMutant {
      name: "self-wake-restarts-wait",
      from: "transition(s, kind, SelfWake)",
      to: "transition({ ...s, waitStarts: s.waitStarts + 1 }, kind, SelfWake)",
      run: "timeoutValueFirstTest",
      at: "SelfWake",
      differs: wait_starts,
    },
    // Dropping the combined future leaves the wait running.
    RunMutant {
      name: "drop-keeps-wait",
      from: "waitDropped: s.waitStarts == 1 }, kind, DropFuture)",
      to: "waitDropped: false }, kind, DropFuture)",
      run: "afterDroppedWaitingTest",
      at: "DropFuture",
      differs: wait_dropped,
    },
    // A timeout over a value that is complete at once starts its wait.
    RunMutant {
      name: "ready-value-starts-wait",
      from: "complete({ ...s, valueStarts: 1 }, Succeeded)",
      to: "complete({ ...s, valueStarts: 1, waitStarts: 1 }, Succeeded)",
      run: "timeoutReadyTest",
      at: "StartTimeoutReady",
      differs: wait_starts,
    },
    // The deadline overwrites a result the value already decided.
    RunMutant {
      name: "expiry-overwrites-value",
      from: "if (not(running(s)) or not(waitRunning(s))) s",
      to: "if (kind == TimeoutKind and s.outcome == Succeeded) { ...s, outcome: TimedOut }\n      else if (not(running(s)) or not(waitRunning(s))) s",
      run: "timeoutValueFirstTest",
      at: "Elapse",
      differs: outcome,
    },
    // The value overwrites a result the deadline already decided.
    RunMutant {
      name: "value-overwrites-expiry",
      from: "transition(if (running(s) and valueRunning(s)) complete(s, outcome) else s, kind, label)",
      to: "transition(if (s.outcome == TimedOut) { ...s, outcome: outcome } else if (running(s) and valueRunning(s)) complete(s, outcome) else s, kind, label)",
      run: "timeoutExpiresTest",
      at: "Succeed",
      differs: outcome,
    },
    // A timeout that looks at its wait before its value returns the timeout
    // when both are done by the same look.
    RunMutant {
      name: "same-poll-wait-first",
      from: "transition(complete(s, Succeeded), kind, ElapseAndSucceed)",
      to: "transition(complete(s, TimedOut), kind, ElapseAndSucceed)",
      run: "timeoutSamePollTest",
      at: "ElapseAndSucceed",
      differs: outcome,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, RaceDriver::default);
}
