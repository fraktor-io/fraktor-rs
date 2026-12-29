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

//! Replays `crates/remote/kernel/specs/interface/remote_failure_detector_contract.qnt` traces against
//! `FailureDetectorRegistry` and `PhiAccrualFailureDetector` (#266).

extern crate fraktor_remote_testkit;

mod support {
  mod remote_mbt;
  pub(super) use remote_mbt::{call, load, mismatch, Mismatch};
}

use std::{cell::Cell, rc::Rc, time::Duration};

use fraktor_remote_kernel::kernel::failure_detector::{
  phi_accrual_failure_detector::{PhiAccrualFailureDetector, PhiAccrualSettings},
  FailureDetector, FailureDetectorRegistry,
};
use fraktor_remote_port::RemoteClockPort;
use serde::Deserialize;
use support::{call, load, mismatch, Mismatch};

const PEER: &str = "peer-1";

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct History {
  oldest: u64,
  latest: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct DetectorState {
  history: History,
  age: u64,
  monitoring: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Observation {
  #[serde(rename = "NoObservation")]
  Empty(EmptyTuple),
  SentHeartbeat(DetectorState),
  CheckedAvailability(bool),
  RecordedHeartbeat(DetectorState),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct EmptyTuple {
  #[serde(rename = "#tup")]
  items: Vec<serde_json::Value>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct WatcherSlice {
  detector: DetectorState,
  observation: Observation,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct State {
  watcher: WatcherSlice,
}

#[derive(Clone)]
struct ManualClock(Rc<Cell<u64>>);

impl RemoteClockPort for ManualClock {
  fn now_nanos(&self) -> u64 {
    self.0.get().saturating_mul(1_000_000)
  }
}

type DetectorFactory = Box<dyn FnMut() -> PhiAccrualFailureDetector<ManualClock>>;

struct Harness {
  clock: ManualClock,
  registry: FailureDetectorRegistry<&'static str, DetectorFactory, PhiAccrualFailureDetector<ManualClock>>,
  observation: Observation,
}

impl Harness {
  fn new() -> Self {
    let clock = ManualClock(Rc::new(Cell::new(0)));
    let factory_clock = clock.clone();
    let threshold = PhiAccrualFailureDetector::<ManualClock>::phi_for(2, 0.0, 1.0);
    let settings = PhiAccrualSettings::default()
      .with_threshold(threshold)
      .and_then(|s| s.with_max_sample_size(2))
      .and_then(|s| s.with_min_std_deviation(Duration::from_millis(1)))
      .and_then(|s| s.with_first_heartbeat_estimate(Duration::from_millis(4)))
      .expect("valid")
      .with_acceptable_heartbeat_pause(Duration::from_millis(2));
    let factory: DetectorFactory =
      Box::new(move || PhiAccrualFailureDetector::new(settings, factory_clock.clone()).expect("valid"));
    Self {
      clock,
      registry: FailureDetectorRegistry::new(factory),
      observation: Observation::Empty(EmptyTuple { items: Vec::new() }),
    }
  }

  fn detector_state(&self) -> DetectorState {
    let Some(det) = self.registry.detector(&PEER) else {
      return DetectorState { history: History { oldest: 3, latest: 5 }, age: 0, monitoring: false };
    };
    let history = det.history();
    let iv = history.intervals();
    let monitoring = det.is_monitoring();
    let age = if monitoring { self.clock.0.get().saturating_sub(det.last_timestamp_ms().unwrap_or(0)) } else { 0 };
    DetectorState {
      history: History { oldest: iv.front().copied().unwrap_or(3), latest: iv.back().copied().unwrap_or(5) },
      age,
      monitoring,
    }
  }

  fn apply(&mut self, action: &str) -> State {
    let (name, args) = call(action);
    match name {
      | "init" => *self = Self::new(),
      | "watch" => {},
      | "sendHeartbeat" => self.observation = Observation::SentHeartbeat(self.detector_state()),
      | "advance" => {
        let delta_ms: u64 = args[0].parse().expect("positive advance delta");
        self.clock.0.set(self.clock.0.get().saturating_add(delta_ms));
        self.observation = Observation::Empty(EmptyTuple { items: Vec::new() });
      },
      | "receiveHeartbeat" | "receiveWith" => {
        let before = self.detector_state();
        self.registry.heartbeat(PEER);
        self.observation = Observation::RecordedHeartbeat(before);
      },
      | "checkAvailability" | "checkWith" => {
        self.observation = Observation::CheckedAvailability(self.registry.is_available(&PEER));
      },
      | "resetRegistry" => {
        self.registry.reset();
        self.observation = Observation::Empty(EmptyTuple { items: Vec::new() });
      },
      | other => panic!("unexpected Quint action {other}"),
    }
    State { watcher: WatcherSlice { detector: self.detector_state(), observation: self.observation.clone() } }
  }
}

#[test]
fn failure_detector_runs_replay() {
  for (run, rows) in load::<State>(include_str!("remote_failure_detector_traces.json")) {
    let mut harness = Harness::new();
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

fn monitored(oldest: u64, latest: u64, age: u64) -> DetectorState {
  DetectorState { history: History { oldest, latest }, age, monitoring: true }
}

fn state(detector: DetectorState, observation: Observation) -> State {
  State { watcher: WatcherSlice { detector, observation } }
}

fn assert_mutant(run: &str, fixture: &str, expected: Mismatch<State>) {
  let traces = load::<State>(fixture);
  let mut harness = Harness::new();
  let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("mutant must fail replay");
  assert_eq!(diff, expected, "{run}");
}

#[test]
fn failure_detector_rejects_each_mutant() {
  const OUTAGE: &str = include_str!("remote_failure_detector_bug_record_outage_traces.json");
  const EVICT: &str = include_str!("remote_failure_detector_bug_evict_newest_traces.json");
  const THRESH: &str = include_str!("remote_failure_detector_bug_accept_at_threshold_traces.json");
  const MIN_SD: &str = include_str!("remote_failure_detector_bug_ignore_min_deviation_traces.json");
  const PAUSE: &str = include_str!("remote_failure_detector_bug_ignore_acceptable_pause_traces.json");
  assert_mutant(
    "bugRecordOutageInHistoryTest",
    OUTAGE,
    Mismatch {
      step: 5,
      action: "receiveWith(1, true, true)".to_owned(),
      actual: state(monitored(3, 5, 0), Observation::RecordedHeartbeat(monitored(3, 5, 8))),
      expected: state(monitored(5, 8, 0), Observation::RecordedHeartbeat(monitored(3, 5, 8))),
    },
  );
  assert_mutant(
    "bugEvictNewestSampleTest",
    EVICT,
    Mismatch {
      step: 5,
      action: "receiveWith(1, false, false)".to_owned(),
      actual: state(monitored(5, 4, 0), Observation::RecordedHeartbeat(monitored(3, 5, 4))),
      expected: state(monitored(3, 4, 0), Observation::RecordedHeartbeat(monitored(3, 5, 4))),
    },
  );
  assert_mutant(
    "bugAcceptAtThresholdTest",
    THRESH,
    Mismatch {
      step: 5,
      action: "checkWith(pause, minDeviation, true)".to_owned(),
      actual: state(monitored(3, 5, 8), Observation::CheckedAvailability(false)),
      expected: state(monitored(3, 5, 8), Observation::CheckedAvailability(true)),
    },
  );
  assert_mutant(
    "bugIgnoreMinDeviationTest",
    MIN_SD,
    Mismatch {
      step: 9,
      action: "checkWith(pause, 0, false)".to_owned(),
      actual: state(monitored(4, 4, 7), Observation::CheckedAvailability(true)),
      expected: state(monitored(4, 4, 7), Observation::CheckedAvailability(false)),
    },
  );
  assert_mutant(
    "bugIgnoreAcceptablePauseTest",
    PAUSE,
    Mismatch {
      step: 5,
      action: "checkWith(0, minDeviation, false)".to_owned(),
      actual: state(monitored(3, 5, 7), Observation::CheckedAvailability(true)),
      expected: state(monitored(3, 5, 7), Observation::CheckedAvailability(false)),
    },
  );
}
