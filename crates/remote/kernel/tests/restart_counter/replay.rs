// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay of `specs/interface/remote_restart_counter_contract.qnt` on [`RestartCounter`] (#3019).

use std::{sync::LazyLock, time::Duration};

use fraktor_remote_kernel::kernel::artery::RestartCounter;
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};

use crate::support::{drive, is_cache_mode, replay_cached, Log, Picks, Replayed, ThreadClock};

const MAX_SAMPLES: usize = 60;
const MAX_STEPS: usize = 12;

/// The counter after `i32::MAX` restarts, for every walk that gets there. Only that many calls lead to
/// the wrap of the `Int` (`RestartCounter.scala:26,53`).
static RESTARTED_INT_MAX_TIMES: LazyLock<(RestartCounter<ThreadClock>, bool)> = LazyLock::new(|| {
  let time = ThreadClock::now();
  ThreadClock::set(0);
  let mut counter = RestartCounter::new(3, Duration::from_nanos(5), ThreadClock);
  let mut allowed = true;
  for _ in 0..i32::MAX {
    allowed = counter.restart();
  }
  ThreadClock::set(time);
  (counter, allowed)
});

struct Harness {
  counter: RestartCounter<ThreadClock>,
  allowed: bool,
}

impl Harness {
  fn new(max_restarts: i32, nanos: u64) -> Self {
    ThreadClock::set(0);
    Self { counter: RestartCounter::new(max_restarts, Duration::from_nanos(nanos), ThreadClock), allowed: true }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | init if init.starts_with("init") => *self = Self::new(picks.get("limit"), picks.get("span")),
      | "advance" => ThreadClock::set(ThreadClock::now() + picks.get::<u64>("delta")),
      | "restart" => self.allowed = self.counter.restart(),
      // `initLongWindow` has the limit and the window of the shared counter.
      | "restartIntMaxTimes" => (self.counter, self.allowed) = RESTARTED_INT_MAX_TIMES.clone(),
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    json!({ "s": { "count": self.counter.count(), "allowed": self.allowed } })
  }
}

fn replay(init: &str, step: &str) -> (quint_connect::Result<()>, Log) {
  let (driver, log) = drive(init, Harness::new(0, 0));
  if is_cache_mode() {
    return (replay_cached(driver, &format!("remote_restart_counter_contract/{init}")), log);
  }
  let config = Config {
    test_name: format!("remote_restart_counter {init}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_restart_counter_contract.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(MAX_SAMPLES),
      max_steps: Some(MAX_STEPS),
      seed: "0x3019".to_owned(),
    },
  };
  (run_test(driver, config), log)
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_restart_counter_matches_quint_spec() {
  let (outcome, log) = replay("init", "step");
  assert_eq!(log.assert_followed(outcome), ["advance", "init", "restart"].map(str::to_owned).into());
  let (outcome, log) = replay("initLongWindow", "longStep");
  let all = ["advance", "initLongWindow", "restart", "restartIntMaxTimes"];
  assert_eq!(log.assert_followed(outcome), all.map(str::to_owned).into());
}

/// Every walk below breaks one rule. The replay must stop at an action the rule is about, and only on
/// what it governs. `initSaturates` is the counter before #3019.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_restart_counter_rejects_each_mutant() {
  let view = &["s.count", "s.allowed"];
  for (init, actions, governed) in [
    ("initSaturates", &["restart"][..], &view[..]),
    ("initEndsAtTheDeadline", &["restart"], view),
    ("initNeverEnds", &["restart"], view),
    ("initResetsToZero", &["restart"], &["s.count"]),
    ("initExcludesTheLimit", &["restart"], &["s.allowed"]),
  ] {
    let (outcome, log) = replay(init, "longStep");
    log.assert_rejected(outcome, actions, governed);
  }
}
