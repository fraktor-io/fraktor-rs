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

//! Replays `broadcast_hub_internals.qnt` on the stages of a `BroadcastHub`, one message at a time.
//!
//! The hub and each consumer have an interpreter of their own. After every step the replay compares
//! what each downstream has seen, whether the producer was asked, and how many messages wait for each
//! stage.

use std::io::Error;

use fraktor_stream_kernel::kernel::hub::broadcast::{BroadcastHub, BroadcastHubSource};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  hub_audience::Audience,
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
};

const SPEC: &str = "specs/impl/broadcast_hub_internals_impl.qnt";

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Shown {
  asked: bool,
  for_hub: usize,
  for0: usize,
  for1: usize,
  for2: usize,
  got0: Vec<usize>,
  got1: Vec<usize>,
  got2: Vec<usize>,
  end0: String,
  end1: String,
  end2: String,
}

struct Harness(Audience<BroadcastHubSource<usize>>);

impl Harness {
  fn new(start_after: usize, buffer: usize) -> Self {
    Self(Audience::new(&BroadcastHub::starting_after(start_after, buffer).expect("a valid buffer size")))
  }

  fn observe(&self) -> Shown {
    let audience = &self.0;
    Shown {
      asked: audience.producer().asked,
      for_hub: audience.for_hub(),
      for0: audience.waiting(0),
      for1: audience.waiting(1),
      for2: audience.waiting(2),
      got0: audience.got(0),
      got1: audience.got(1),
      got2: audience.got(2),
      end0: audience.end(0),
      end1: audience.end(1),
      end2: audience.end(2),
    }
  }
}

impl ReplayDriver for Harness {
  type State = Shown;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["shown"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let (action, who, count): (String, _, _) = (pick(step, "name"), pick(step, "who"), pick(step, "count"));
    if action == "opened" {
      *self = Self::new(who, count);
      return Ok(());
    }
    self.0.apply(&action, who, count).map_err(|reason| Error::other(reason).into())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.observe())
  }
}

impl Driver for Harness {
  type State = Shown;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Harness> for Shown {
  fn from_driver(harness: &Harness) -> QuintResult<Self> {
    harness.observe_state()
  }
}

#[test]
fn a_hub_refuses_an_invalid_buffer_size() {
  // `Hub.scala:544-546`.
  for (size, reason) in [
    (0, "Buffer size must be positive"),
    (4096, "Buffer size larger then 4095 is not allowed"),
    (3, "Buffer size must be a power of two"),
  ] {
    let error = BroadcastHub::<u32>::new(size).err().unwrap_or_else(|| panic!("{size} was accepted"));
    assert_eq!(error.to_string(), format!("requirement failed: {reason}"));
  }
  assert!([1, 2, 2048].iter().all(|&size| BroadcastHub::<u32>::new(size).is_ok()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn broadcast_hub_replays_the_runs() {
  let runs: [(&str, usize); 13] = [
    ("everyConsumerGetsEverythingTest", 26),
    ("startsAfterTwoConsumersTest", 14),
    ("wakeupIsNotLostTest", 12),
    ("hubHearsOfHalfABufferTest", 14),
    ("newcomerStartsWhereTheHubWasToldTest", 17),
    ("nextConsumerStartsWhereTheLastStoppedTest", 17),
    ("leavesBeforeItHearsTest", 18),
    ("staysAfterItLeftTest", 9),
    ("completesWithoutConsumersTest", 5),
    ("completesAfterTheLastConsumerTest", 15),
    ("fullHubCompletesLaterTest", 14),
    ("failureReachesEverybodyTest", 14),
    ("stopReachesEverybodyTest", 12),
  ];
  replay_mbt(SPEC, &runs, || Harness::new(0, 1));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn broadcast_hub_rejects_each_broken_hub() {
  let defects: [(&str, &str); 12] = [
    ("bugLosesTheWakeupTest", "step 10 hubHandles.for0: expected 0, got 1"),
    ("bugStaysOpenWithoutConsumersTest", "step 3 consumerJoins.end0: expected \"\", got \"completed\""),
    ("bugStaysOpenAfterTheLastConsumerTest", "step 10 consumerJoins.end1: expected \"\", got \"completed\""),
    ("bugReportsEveryReadTest", "step 11 asksFor.forHub: expected 1, got 0"),
    ("bugStartsAtOnceTest", "step 1 hubStarts.asked: expected true, got false"),
    ("bugPassesTheSlowestTest", "step 12 hubHandles.asked: expected true, got false"),
    ("bugStartsAtTheNewestTest", "step 7 asksFor.got0: expected [], got [0]"),
    ("bugKeepsWhatTheLastReadTest", "step 16 asksFor.got1: expected [0], got [1]"),
    ("bugForgetsTheDetachedTest", "step 5 leaves.forHub: expected 0, got 1"),
    ("bugForgetsThePendingTest", "step 3 producerFails.for0: expected 1, got 2"),
    ("bugMarksTheEndWhileFullTest", "step 9 asksFor.end0: expected \"completed\", got \"\""),
    ("bugLosesTheWaitingEndTest", "step 12 asksFor.end0: expected \"\", got \"completed\""),
  ];
  assert_rejects_run_mutants(SPEC, &defects, || Harness::new(0, 1));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
#[should_panic(expected = "bugForgetsThePendingTest step 3 producerFails.for0: expected 1, got 2")]
fn broadcast_hub_rejects_the_wrong_consumer_at_the_same_step() {
  let wrong_field = [("bugForgetsThePendingTest", "step 3 producerFails.for1: expected 1, got 2")];
  assert_rejects_run_mutants(SPEC, &wrong_field, || Harness::new(0, 1));
}
