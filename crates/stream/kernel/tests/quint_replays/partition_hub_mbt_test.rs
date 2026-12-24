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

//! Replays `partition_hub_internals.qnt` on the stages of a `PartitionHub`, one message at a time.
//!
//! After every step the replay compares what the producer, the partitioner and each downstream have seen,
//! and how many messages wait for each stage.

use std::{
  io::Error,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  hub::partition::{ConsumerInfo, PartitionHub, PartitionHubSource},
};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  hub_audience::Audience,
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
};

const SPEC: &str = "../bundle/specs/partition_hub_internals.qnt";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Shown {
  asked: bool,
  cancelled: bool,
  call: i64,
  ids: Vec<u64>,
  sizes: Vec<usize>,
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

/// What the partitioner was shown last, and its answers: the identifier of a consumer, `DROPS` or `FAILS`
/// for each element.
#[derive(Default)]
struct Calls {
  element: Option<usize>,
  ids: Vec<u64>,
  sizes: Vec<usize>,
  answers: Vec<i64>,
}

const DROPS: i64 = -1;
const FAILS: i64 = -2;

struct Harness {
  calls: Arc<Mutex<Calls>>,
  audience: Audience<PartitionHubSource<usize>>,
}

impl Harness {
  fn new(start_after: usize, buffer: usize) -> Self {
    let calls = Arc::new(Mutex::new(Calls::default()));
    let of_partitioner = calls.clone();
    let partitioner = move || {
      let calls = of_partitioner.clone();
      move |consumers: &ConsumerInfo<'_>, element: &usize| {
        let mut calls = calls.lock().expect("calls");
        calls.element = Some(*element);
        calls.ids = consumers.consumer_ids().collect();
        calls.sizes = calls.ids.iter().map(|&id| consumers.queue_size(id)).collect::<Result<_, _>>()?;
        match calls.answers[*element] {
          | DROPS => Ok(None),
          | FAILS => Err(StreamError::from_message("the partitioner fails")),
          | id => Ok(Some(id.unsigned_abs())),
        }
      }
    };
    let hub = PartitionHub::stateful(partitioner, start_after, buffer).expect("a valid buffer size");
    Self { calls, audience: Audience::new(&hub) }
  }

  fn calls(&self) -> MutexGuard<'_, Calls> {
    self.calls.lock().expect("calls")
  }

  fn observe(&self) -> Shown {
    let (audience, calls) = (&self.audience, self.calls());
    Shown {
      asked: audience.producer().asked,
      cancelled: audience.producer().cancelled,
      call: calls.element.map_or(-1, |element| i64::try_from(element).expect("a small number")),
      ids: calls.ids.clone(),
      sizes: calls.sizes.clone(),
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

impl Driver for Harness {
  type State = Shown;

  fn config() -> Config {
    Config { state: &["shown"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    let action: String = pick(step, "name");
    let count = pick(step, "count");
    if action == "opened" {
      *self = Self::new(pick(step, "who"), count);
      return Ok(());
    }
    let who: i64 = pick(step, "who");
    if action == "producerGives" {
      self.calls().answers.push(who);
    }
    // Only an answer of the partitioner can be negative.
    let who = usize::try_from(who).unwrap_or_default();
    self.audience.apply(&action, who, count).map_err(|reason| Error::other(reason).into())
  }
}

impl State<Harness> for Shown {
  fn from_driver(harness: &Harness) -> QuintResult<Self> {
    Ok(harness.observe())
  }
}

#[test]
fn a_hub_refuses_an_empty_buffer() {
  // `Hub.scala:1282`.
  let error = PartitionHub::<u32>::new(|_, _| Ok(None), 0, 0).err().expect("an empty buffer was accepted");
  assert_eq!(error.to_string(), "requirement failed: Buffer size must be positive");
  assert!(PartitionHub::<u32>::new(|_, _| Ok(None), 0, 1).is_ok());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn partition_hub_replays_the_runs() {
  let runs: [(&str, usize); 16] = [
    ("elementsGoToTheChosenTest", 23),
    ("startsAfterTwoConsumersTest", 15),
    ("elementsWaitForTheFirstConsumerTest", 10),
    ("partitionerSeesTheQueueSizesTest", 13),
    ("wakeupIsNotLostTest", 11),
    ("hubHearsOfHalfABufferTest", 12),
    ("othersGoOnWithoutTheLeaverTest", 16),
    ("hubWaitsForTheNextConsumerTest", 13),
    ("cancelledConsumerStaysTest", 12),
    ("completesWithoutConsumersTest", 5),
    ("completesAfterTheLastConsumerTest", 12),
    ("newcomerDuringTheDrainWaitsTest", 17),
    ("failureReachesEverybodyTest", 13),
    ("stopReachesEverybodyTest", 12),
    ("strangerEndsTheHubTest", 9),
    ("partitionerFailureEndsTheHubTest", 9),
  ];
  replay_mbt(SPEC, &runs, || Harness::new(0, 1));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn partition_hub_rejects_each_broken_hub() {
  let defects: [(&str, &str); 14] = [
    ("bugLosesTheWakeupTest", "step 8 hubHandles.for0: expected 0, got 1"),
    ("bugHidesTheQueueSizesTest", "step 11 producerGives.sizes: expected [0,0], got [1,0]"),
    ("bugKeepsThePendingTest", "step 6 hubHandles.call: expected -1, got 1"),
    ("bugStartsAtOnceTest", "step 1 hubStarts.asked: expected true, got false"),
    ("bugIgnoresTheBufferTest", "step 8 producerGives.asked: expected true, got false"),
    ("bugReportsEveryReadTest", "step 9 asksFor.forHub: expected 1, got 0"),
    ("bugKeepsThePlaceTest", "step 12 hubHandles.asked: expected false, got true"),
    ("bugAsksWithoutConsumersTest", "step 8 hubHandles.asked: expected true, got false"),
    ("bugPassesOverTheCancelledTest", "step 8 producerGives.cancelled: expected true, got false"),
    ("bugCompletesTheNewcomerTest", "step 12 asksFor.end1: expected \"completed\", got \"\""),
    ("bugStaysOpenWithoutConsumersTest", "step 3 consumerJoins.end0: expected \"\", got \"completed\""),
    ("bugStaysOpenAfterTheLastConsumerTest", "step 10 consumerJoins.end1: expected \"\", got \"completed\""),
    ("bugForgetsThePendingTest", "step 3 producerFails.for0: expected 1, got 2"),
    ("bugIgnoresAStrangerTest", "step 6 producerGives.asked: expected true, got false"),
  ];
  assert_rejects_run_mutants(SPEC, &defects, || Harness::new(0, 1));
}
