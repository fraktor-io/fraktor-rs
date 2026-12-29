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

//! Replays `specs/interface/bounded_queue_contract.qnt` on a `BoundedSourceQueue` in a running stream, on
//! the thread of the test and on thread pools.
//!
//! The queue answers at once, but on threads nobody can tell whether the stage has run already. So the
//! buffer and what the receiver sees are compared at the next state in which the stage has run.

use fraktor_stream_kernel::kernel::{
  error::{NoMoreElementsNeededError, StreamDetachedError, StreamError},
  flow_control::queue::{BoundedQueueStage, BoundedSourceQueue, QueueError, QueueOfferResult},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_cached_run_mutants, assert_rejects_run_mutants, replay_cached_runs, replay_mbt},
  port_user::Act,
  queue_bench::{End, QueueBench},
};

const SPEC: &str = "specs/interface/bounded_queue_contract.qnt";

const BUFFER_SIZE: usize = 2;

const RUNS: &[(&str, usize)] = &[
  ("anOfferWakesTheStageTest", 9),
  ("aCompletedQueueDrainsTest", 10),
  ("anEmptyQueueCompletesWithoutDemandTest", 4),
  ("aFailedQueueDropsItsElementsTest", 9),
  ("aFailureOvertakesAnOfferTest", 5),
  ("aFailedStreamTellsItsCauseTest", 7),
  ("aReceiverThatLeavesIsNoFailureTest", 5),
  ("aClosedQueueStaysClosedTest", 6),
  ("aStoppedStreamIsDetachedTest", 5),
];

/// On threads the stage may push the element of `aFailureOvertakesAnOfferTest` before the queue fails.
const RUNS_ON_THREADS: &[(&str, usize)] = &[
  ("anOfferWakesTheStageTest", 9),
  ("aCompletedQueueDrainsTest", 10),
  ("anEmptyQueueCompletesWithoutDemandTest", 4),
  ("aFailedQueueDropsItsElementsTest", 9),
  ("aFailedStreamTellsItsCauseTest", 7),
  ("aReceiverThatLeavesIsNoFailureTest", 5),
  ("aClosedQueueStaysClosedTest", 6),
  ("aStoppedStreamIsDetachedTest", 5),
];

/// The broken queues of the spec, and where the real one leaves them.
const BUG_RUNS: &[(&str, &str)] = &[
  (
    "bugAFailureLosesItsCauseTest",
    r#"step 3 ReceiverFails.outcome: expected {"tag":"Failed","value":{"tag":"StreamCancelled"}}, got {"tag":"Failed","value":{"tag":"StreamFailure"}}"#,
  ),
  (
    "bugAReceiverThatLeavesLosesItsCauseTest",
    r#"step 3 ReceiverLeaves.outcome: expected {"tag":"Failed","value":{"tag":"StreamCancelled"}}, got {"tag":"Failed","value":{"tag":"NoMoreElementsNeeded"}}"#,
  ),
  (
    "bugAStopIsNoDetachmentTest",
    r#"step 3 SystemStops.outcome: expected {"tag":"Failed","value":{"tag":"NoMoreElementsNeeded"}}, got {"tag":"Failed","value":{"tag":"StreamDetached"}}"#,
  ),
  (
    "bugTheLastEndCountsTest",
    r#"step 4 ReceiverFails.outcome: expected {"tag":"Failed","value":{"tag":"StreamFailure"}}, got {"tag":"Closed"}"#,
  ),
  ("bugTheBufferGrowsTest", "step 3 Offer.accepted: expected 3, got 2"),
  (
    "bugAWakeUpPushesNothingTest",
    r#"step 3 StageRuns.settled: expected {"asked":true,"got":[],"receiver":{"tag":"Receiving"},"size":1}, got {"asked":false,"got":[1],"receiver":{"tag":"Receiving"},"size":0}"#,
  ),
  (
    "bugACompletionDropsTheBufferTest",
    r#"step 4 StageRuns.settled: expected {"asked":false,"got":[],"receiver":{"tag":"GotCompletion"},"size":0}, got {"asked":false,"got":[],"receiver":{"tag":"Receiving"},"size":2}"#,
  ),
  (
    "bugAFailureKeepsTheBufferTest",
    r#"step 4 StageRuns.settled: expected {"asked":false,"got":[],"receiver":{"tag":"GotFailure","value":{"tag":"QueueFailure"}},"size":2}, got {"asked":false,"got":[],"receiver":{"tag":"GotFailure","value":{"tag":"QueueFailure"}},"size":0}"#,
  ),
];

/// Why a queue is over. `StreamCancelled` is the message that took the place of every cause before #3625.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Cause {
  QueueFailure,
  StreamFailure,
  NoMoreElementsNeeded,
  StreamDetached,
  StreamCancelled,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  Open,
  Closed,
  Failed(Cause),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Answer {
  NotOffered,
  Enqueued,
  Dropped,
  QueueClosed,
  Failure(Cause),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Call {
  NotCalled,
  Accepted,
  Refused,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum EndedBy {
  Nobody,
  CompleteCall,
  FailCall,
  ReceiverLeft,
  ReceiverFailure,
  SystemStop,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Receiver {
  Receiving,
  GotCompletion,
  GotFailure(Cause),
  Left,
  Stopped,
}

/// The state of the spec.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Everything {
  size: usize,
  accepted: usize,
  got: Vec<u32>,
  asked: bool,
  due: bool,
  outcome: Outcome,
  ended_by: EndedBy,
  answer: Answer,
  call: Call,
  receiver: Receiver,
}

/// What the holder of the queue has seen.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", from = "Everything")]
struct Seen {
  accepted: usize,
  due: bool,
  outcome: Outcome,
  ended_by: EndedBy,
  answer: Answer,
  call: Call,
  /// `None` until the stage has run.
  settled: Option<Settled>,
}

/// What can be told once the stage has run.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Settled {
  size: usize,
  got: Vec<u32>,
  asked: bool,
  receiver: Receiver,
}

impl From<Everything> for Seen {
  fn from(all: Everything) -> Self {
    let settled = Settled { size: all.size, got: all.got, asked: all.asked, receiver: all.receiver };
    Self {
      accepted: all.accepted,
      due: all.due,
      outcome: all.outcome,
      ended_by: all.ended_by,
      answer: all.answer,
      call: all.call,
      settled: (!all.due).then_some(settled),
    }
  }
}

/// The two errors that the replay gives the stream.
struct Causes {
  queue_failure: StreamError,
  stream_failure: StreamError,
}

impl Causes {
  /// Names `error`, which has to be the same instance as the one that ended the queue.
  fn name(&self, error: &StreamError) -> Cause {
    if error.same_instance(&self.queue_failure) {
      Cause::QueueFailure
    } else if error.same_instance(&self.stream_failure) {
      Cause::StreamFailure
    } else if error.downcast_ref::<NoMoreElementsNeededError>().is_some() {
      Cause::NoMoreElementsNeeded
    } else if error.downcast_ref::<StreamDetachedError>().is_some() {
      Cause::StreamDetached
    } else if error.to_string() == "Stream cancelled" {
      Cause::StreamCancelled
    } else {
      panic!("the spec has no such cause: {error:?}")
    }
  }

  fn answer(&self, result: &QueueOfferResult) -> Answer {
    match result {
      | QueueOfferResult::Enqueued => Answer::Enqueued,
      | QueueOfferResult::Dropped => Answer::Dropped,
      | QueueOfferResult::QueueClosed => Answer::QueueClosed,
      | QueueOfferResult::Failure(error) => Answer::Failure(self.name(error)),
    }
  }
}

struct Stream {
  bench: QueueBench,
  queue: BoundedSourceQueue<u32>,
  causes: Causes,
  accepted: usize,
  /// How often the receiver has asked for an element.
  asks: usize,
  due: bool,
  ended_by: EndedBy,
  answer: Answer,
  call: Call,
}

impl Stream {
  fn start(threads: bool) -> Self {
    let (bench, queue) = QueueBench::start(threads, BoundedQueueStage::<u32>::new(BUFFER_SIZE));
    Self {
      bench,
      queue,
      causes: Causes {
        queue_failure: StreamError::from_message("the queue failed"),
        stream_failure: StreamError::from_message("oops"),
      },
      accepted: 0,
      asks: 0,
      due: false,
      ended_by: EndedBy::Nobody,
      answer: Answer::NotOffered,
      call: Call::NotCalled,
    }
  }

  fn offer(&mut self) {
    let element = u32::try_from(self.accepted + 1).expect("a few elements");
    self.answer = self.causes.answer(&self.queue.offer(element));
    if self.answer == Answer::Enqueued {
      self.accepted += 1;
      self.due = true;
    }
  }

  fn called(&mut self, result: Result<(), StreamError>) {
    self.call = match result {
      | Ok(()) => {
        self.due = true;
        Call::Accepted
      },
      | Err(error) => {
        assert_eq!(error.downcast_ref(), Some(&QueueError::AlreadyCompleted));
        Call::Refused
      },
    };
  }

  /// Plays one step of the spec behind `Start`.
  fn play(&mut self, action: &str) {
    let was_over = self.queue.is_completed();
    let by = match action {
      | "Offer" => {
        self.offer();
        EndedBy::Nobody
      },
      | "HolderCompletes" => {
        let result = self.queue.complete();
        self.called(result);
        EndedBy::CompleteCall
      },
      | "HolderFails" => {
        let result = self.queue.fail(self.causes.queue_failure.clone());
        self.called(result);
        EndedBy::FailCall
      },
      | "StageRuns" => {
        self.bench.rest();
        self.due = false;
        EndedBy::Nobody
      },
      | "ReceiverAsks" => {
        self.asks += 1;
        self.bench.receiver_acts(Act::Ask);
        EndedBy::Nobody
      },
      | "ReceiverLeaves" => {
        self.bench.receiver_acts(Act::CancelWithoutCause);
        EndedBy::ReceiverLeft
      },
      | "ReceiverFails" => {
        self.bench.receiver_acts(Act::Cancel(self.causes.stream_failure.clone()));
        EndedBy::ReceiverFailure
      },
      | "SystemStops" => {
        self.bench.stop();
        EndedBy::SystemStop
      },
      | "Idle" => EndedBy::Nobody,
      | other => panic!("the driver does not know the action `{other}`"),
    };
    if !was_over && self.queue.is_completed() {
      self.ended_by = by;
    }
  }

  /// How the queue is over. An offer to a queue that is over changes nothing.
  fn outcome(&self) -> Outcome {
    if !self.queue.is_completed() {
      return Outcome::Open;
    }
    match self.causes.answer(&self.queue.offer(0)) {
      | Answer::QueueClosed => Outcome::Closed,
      | Answer::Failure(cause) => Outcome::Failed(cause),
      | answer => panic!("a queue that is over answered {answer:?}"),
    }
  }

  fn settled(&self) -> Settled {
    let (got, end) = (self.bench.got(), self.bench.end());
    Settled {
      size: self.queue.size(),
      asked: end.is_none() && self.asks > got.len(),
      got,
      receiver: match end {
        | None => Receiver::Receiving,
        | Some(End::Completed) => Receiver::GotCompletion,
        | Some(End::Failed(error)) => Receiver::GotFailure(self.causes.name(&error)),
        | Some(End::Left) => Receiver::Left,
        | Some(End::Stopped) => Receiver::Stopped,
      },
    }
  }

  fn seen(&self) -> Seen {
    Seen {
      accepted: self.accepted,
      due: self.due,
      outcome: self.outcome(),
      ended_by: self.ended_by,
      answer: self.answer,
      call: self.call,
      settled: (!self.due).then(|| self.settled()),
    }
  }
}

struct BoundedQueue {
  threads: bool,
  stream: Option<Stream>,
}

impl BoundedQueue {
  const fn on_this_thread() -> Self {
    Self { threads: false, stream: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, stream: None }
  }
}

impl ReplayDriver for BoundedQueue {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      self.stream = Some(Stream::start(self.threads));
    } else {
      self.stream.as_mut().expect("Start comes first").play(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.stream.as_ref().expect("Start comes first").seen())
  }
}

impl Driver for BoundedQueue {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<BoundedQueue> for Seen {
  fn from_driver(driver: &BoundedQueue) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for BoundedQueue {
  fn drop(&mut self) {
    if let Some(stream) = &self.stream {
      stream.bench.assert_ran_on(self.threads);
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_queue_replays_the_runs() {
  replay_mbt(SPEC, RUNS, BoundedQueue::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_queue_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS_ON_THREADS, BoundedQueue::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn bounded_queue_follows_the_cached_runs() {
  replay_cached_runs("bounded_queue_contract", RUNS, BoundedQueue::on_this_thread);
  assert_rejects_cached_run_mutants("bounded_queue_contract", BUG_RUNS, BoundedQueue::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn bounded_queue_rejects_the_bug_runs() {
  assert_rejects_run_mutants(SPEC, BUG_RUNS, BoundedQueue::on_this_thread);
}
