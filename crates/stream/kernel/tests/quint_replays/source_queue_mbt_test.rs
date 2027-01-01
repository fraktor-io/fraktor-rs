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

//! Replays `specs/interface/source_queue_contract.qnt` on a `SourceQueueWithComplete` in a running stream,
//! on the thread of the test and on thread pools.
//!
//! Nobody can tell which calls the stage has handled while some wait in its inbox. So the answers and
//! what the receiver sees are compared at the next state in which the inbox is empty.

use std::{
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Wake, Waker},
};

use fraktor_stream_kernel::kernel::{
  error::{AbruptStageTerminationError, BufferOverflowError, StreamDetachedError, StreamError},
  flow_control::queue::{OfferFuture, QueueError, QueueOfferResult, QueueSourceStage, SourceQueueWithComplete},
  operators::OverflowStrategy,
  stage::callback::AsyncFeedback,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{de::IgnoredAny, Deserialize, Serialize};

use crate::{
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
  },
  port_user::Act,
  queue_bench::{End, QueueBench},
};

const SPEC: &str = "specs/interface/source_queue_contract.qnt";

const MAX_BUFFER: usize = 1;
const MAX_CONCURRENT_OFFERS: usize = 1;

const RUNS: &[(&str, usize)] = &[
  ("aFullBufferHoldsOneOfferBackTest", 9),
  ("anOfferMeetsTheDemandTest", 4),
  ("anOfferFromACallbackOvertakesTheInboxTest", 6),
  ("anOfferFromACallbackIsHandledTest", 6),
  ("completionWaitsForAllElementsTest", 10),
  ("anEmptyQueueCompletesTest", 3),
  ("anOfferBehindTheCompletionIsDroppedTest", 8),
  ("anOverflowFailsTheStreamTest", 6),
  ("aFailureOfTheHolderEndsTheStreamTest", 8),
  ("aReceiverThatLeavesClosesTheQueueTest", 9),
  ("aFailedReceiverClosesTheQueueTest", 6),
  ("aStoppedStreamFailsTheWatchTest", 5),
];

/// On threads the offer from the callback of `anOfferFromACallbackOvertakesTheInboxTest` may get the number
/// of the other one.
const RUNS_ON_THREADS: &[(&str, usize)] = &[
  ("aFullBufferHoldsOneOfferBackTest", 9),
  ("anOfferMeetsTheDemandTest", 4),
  ("anOfferFromACallbackIsHandledTest", 6),
  ("completionWaitsForAllElementsTest", 10),
  ("anEmptyQueueCompletesTest", 3),
  ("anOfferBehindTheCompletionIsDroppedTest", 8),
  ("anOverflowFailsTheStreamTest", 6),
  ("aFailureOfTheHolderEndsTheStreamTest", 8),
  ("aReceiverThatLeavesClosesTheQueueTest", 9),
  ("aFailedReceiverClosesTheQueueTest", 6),
  ("aStoppedStreamFailsTheWatchTest", 5),
];

/// The broken queues of the spec, and where the real one leaves them.
const BUG_RUNS: &[(&str, &str)] = &[
  (
    "bugAStopIsNoDetachmentTest",
    r#"step 3 SystemStops.settled: expected {"answers":[{"tag":"Enqueued"}],"got":[],"receiver":{"tag":"Stopped"},"watch":{"tag":"WatchFailed","value":{"tag":"AbruptTermination"}}}, got {"answers":[{"tag":"Enqueued"}],"got":[],"receiver":{"tag":"Stopped"},"watch":{"tag":"WatchFailed","value":{"tag":"StreamDetached"}}}"#,
  ),
  (
    "bugAFailedReceiverFailsTheWatchTest",
    r#"step 5 ReceiverFails.settled: expected {"answers":[{"tag":"Enqueued"},{"tag":"QueueClosed"}],"got":[],"receiver":{"tag":"Left"},"watch":{"tag":"WatchFailed","value":{"tag":"HolderFailure"}}}, got {"answers":[{"tag":"Enqueued"},{"tag":"QueueClosed"}],"got":[],"receiver":{"tag":"Left"},"watch":{"tag":"Done"}}"#,
  ),
  (
    "bugTwoOffersWaitTest",
    r#"step 6 StageHandles.settled: expected {"answers":[{"tag":"Enqueued"},{"tag":"Waiting"},{"tag":"Waiting"}],"got":[],"receiver":{"tag":"Receiving"},"watch":{"tag":"Watching"}}, got {"answers":[{"tag":"Enqueued"},{"tag":"Waiting"},{"tag":"Refused"}],"got":[],"receiver":{"tag":"Receiving"},"watch":{"tag":"Watching"}}"#,
  ),
  (
    "bugACancellationForgetsTheWaitingOfferTest",
    r#"step 5 ReceiverLeaves.settled: expected {"answers":[{"tag":"Enqueued"},{"tag":"Waiting"}],"got":[],"receiver":{"tag":"Left"},"watch":{"tag":"Done"}}, got {"answers":[{"tag":"Enqueued"},{"tag":"QueueClosed"}],"got":[],"receiver":{"tag":"Left"},"watch":{"tag":"Done"}}"#,
  ),
  (
    "bugAStopForgetsTheInboxTest",
    r#"step 6 StageHandles.settled: expected {"answers":[{"tag":"Enqueued"},{"tag":"Overflowed"},{"tag":"Waiting"},{"tag":"Waiting"}],"got":[],"receiver":{"tag":"GotFailure","value":{"tag":"BufferOverflow"}},"watch":{"tag":"WatchFailed","value":{"tag":"BufferOverflow"}}}, got {"answers":[{"tag":"Enqueued"},{"tag":"Overflowed"},{"tag":"Detached"},{"tag":"Detached"}],"got":[],"receiver":{"tag":"GotFailure","value":{"tag":"BufferOverflow"}},"watch":{"tag":"WatchFailed","value":{"tag":"BufferOverflow"}}}"#,
  ),
  (
    "bugTheCompletionDropsTheBufferTest",
    r#"step 4 StageHandles.settled: expected {"answers":[{"tag":"Enqueued"}],"got":[],"receiver":{"tag":"GotCompletion"},"watch":{"tag":"Done"}}, got {"answers":[{"tag":"Enqueued"}],"got":[],"receiver":{"tag":"Receiving"},"watch":{"tag":"Watching"}}"#,
  ),
  (
    "bugATerminatingQueueForgetsAnOfferTest",
    r#"step 6 StageHandles.settled: expected {"answers":[{"tag":"Enqueued"},{"tag":"Waiting"}],"got":[],"receiver":{"tag":"Receiving"},"watch":{"tag":"Watching"}}, got {"answers":[{"tag":"Enqueued"},{"tag":"Dropped"}],"got":[],"receiver":{"tag":"Receiving"},"watch":{"tag":"Watching"}}"#,
  ),
  (
    "bugAnOfferFromACallbackVanishesTest",
    r#"step 3 StageHandles.settled: expected {"answers":[{"tag":"Enqueued"},{"tag":"Waiting"}],"got":[1],"receiver":{"tag":"Receiving"},"watch":{"tag":"Watching"}}, got {"answers":[{"tag":"Enqueued"},{"tag":"Enqueued"}],"got":[1],"receiver":{"tag":"Receiving"},"watch":{"tag":"Watching"}}"#,
  ),
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Overflow {
  Backpressure,
  FailStream,
}

/// Before #3625 a stopped stage gave `AbruptTermination` to `watchCompletion`.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Cause {
  HolderFailure,
  BufferOverflow,
  StreamDetached,
  AbruptTermination,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Waiting,
  Enqueued,
  Dropped,
  QueueClosed,
  Overflowed,
  Refused,
  Detached,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Watch {
  Watching,
  Done,
  #[serde(rename = "WatchFailed")]
  Failed(Cause),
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

/// The part of the state of the spec that the holder and the receiver see, and the inbox.
#[derive(Clone, Debug, Deserialize)]
struct Everything {
  inbox: Vec<IgnoredAny>,
  answers: Vec<Answer>,
  got: Vec<u32>,
  watch: Watch,
  receiver: Receiver,
}

/// What can be told: everything once the inbox is empty, and nothing before.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(from = "Everything")]
struct Seen {
  settled: Option<Settled>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Settled {
  answers: Vec<Answer>,
  got: Vec<u32>,
  watch: Watch,
  receiver: Receiver,
}

impl From<Everything> for Seen {
  fn from(Everything { inbox, answers, got, watch, receiver }: Everything) -> Self {
    Self { settled: inbox.is_empty().then_some(Settled { answers, got, watch, receiver }) }
  }
}

/// The holder of the queue. The callbacks of its offers offer through it as well.
struct Holder {
  queue: SourceQueueWithComplete<u32>,
  offers: Mutex<Vec<OfferFuture>>,
}

impl Holder {
  /// Offers the number of the offer. The first one is 1.
  fn offer(&self) {
    let mut offers = self.offers.lock().expect("offers");
    let number = u32::try_from(offers.len() + 1).expect("a few offers");
    offers.push(self.queue.offer(number));
  }
}

/// Offers again when the offer that it waits for is answered.
struct OfferAgain(Arc<Holder>);

impl Wake for OfferAgain {
  fn wake(self: Arc<Self>) {
    self.0.offer();
  }
}

struct Stream {
  bench: QueueBench,
  holder: Arc<Holder>,
  watch: AsyncFeedback,
  failure: StreamError,
  settled: bool,
}

impl Stream {
  fn start(threads: bool, overflow: Overflow) -> Self {
    let strategy = match overflow {
      | Overflow::Backpressure => OverflowStrategy::Backpressure,
      | Overflow::FailStream => OverflowStrategy::Fail,
    };
    let stage = QueueSourceStage::<u32>::new(MAX_BUFFER, strategy, MAX_CONCURRENT_OFFERS);
    let (bench, queue) = QueueBench::start(threads, stage);
    let watch = queue.watch_completion();
    let holder = Arc::new(Holder { queue, offers: Mutex::default() });
    Self { bench, holder, watch, failure: StreamError::from_message("the holder failed"), settled: true }
  }

  fn offer_twice(&self) {
    self.holder.offer();
    let waker = Waker::from(Arc::new(OfferAgain(self.holder.clone())));
    let answered = {
      let mut offers = self.holder.offers.lock().expect("offers");
      let last = offers.last_mut().expect("the offer");
      Pin::new(last).poll(&mut Context::from_waker(&waker)).is_ready()
    };
    if answered {
      waker.wake();
    }
  }

  /// Plays one step of the spec behind `Start`.
  fn play(&mut self, step: &dyn StepView) {
    // On threads the stage may handle a call before it returns, so this comes ahead of the call.
    let was_over = self.settled && self.bench.end().is_some();
    let calls_the_queue = match step.action_taken() {
      | "HolderOffers" => {
        self.holder.offer();
        true
      },
      | "HolderOffersTwice" => {
        self.offer_twice();
        true
      },
      | "HolderCompletes" => {
        self.holder.queue.complete();
        true
      },
      | "HolderFails" => {
        self.holder.queue.fail(self.failure.clone());
        true
      },
      | "StageHandles" => {
        self.bench.rest();
        self.settled = pick(step, "last");
        false
      },
      | "ReceiverAsks" => {
        self.bench.receiver_acts(Act::Ask);
        false
      },
      | "ReceiverLeaves" => {
        self.bench.receiver_acts(Act::CancelWithoutCause);
        false
      },
      | "ReceiverFails" => {
        self.bench.receiver_acts(Act::Cancel(StreamError::from_message("oops")));
        false
      },
      | "SystemStops" => {
        self.bench.stop();
        false
      },
      | "Idle" => false,
      | other => panic!("the driver does not know the action `{other}`"),
    };
    if calls_the_queue {
      // A stream that was over already puts nothing in the inbox.
      self.settled = was_over;
    }
  }

  fn cause(&self, error: &StreamError) -> Cause {
    if error.same_instance(&self.failure) {
      Cause::HolderFailure
    } else if error.downcast_ref::<BufferOverflowError>().is_some() {
      Cause::BufferOverflow
    } else if error.downcast_ref::<StreamDetachedError>().is_some() {
      Cause::StreamDetached
    } else if error.downcast_ref::<AbruptStageTerminationError>().is_some() {
      Cause::AbruptTermination
    } else {
      panic!("the spec has no such cause: {error:?}")
    }
  }

  fn answer(&self, offer: &OfferFuture) -> Answer {
    match offer.value() {
      | None => Answer::Waiting,
      | Some(Ok(QueueOfferResult::Enqueued)) => Answer::Enqueued,
      | Some(Ok(QueueOfferResult::Dropped)) => Answer::Dropped,
      | Some(Ok(QueueOfferResult::QueueClosed)) => Answer::QueueClosed,
      | Some(Ok(QueueOfferResult::Failure(error))) if self.cause(&error) == Cause::BufferOverflow => Answer::Overflowed,
      | Some(Err(error)) if error.downcast_ref() == Some(&QueueError::PreviousOfferPending) => Answer::Refused,
      | Some(Err(error)) if error.downcast_ref::<StreamDetachedError>().is_some() => Answer::Detached,
      | answer => panic!("the spec has no such answer: {answer:?}"),
    }
  }

  fn settled(&self) -> Settled {
    Settled {
      answers: self.holder.offers.lock().expect("offers").iter().map(|offer| self.answer(offer)).collect(),
      got: self.bench.got(),
      watch: match self.watch.value() {
        | None => Watch::Watching,
        | Some(Ok(())) => Watch::Done,
        | Some(Err(error)) => Watch::Failed(self.cause(&error)),
      },
      receiver: match self.bench.end() {
        | None => Receiver::Receiving,
        | Some(End::Completed) => Receiver::GotCompletion,
        | Some(End::Failed(error)) => Receiver::GotFailure(self.cause(&error)),
        | Some(End::Left) => Receiver::Left,
        | Some(End::Stopped) => Receiver::Stopped,
      },
    }
  }
}

struct SourceQueue {
  threads: bool,
  stream: Option<Stream>,
}

impl SourceQueue {
  const fn on_this_thread() -> Self {
    Self { threads: false, stream: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, stream: None }
  }
}

impl ReplayDriver for SourceQueue {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Start" {
      self.stream = Some(Stream::start(self.threads, pick(step, "overflow")));
    } else {
      self.stream.as_mut().expect("Start comes first").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let stream = self.stream.as_ref().expect("Start comes first");
    Ok(Seen { settled: stream.settled.then(|| stream.settled()) })
  }
}

impl Driver for SourceQueue {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<SourceQueue> for Seen {
  fn from_driver(driver: &SourceQueue) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for SourceQueue {
  fn drop(&mut self) {
    if let Some(stream) = &self.stream {
      stream.bench.assert_ran_on(self.threads);
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_queue_replays_the_runs() {
  replay_mbt(SPEC, RUNS, SourceQueue::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_queue_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS_ON_THREADS, SourceQueue::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn source_queue_follows_the_cached_runs() {
  replay_cached_runs("source_queue_contract", RUNS, SourceQueue::on_this_thread);
  assert_rejects_cached_run_mutants("source_queue_contract", BUG_RUNS, SourceQueue::on_this_thread);
}

/// The cached traces on the thread pools.
#[test]
fn source_queue_follows_the_cached_runs_on_threads() {
  replay_cached_runs("source_queue_contract", RUNS_ON_THREADS, SourceQueue::on_threads);
  assert_rejects_cached_run_mutants("source_queue_contract", BUG_RUNS, SourceQueue::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_queue_rejects_the_bug_runs() {
  assert_rejects_run_mutants(SPEC, BUG_RUNS, SourceQueue::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_queue_rejects_the_bug_runs_on_threads() {
  assert_rejects_run_mutants(SPEC, BUG_RUNS, SourceQueue::on_threads);
}
