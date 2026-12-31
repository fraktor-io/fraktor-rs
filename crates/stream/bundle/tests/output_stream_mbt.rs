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

//! Replays `output_stream_contract.qnt` on the `OutputStream` that a running stream materialized.
//!
//! Each run has an actor system of its own, whose actors run on the test thread. The calls of the writer
//! block, so each of them is made on a thread of its own while the test thread lets the stream run.

extern crate fraktor_actor;

#[expect(dead_code, reason = "the materializer module has more helpers, which the integration tests use")]
mod support {
  mod supervised_materializer;
  mod test_time;

  pub(super) use supervised_materializer::started_system;
  pub(super) use test_time::TestTime;
}

use std::{
  cell::RefCell,
  io::{self, ErrorKind, Write},
  rc::Rc,
  result,
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{actor::actor_system::ActorSystem, bytes::byte_string::ByteString};
use fraktor_stream::dsl::{OutputStream, StreamConverters};
use fraktor_stream_kernel::kernel::{attributes::Attributes, materializer::StreamMaterializer, traversal::Keep};
use fraktor_stream_testkit::testkit::{SubscriberEvent, TestSink, TestSubscriber};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};
use support::{started_system, TestTime};

const SPEC: &str = "specs/interface/output_stream_contract.qnt";
const SEED: &str = "0x739";

/// The array of the writes that are not empty (`ARRAY_SIZE` of the spec).
const ARRAY: [u8; 3] = [1, 2, 3];
/// How long a write waits for a permit. It is also the time that the stream has to accept a chunk.
const WRITE_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a write has been waiting for a permit when the receiver cancels.
const BLOCKED: Duration = Duration::from_millis(200);

/// The runs of the contract, each with its number of states.
const RUNS: [(&str, usize); 7] = [
  ("emptyArrayTakesNoPermitTest", 6),
  ("emptyRangeTakesThePermitTest", 6),
  ("rangeIsCutAtTheEndOfTheArrayTest", 7),
  ("emptyRangeIsDrainedBehindCloseTest", 6),
  ("onlyAnEmptyArrayIsLeftOutAfterTheEndTest", 6),
  ("cancelDoesNotEndTheWaitTest", 6),
  ("writeAfterCancelTakesThePermitTest", 6),
];

/// The runs with a broken rule, each with the place where the `OutputStream` first differs.
const MUTANTS: [(&str, &str); 6] = [
  ("mutantEmptyRangeIsLeftOutTest", "step 2 MutantEmptyRangeIsLeftOut.answer: expected Returned, got TimedOut"),
  ("mutantEmptyArrayIsSentTest", "step 2 WriteRange.answer: expected TimedOut, got Returned"),
  ("mutantRangeOutsideIsRefusedTest", "step 1 MutantRangeOutsideIsRefused.answer: expected InvalidInput, got Returned"),
  (
    "mutantRangeIsNotCutTest",
    "step 2 ReceiverAsks.lastChunk: expected Chunk { first: 2, size: 3 }, got Chunk { first: 2, size: 2 }",
  ),
  (
    "mutantCancelFailsTheWaitingWriteTest",
    "step 2 MutantCancelFailsTheWaitingWrite.answer: expected Failed, got TimedOut",
  ),
  ("mutantEndNeedsNoPermitTest", "step 3 MutantEndNeedsNoPermit.answer: expected Failed, got TimedOut"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  NoCall,
  Returned,
  TimedOut,
  Failed,
  InvalidInput,
}

impl Answer {
  fn of(result: &io::Result<()>) -> Self {
    match result.as_ref().map_err(io::Error::kind) {
      | Ok(()) => Self::Returned,
      | Err(ErrorKind::TimedOut) => Self::TimedOut,
      | Err(ErrorKind::Other) => Self::Failed,
      | Err(ErrorKind::InvalidInput) => Self::InvalidInput,
      | Err(kind) => panic!("the spec has no such error: {kind:?}"),
    }
  }
}

/// The part of [`ARRAY`] in a chunk: its first byte, or zero if it has none, and the number of its bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
struct Chunk {
  first: usize,
  size: usize,
}

impl Chunk {
  fn of(bytes: &ByteString) -> Self {
    let bytes: Vec<usize> = bytes.iterator().map(usize::from).collect();
    let first = bytes.first().copied().unwrap_or(0);
    assert!(bytes.iter().copied().eq(first..first + bytes.len()), "{bytes:?} is no part of the array");
    Self { first, size: bytes.len() }
  }
}

/// What the writer and the receiver see (`Seen` of the spec).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  answer: Answer,
  /// The last call lasted at least the write timeout.
  waited: bool,
  received: usize,
  last_chunk: Chunk,
  completed: bool,
}

impl Seen {
  /// Names the first field that differs, with the value of the spec and the one of the implementation.
  fn difference(&self, seen: &Self) -> Option<String> {
    let fields = [
      ("answer", format!("{:?}", self.answer), format!("{:?}", seen.answer)),
      ("waited", self.waited.to_string(), seen.waited.to_string()),
      ("received", self.received.to_string(), seen.received.to_string()),
      ("lastChunk", format!("{:?}", self.last_chunk), format!("{:?}", seen.last_chunk)),
      ("completed", self.completed.to_string(), seen.completed.to_string()),
    ];
    let differs = fields.into_iter().find(|(_, expected, actual)| expected != actual);
    differs.map(|(field, expected, actual)| format!("{field}: expected {expected}, got {actual}"))
  }
}

/// A running stream with a buffer for one chunk, its writer, and its receiver.
struct Stream {
  system: ActorSystem,
  materializer: StreamMaterializer,
  writer: OutputStream,
  receiver: Arc<TestSubscriber<ByteString>>,
  seen: Seen,
}

impl Stream {
  fn start() -> Self {
    let (mut system, materializer) = started_system("OutputStreamReplay");
    let (writer, receiver) = StreamConverters::as_output_stream_with(TestTime::dilated(WRITE_TIMEOUT))
      .into_source()
      .to_mat(TestSink::probe(), Keep::both)
      .with_attributes(Attributes::input_buffer(1, 1).expect("a valid buffer"))
      .run(&materializer)
      .expect("the stream runs");
    system.run_until_idle();
    receiver.expect_subscription();
    let seen =
      Seen { answer: Answer::NoCall, waited: false, received: 0, last_chunk: Chunk::default(), completed: false };
    Self { system, materializer, writer, receiver, seen }
  }

  /// Makes a call that may block, and lets the stream run until the call has returned.
  fn call(&mut self, call: impl FnOnce(&mut OutputStream) -> io::Result<()> + Send) {
    self.call_while(call, |_| {});
  }

  /// Makes a call that may block. `meanwhile` runs beside it, and then the stream until the call has returned.
  fn call_while(
    &mut self,
    call: impl FnOnce(&mut OutputStream) -> io::Result<()> + Send,
    meanwhile: impl FnOnce(&TestSubscriber<ByteString>),
  ) {
    let Self { system, writer, receiver, .. } = self;
    let (result, lasted) = thread::scope(|scope| {
      let calling = scope.spawn(move || {
        let start = Instant::now();
        (call(writer), start.elapsed())
      });
      meanwhile(receiver);
      while !calling.is_finished() {
        system.run_until_idle();
        thread::sleep(TestTime::dilated(Duration::from_millis(1)));
      }
      calling.join().expect("the call returns")
    });
    self.seen.answer = Answer::of(&result);
    self.seen.waited = lasted >= TestTime::dilated(WRITE_TIMEOUT);
  }

  /// Performs `action`. A broken action makes the call that the rule it breaks is about.
  fn perform(&mut self, action: &str, step: &dyn StepView) {
    match action {
      | "WriteEmptyArray" | "MutantEmptyArrayIsSent" => {
        let (off, len) = (pick(step, "off"), pick(step, "len"));
        self.call(|writer| writer.write_range(&[], off, len));
      },
      | "WriteRange"
      | "MutantEmptyRangeIsLeftOut"
      | "MutantRangeOutsideIsRefused"
      | "MutantRangeIsNotCut"
      | "MutantEndNeedsNoPermit" => {
        let (off, len) = (pick(step, "off"), pick(step, "len"));
        self.call(|writer| writer.write_range(&ARRAY, off, len));
      },
      | "Flush" => self.call(Write::flush),
      | "Close" => self.call(OutputStream::close),
      | "ReceiverAsks" => {
        self.receiver.request(1);
        self.no_call();
      },
      | "ReceiverCancels" => {
        self.receiver.cancel();
        self.no_call();
      },
      | "ReceiverCancelsDuringWrite" | "MutantCancelFailsTheWaitingWrite" => {
        let (off, len) = (pick(step, "off"), pick(step, "len"));
        self.call_while(
          |writer| writer.write_range(&ARRAY, off, len),
          |receiver| {
            thread::sleep(TestTime::dilated(BLOCKED));
            receiver.cancel();
          },
        );
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.run_until_idle();
    self.look_at_the_receiver();
  }

  const fn no_call(&mut self) {
    self.seen.answer = Answer::NoCall;
    self.seen.waited = false;
  }

  fn look_at_the_receiver(&mut self) {
    for event in self.receiver.receive_within(Duration::ZERO) {
      match event {
        | SubscriberEvent::OnNext(bytes) => {
          self.seen.received += 1;
          self.seen.last_chunk = Chunk::of(&bytes);
        },
        | SubscriberEvent::OnComplete => self.seen.completed = true,
        | SubscriberEvent::OnSubscribe(_) => panic!("the receiver has a subscription already"),
        | SubscriberEvent::OnError(error) => panic!("the stream fails: {error:?}"),
      }
    }
  }
}

impl Drop for Stream {
  fn drop(&mut self) {
    self.materializer.shutdown();
    self.system.terminate();
    self.system.run_until_idle();
  }
}

/// The argument `name` that the spec recorded for the action of `step`.
fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} records {name}", step.action_taken()));
  T::deserialize(value.clone()).unwrap_or_else(|error| panic!("{}.{name}: {error}", step.action_taken()))
}

/// How many states of a run were compared, and where the implementation first differs.
#[derive(Debug, Default)]
struct Progress {
  states: usize,
  action: String,
  divergence: Option<String>,
}

type SharedProgress = Rc<RefCell<Progress>>;

struct Replay {
  stream: Stream,
  progress: SharedProgress,
}

/// The state after a step. The side of the implementation has the record of the run.
#[derive(Debug)]
struct Compared {
  seen: Seen,
  progress: Option<SharedProgress>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    Seen::deserialize(deserializer).map(|seen| Self { seen, progress: None })
  }
}

impl PartialEq for Compared {
  /// The state of the spec is on the left, both in a live and in a cached replay.
  fn eq(&self, implementation: &Self) -> bool {
    let mut progress = implementation.progress.as_ref().expect("the implementation is on the right").borrow_mut();
    let difference = self.seen.difference(&implementation.seen);
    let place = format!("step {} {}", progress.states, progress.action);
    progress.states += 1;
    progress.divergence = difference.map(|difference| format!("{place}.{difference}"));
    progress.divergence.is_none()
  }
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    action.clone_into(&mut self.progress.borrow_mut().action);
    // The stream is new for each run, so the first step finds it as `Begin` leaves it.
    if action != "Begin" {
      self.stream.perform(action, step);
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    Ok(Compared { seen: self.stream.seen, progress: Some(self.progress.clone()) })
  }
}

impl Driver for Replay {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> Result<Self> {
    replay.observe_state()
  }
}

/// Replays `run`, and returns the number of its states or the place of the first divergence.
fn replay(run: &str) -> result::Result<usize, String> {
  let config = TestRunner {
    test_name: run.into(),
    gen_config: TestConfig { spec: SPEC.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() },
  };
  let progress = SharedProgress::default();
  let driver = Replay { stream: Stream::start(), progress: progress.clone() };
  let outcome = match ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  };
  let Progress { states, divergence, .. } = progress.take();
  match (outcome, divergence) {
    | (Ok(()), None) => Ok(states),
    | (Err(_), Some(divergence)) => Err(divergence),
    | (outcome, _) => panic!("{run}: the replay stopped without a divergence: {outcome:?}"),
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn output_stream_matches_quint_spec() {
  for (run, states) in RUNS {
    assert_eq!(replay(run), Ok(states), "{run}");
  }
}

/// Each broken rule must part from the `OutputStream` at the step and in the field that it is about.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn output_stream_rejects_each_mutant() {
  for (run, divergence) in MUTANTS {
    assert_eq!(replay(run), Err(divergence.to_owned()), "{run}");
  }
}
