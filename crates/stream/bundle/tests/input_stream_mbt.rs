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

//! Replays `input_stream_sink_contract.qnt` of the stream kernel on the blocking `InputStream`.
//!
//! The reader blocks on the test thread. What arrives while it waits comes with the reader on a thread of its
//! own, and the interpreter runs the messages to the stage one by one.

extern crate fraktor_actor;

mod support {
  mod test_time;

  pub(super) use test_time::TestTime;
}

use std::{
  cell::RefCell,
  io::{self, ErrorKind},
  rc::Rc,
  result,
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream::dsl::{InputStream, StreamConverters};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptStageTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  operators::SinkStage,
  shape::OutletId,
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer, Serialize};
use serde_json::Value;
use support::TestTime;

/// The contract of the stage and its reader. The kernel replays it on its reader, which does not block.
const SPEC: &str = "../kernel/specs/interface/input_stream_sink_contract.qnt";
const SEED: &str = "0x739";

/// No step makes the interpreter handle as many events.
const EVENTS: usize = 100;
const UPSTREAM: usize = 0;
const SINK: usize = 1;
const OUT: OutletId = OutletId::new(0);
/// `CHUNK` of the spec.
const CHUNK: u8 = 2;
/// The place of a read in the array, which is longer than each read of the contract.
const BEGIN: usize = 1;
/// How long a read waits. It is also the time that a signal has to reach a reader that waits for it.
const READ_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a read has been waiting when a signal arrives.
const BLOCKED: Duration = Duration::from_millis(50);

/// The runs of the contract, each with its number of states.
const RUNS: [(&str, usize); 16] = [
  ("readsAcrossChunksTest", 6),
  ("chunkIsAskedForWhenTheLastIsReadTest", 8),
  ("oneReadOfSeveralChunksAsksOnceTest", 8),
  ("newsWithoutRoomAsksForNothingTest", 8),
  ("blockedReadGetsTheNextChunkTest", 6),
  ("emptyChunkWakesNobodyTest", 4),
  ("completionComesBehindTheDataTest", 5),
  ("failureComesBehindTheDataTest", 6),
  ("failureTakesThePlaceOfTheBytesTest", 7),
  ("failureWakesTheReaderTest", 3),
  ("stopWakesTheReaderTest", 3),
  ("stopBeforeTheFirstReadTest", 4),
  ("closeCancelsTheUpstreamTest", 7),
  ("closeComesBehindTheNewsTest", 7),
  ("closeComesBehindOneNewsOfTwoChunksTest", 9),
  ("wrongAndEmptyReadsTakeNothingTest", 7),
];

/// The runs with a broken rule, each with the place where the `InputStream` first differs.
const MUTANTS: [(&str, &str); 9] = [
  ("mutantReaderTellsTooEarlyTest", "step 4 StageHearsTheReader.demand: expected true, got false"),
  ("mutantReaderTellsNothingTest", "step 5 StageHearsTheReader.demand: expected false, got true"),
  ("mutantCloseTellsOfADroppedChunkTest", "step 4 StageHearsTheReader.demand: expected true, got false"),
  (
    "mutantReaderHidesTheFailureTest",
    r#"step 4 MutantReaderReads.answer: expected {"tag":"Bytes"}, got {"tag":"UpstreamFailed"}"#,
  ),
  (
    "mutantEndOvertakesTheDataTest",
    r#"step 3 MutantReaderReads.answer: expected {"tag":"EndOfStream"}, got {"tag":"Bytes"}"#,
  ),
  (
    "mutantStopWakesNobodyTest",
    r#"step 1 MutantReaderWaitsFor.answer: expected {"tag":"TimedOut"}, got {"tag":"StoppedAbruptly"}"#,
  ),
  ("mutantStageAsksWithoutRoomTest", "step 2 MutantUpstreamSends.demand: expected true, got false"),
  ("mutantStageAsksNoMoreTest", "step 4 MutantStageHearsTheReader.demand: expected false, got true"),
  ("mutantCloseCancelsNothingTest", "step 2 MutantStageHearsTheReader.demand: expected true, got false"),
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Signal {
  Chunk,
  Completion,
  Failure,
  Stop,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Answer {
  #[default]
  NotAsked,
  Bytes,
  EndOfStream,
  UpstreamFailed,
  StoppedAbruptly,
  TimedOut,
  Closed,
  InvalidArguments,
}

impl Answer {
  /// The answer that `error` is, after a read that lasted as long as `lasted`.
  fn of(error: &io::Error, lasted: Duration) -> Self {
    if error.kind() == ErrorKind::InvalidInput {
      return Self::InvalidArguments;
    }
    let cause = error.get_ref().and_then(|cause| cause.downcast_ref::<StreamError>());
    if cause.is_some_and(|cause| cause.downcast_ref::<AbruptStageTerminationError>().is_some()) {
      return Self::StoppedAbruptly;
    }
    match error.to_string().as_str() {
      | "upstream failed" => Self::UpstreamFailed,
      | "Reactive stream is terminated, no reads are possible" => Self::Closed,
      | "Timeout on waiting for new data" => {
        assert!(lasted >= TestTime::dilated(READ_TIMEOUT), "the read gave up after {lasted:?}");
        Self::TimedOut
      },
      | other => panic!("the spec has no such answer: {other}"),
    }
  }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum UpstreamEnd {
  #[default]
  Sending,
  Completed,
  Failed,
  Cancelled,
  Stopped,
}

/// What the reader and the upstream see (`Seen` of the spec).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  answer: Answer,
  got: usize,
  last_byte: u8,
  demand: bool,
  upstream: UpstreamEnd,
}

impl Seen {
  /// Names the first field that differs, with the value of the spec and the one of the implementation.
  fn difference(&self, seen: &Self) -> Option<String> {
    let [expected, actual] = [self, seen].map(|seen| serde_json::to_value(seen).expect("a record"));
    let fields = expected.as_object().expect("a record");
    let differs = |(field, value): &(&String, &Value)| actual.get(field.as_str()) != Some(*value);
    fields.iter().find(differs).map(|(field, value)| format!("{field}: expected {value}, got {}", actual[field]))
  }
}

/// How the stream ended for the upstream.
#[derive(Clone, Default)]
struct Upstream(Arc<Mutex<UpstreamEnd>>);

impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> result::Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> result::Result<(), StreamError> {
    *self.0.lock().expect("upstream") = UpstreamEnd::Cancelled;
    cx.cancel_stage(cause);
    Ok(())
  }
}

/// The side of the stage: the interpreter with the upstream and the stage.
struct Stages {
  interpreter: GraphInterpreter,
  upstream: Upstream,
  sent: u8,
}

impl Stages {
  fn upstream(&mut self, end: UpstreamEnd, signal: impl FnOnce(&mut StageContext<'_>)) {
    *self.upstream.0.lock().expect("upstream") = end;
    self.interpreter.with_stage_context(UPSTREAM, signal).expect("the upstream is there");
    self.interpreter.execute(EVENTS);
  }

  fn push(&mut self, chunk: ByteString) {
    self.upstream(UpstreamEnd::Sending, |cx| cx.push(OUT, chunk).expect("the stage has asked"));
  }

  fn signal(&mut self, signal: Signal) {
    match signal {
      | Signal::Chunk => {
        let chunk = ByteString::from_array(&[self.sent + 1, self.sent + CHUNK], 0, usize::from(CHUNK));
        self.sent += CHUNK;
        self.push(chunk);
      },
      | Signal::Completion => self.upstream(UpstreamEnd::Completed, |cx| cx.complete(OUT)),
      | Signal::Failure => {
        self.upstream(UpstreamEnd::Failed, |cx| cx.fail(OUT, StreamError::from_message("upstream failed")));
      },
      | Signal::Stop => {
        *self.upstream.0.lock().expect("upstream") = UpstreamEnd::Stopped;
        self.interpreter.try_abort(StreamError::from_message("the materializer was shut down"));
      },
    }
  }
}

struct Stream {
  stages: Stages,
  reader: InputStream,
  seen: Seen,
}

impl Stream {
  fn start() -> Self {
    let attributes = Attributes::input_buffer(2, 2).expect("a valid buffer");
    let env = MaterializationEnv::empty();
    let (sink, reader) = StreamConverters::as_input_stream_with(TestTime::dilated(READ_TIMEOUT))
      .create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env))
      .expect("the stage");
    let upstream = Upstream::default();
    let mut source = StageLogic::new(Vec::new(), vec![0]);
    source.set_out_handler(0, Box::new(upstream.clone()));
    let connection = Connection::new(Some((UPSTREAM, 0)), Some((SINK, 0)));
    let mut interpreter = GraphInterpreter::new(vec![source, sink], vec![connection]);
    interpreter.init();
    interpreter.execute(EVENTS);
    let mut stream = Self { stages: Stages { interpreter, upstream, sent: 0 }, reader, seen: Seen::default() };
    stream.look_at_the_upstream();
    stream
  }

  /// Reads `len` bytes, while `meanwhile` happens on the side of the stage.
  fn read(&mut self, len: usize, meanwhile: Option<Signal>) {
    let Self { stages, reader, seen } = self;
    let mut array = [0_u8; 8];
    let start = Instant::now();
    let read = match meanwhile {
      | None => reader.read_range(&mut array, BEGIN, len),
      | Some(signal) => thread::scope(|scope| {
        let reading = scope.spawn(|| reader.read_range(&mut array, BEGIN, len));
        thread::sleep(TestTime::dilated(BLOCKED));
        stages.signal(signal);
        reading.join().expect("the read returns")
      }),
    };
    (seen.answer, seen.got) = match read {
      | Ok(Some(got)) => (Answer::Bytes, got),
      | Ok(None) => (Answer::EndOfStream, 0),
      | Err(error) => (Answer::of(&error, start.elapsed()), 0),
    };
    for byte in &array[BEGIN..BEGIN + seen.got] {
      assert_eq!(*byte, seen.last_byte + 1, "the bytes arrive in order");
      seen.last_byte = *byte;
    }
  }

  /// Performs `action`. A broken action does what the rule it breaks is about.
  fn perform(&mut self, action: &str, step: &dyn StepView) {
    (self.seen.answer, self.seen.got) = (Answer::NotAsked, 0);
    match action {
      | "UpstreamSends" | "MutantUpstreamSends" => self.stages.signal(Signal::Chunk),
      | "UpstreamSendsAnEmptyChunk" => self.stages.push(ByteString::empty()),
      | "UpstreamCompletes" => self.stages.signal(Signal::Completion),
      | "UpstreamFails" => self.stages.signal(Signal::Failure),
      | "StreamStops" => self.stages.signal(Signal::Stop),
      | "ReaderReads" | "MutantReaderReads" => self.read(pick(step, "len"), None),
      | "ReaderReadsNothing" => self.read(0, None),
      | "ReaderWaitsFor" | "MutantReaderWaitsFor" => self.read(pick(step, "len"), Some(pick(step, "signal"))),
      | "ReaderMisreads" => self.read(8, None),
      | "ReaderCloses" | "MutantReaderCloses" => self.reader.close(),
      | "StageHearsTheReader" | "MutantStageHearsTheReader" => {
        self.stages.interpreter.run_async_inputs(1, EVENTS);
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.stages.interpreter.execute(EVENTS);
    self.look_at_the_upstream();
  }

  fn look_at_the_upstream(&mut self) {
    let demand = self.stages.interpreter.with_stage_context(UPSTREAM, |cx| cx.is_available_out(OUT));
    self.seen.demand = demand.unwrap_or(false);
    self.seen.upstream = *self.stages.upstream.0.lock().expect("upstream");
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
fn input_stream_matches_quint_spec() {
  for (run, states) in RUNS {
    assert_eq!(replay(run), Ok(states), "{run}");
  }
}

/// Each broken rule must part from the `InputStream` at the step and in the field that it is about.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn input_stream_rejects_each_mutant() {
  for (run, divergence) in MUTANTS {
    assert_eq!(replay(run), Err(divergence.to_owned()), "{run}");
  }
}
