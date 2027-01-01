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

//! Replays `specs/interface/input_stream_sink_contract.qnt` on the stage and the reader of `asInputStream`.
//!
//! The reader of this crate does not block: a read that would run into its timeout is pending.

use std::{
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Wake, Waker},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptStageTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  io::{
    input_stream_sink::{InputStreamAdapter, InputStreamSinkStage},
    IllegalArgumentError,
  },
  operators::SinkStage,
  shape::OutletId,
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::StepView;
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
  seen_bench::{Bench, Replayed},
};

const SPEC: &str = "specs/interface/input_stream_sink_contract.qnt";

/// No step makes the interpreter handle as many events.
const EVENTS: usize = 100;
const UPSTREAM: usize = 0;
const SINK: usize = 1;
const OUT: OutletId = OutletId::new(0);
/// `CHUNK` of the spec.
const CHUNK: u8 = 2;
/// The place of a read in the array, which is longer than each read of the contract.
const BEGIN: usize = 1;

/// The runs of the contract, each with its number of states.
const RUNS: &[(&str, usize)] = &[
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

/// The runs with a broken rule, each with the place where the stage or its reader first differs.
const MUTANTS: &[(&str, &str)] = &[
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

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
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
  fn of(error: &StreamError) -> Self {
    if error.downcast_ref::<AbruptStageTerminationError>().is_some() {
      return Self::StoppedAbruptly;
    }
    if error.downcast_ref::<IllegalArgumentError>().is_some() {
      return Self::InvalidArguments;
    }
    match error.to_string().as_str() {
      | "upstream failed" => Self::UpstreamFailed,
      | "Reactive stream is terminated, no reads are possible" => Self::Closed,
      | other => panic!("the spec has no such answer: {other}"),
    }
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum UpstreamEnd {
  #[default]
  Sending,
  Completed,
  Failed,
  Cancelled,
  Stopped,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  answer: Answer,
  got: usize,
  last_byte: u8,
  demand: bool,
  upstream: UpstreamEnd,
}

/// Remembers that a waiting reader was woken.
#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
  fn wake(self: Arc<Self>) {
    self.0.store(true, Ordering::SeqCst);
  }
}

/// How the stream ended for the upstream.
#[derive(Clone, Default)]
struct Upstream(Arc<Mutex<UpstreamEnd>>);

impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    *self.0.lock().expect("upstream") = UpstreamEnd::Cancelled;
    cx.cancel_stage(cause);
    Ok(())
  }
}

struct Reads {
  interpreter: GraphInterpreter,
  reader: InputStreamAdapter,
  upstream: Upstream,
  sent: u8,
  seen: Seen,
}

impl Reads {
  fn start() -> Self {
    let attributes = Attributes::input_buffer(2, 2).expect("a valid buffer");
    let env = MaterializationEnv::empty();
    let (sink, reader) = InputStreamSinkStage::default()
      .create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env))
      .expect("the stage");
    let upstream = Upstream::default();
    let mut source = StageLogic::new(Vec::new(), vec![0]);
    source.set_out_handler(0, Box::new(upstream.clone()));
    let connection = Connection::new(Some((UPSTREAM, 0)), Some((SINK, 0)));
    let mut interpreter = GraphInterpreter::new(vec![source, sink], vec![connection]);
    interpreter.init();
    let mut reads = Self { interpreter, reader, upstream, sent: 0, seen: Seen::default() };
    reads.settle();
    reads
  }

  fn upstream(&mut self, end: UpstreamEnd, signal: impl FnOnce(&mut StageContext<'_>)) {
    *self.upstream.0.lock().expect("upstream") = end;
    self.interpreter.with_stage_context(UPSTREAM, signal).expect("the upstream is there");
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

  fn push(&mut self, chunk: ByteString) {
    self.upstream(UpstreamEnd::Sending, |cx| cx.push(OUT, chunk).expect("the stage has asked"));
  }

  fn read(&mut self, len: usize, waker: &Waker) {
    let mut array = [0_u8; 8];
    let read = self.reader.poll_read(&mut Context::from_waker(waker), &mut array, BEGIN, len);
    (self.seen.answer, self.seen.got) = match read {
      | Poll::Pending => (Answer::TimedOut, 0),
      | Poll::Ready(Ok(Some(got))) => (Answer::Bytes, got),
      | Poll::Ready(Ok(None)) => (Answer::EndOfStream, 0),
      | Poll::Ready(Err(error)) => (Answer::of(&error), 0),
    };
    for byte in &array[BEGIN..BEGIN + self.seen.got] {
      assert_eq!(*byte, self.seen.last_byte + 1, "the bytes arrive in order");
      self.seen.last_byte = *byte;
    }
  }

  /// A read finds nothing, and asks again when `signal` has woken it.
  fn wait_for(&mut self, len: usize, signal: Signal) {
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    self.read(len, &waker);
    assert_eq!(self.seen.answer, Answer::TimedOut, "the read waits");
    self.signal(signal);
    self.interpreter.execute(EVENTS);
    if woken.0.load(Ordering::SeqCst) {
      self.read(len, &waker);
    }
  }

  fn settle(&mut self) {
    self.interpreter.execute(EVENTS);
    let demand = self.interpreter.with_stage_context(UPSTREAM, |cx| cx.is_available_out(OUT));
    self.seen.demand = demand.unwrap_or(false);
    self.seen.upstream = *self.upstream.0.lock().expect("upstream");
  }
}

impl Bench for Reads {
  type Seen = Seen;

  fn apply(&mut self, action: &str, step: &dyn StepView) {
    (self.seen.answer, self.seen.got) = (Answer::NotAsked, 0);
    match action {
      | "UpstreamSends" | "MutantUpstreamSends" => self.signal(Signal::Chunk),
      | "UpstreamSendsAnEmptyChunk" => self.push(ByteString::empty()),
      | "UpstreamCompletes" => self.signal(Signal::Completion),
      | "UpstreamFails" => self.signal(Signal::Failure),
      | "StreamStops" => self.signal(Signal::Stop),
      | "ReaderReads" | "MutantReaderReads" => self.read(pick(step, "len"), Waker::noop()),
      | "ReaderReadsNothing" => self.read(0, Waker::noop()),
      | "ReaderWaitsFor" | "MutantReaderWaitsFor" => self.wait_for(pick(step, "len"), pick(step, "signal")),
      | "ReaderMisreads" => self.read(8, Waker::noop()),
      | "ReaderCloses" | "MutantReaderCloses" => self.reader.close(),
      | "StageHearsTheReader" | "MutantStageHearsTheReader" => {
        self.interpreter.run_async_inputs(1, EVENTS);
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.settle();
  }

  fn seen(&self) -> Seen {
    self.seen
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn input_stream_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || Replayed(Reads::start()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn input_stream_sink_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, || Replayed(Reads::start()));
}
