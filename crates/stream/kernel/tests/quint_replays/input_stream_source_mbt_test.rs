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

//! Replays `specs/interface/input_stream_source_contract.qnt` on the stage of `fromInputStream`.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptStageTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  io::{InputStreamSourceStage, IoOperationIncompleteError, IoResultFuture},
  operators::SourceStage,
  shape::InletId,
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};
use fraktor_stream_port::{BlockingByteSourcePort, IoErrorKind, PortIoError};
use fraktor_testkit_itf::replay::StepView;
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
  seen_bench::{Bench, Replayed},
};

const SPEC: &str = "specs/interface/input_stream_source_contract.qnt";

/// No step makes the interpreter handle as many events.
const EVENTS: usize = 100;
/// Longer than each read of the contract.
const CHUNK_SIZE: usize = 8;
const RECEIVER: usize = 1;
const IN: InletId = InletId::new(0);

/// The runs of the contract, each with its number of states.
const RUNS: &[(&str, usize)] = &[
  ("readsToTheEndTest", 5),
  ("failedCloseIsTheOutcomeTest", 4),
  ("failedOpeningClosesNothingTest", 2),
  ("failedReadClosesTheStreamTest", 4),
  ("failedCloseComesBeforeTheFailedReadTest", 3),
  ("receiverThatLeavesGetsTheCountTest", 4),
  ("failedCloseAfterTheReceiverLeftTest", 3),
  ("failedReceiverIsTheOutcomeTest", 4),
  ("stopClosesTheStreamTest", 4),
  ("stopHidesTheFailedCloseTest", 3),
];

/// The runs with a broken rule, each with the place where the stage first differs.
const MUTANTS: &[(&str, &str)] = &[
  ("mutantClosesTwiceTest", "step 3 MutantStreamStops.closes: expected 2, got 1"),
  ("mutantLeavesTheStreamOpenTest", "step 2 MutantReceiverLeaves.closes: expected 0, got 1"),
  (
    "mutantHidesTheFailedCloseTest",
    r#"step 2 MutantReceiverAsksAtTheEnd.outcome: expected {"tag":"Succeeded"}, got {"tag":"CloseFailed"}"#,
  ),
];

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum IoEnd {
  #[default]
  NoOutcome,
  Succeeded,
  OpeningFailed,
  ReadFailed,
  CloseFailed,
  DownstreamFailed,
  StoppedAbruptly,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum ReceiverEnd {
  #[default]
  Receiving,
  Completed,
  Failed,
  Left,
}

#[derive(Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  outcome: IoEnd,
  count: u64,
  closes: usize,
  received: u64,
  receiver: ReceiverEnd,
}

/// What the next read does.
#[derive(Clone, Copy, Default)]
enum NextRead {
  #[default]
  End,
  Bytes(usize),
  Failure,
}

#[derive(Default)]
struct Input {
  next: NextRead,
  close_fails: bool,
  closes: usize,
}

struct Reader(Arc<Mutex<Input>>);

impl BlockingByteSourcePort for Reader {
  fn read(&mut self, _buffer: &mut [u8]) -> Result<usize, PortIoError> {
    match self.0.lock().expect("input").next {
      | NextRead::End => Ok(0),
      | NextRead::Bytes(len) => Ok(len),
      | NextRead::Failure => Err(PortIoError::new(IoErrorKind::Other, "read failed")),
    }
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    let mut input = self.0.lock().expect("input");
    input.closes += 1;
    if input.close_fails {
      Err(PortIoError::new(IoErrorKind::Other, "close failed"))
    } else {
      Ok(())
    }
  }
}

/// The number of bytes that the receiver has got, and how the stream ended for it.
#[derive(Clone, Default)]
struct Receiver(Arc<Mutex<(u64, ReceiverEnd)>>);

impl InHandler for Receiver {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk: ByteString = cx.grab(IN)?;
    self.0.lock().expect("receiver").0 += chunk.len() as u64;
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("receiver").1 = ReceiverEnd::Completed;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("receiver").1 = ReceiverEnd::Failed;
    Ok(())
  }
}

/// The stream, once it has started.
#[derive(Default)]
struct Reads {
  stream: Option<(GraphInterpreter, IoResultFuture)>,
  input: Arc<Mutex<Input>>,
  receiver: Receiver,
}

impl Reads {
  fn start(&mut self, open: impl Fn() -> Result<Reader, StreamError> + Send + Sync + 'static) {
    let source =
      InputStreamSourceStage::new(move || Ok(Box::new(open()?) as Box<dyn BlockingByteSourcePort>), CHUNK_SIZE)
        .expect("a positive chunk size");
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (source, result) =
      source.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("the stage");
    let mut receiver = StageLogic::new(vec![0], Vec::new());
    receiver.set_in_handler(0, Box::new(self.receiver.clone()));
    let connection = Connection::new(Some((0, 0)), Some((RECEIVER, 0)));
    let mut interpreter = GraphInterpreter::new(vec![source, receiver], vec![connection]);
    interpreter.init();
    self.stream = Some((interpreter, result));
  }

  fn interpreter(&mut self) -> &mut GraphInterpreter {
    &mut self.stream.as_mut().expect("the stream has started").0
  }

  fn ask(&mut self, next: NextRead) {
    self.input.lock().expect("input").next = next;
    let asked = self.interpreter().with_stage_context(RECEIVER, |cx| cx.pull(IN));
    asked.expect("the receiver is there").expect("the receiver may ask");
  }

  fn leave(&mut self, cause: Option<StreamError>) {
    self.receiver.0.lock().expect("receiver").1 = ReceiverEnd::Left;
    self.interpreter().with_stage_context(RECEIVER, |cx| cx.cancel(IN, cause)).expect("the receiver is there");
  }

  /// The outcome that the `IOResult` tells, and its number of bytes.
  fn outcome(&self) -> (IoEnd, u64) {
    match self.stream.as_ref().and_then(|(_, result)| result.value()) {
      | None => (IoEnd::NoOutcome, 0),
      | Some(Ok(io)) => {
        assert!(io.was_successful(), "{io:?}");
        (IoEnd::Succeeded, io.count())
      },
      | Some(Err(error)) if error.downcast_ref::<AbruptStageTerminationError>().is_some() => {
        (IoEnd::StoppedAbruptly, 0)
      },
      | Some(Err(error)) => {
        let incomplete = error.downcast_ref::<IoOperationIncompleteError>().expect("the number of bytes");
        let outcome = match incomplete.cause().to_string().as_str() {
          | "opening failed" => IoEnd::OpeningFailed,
          | "read failed" => IoEnd::ReadFailed,
          | "close failed" => IoEnd::CloseFailed,
          | "downstream failed" => IoEnd::DownstreamFailed,
          | cause => panic!("the spec has no such outcome: {cause}"),
        };
        (outcome, incomplete.count())
      },
    }
  }
}

impl Bench for Reads {
  type Seen = Seen;

  fn apply(&mut self, action: &str, step: &dyn StepView) {
    match action {
      | "StreamStarts" => {
        self.input.lock().expect("input").close_fails = pick(step, "closeFails");
        let input = self.input.clone();
        self.start(move || Ok(Reader(input.clone())));
      },
      | "StreamStartsWithoutInput" => self.start(|| Err(StreamError::from_message("opening failed"))),
      | "ReceiverAsks" => self.ask(NextRead::Bytes(pick(step, "len"))),
      | "ReceiverAsksAtTheEnd" | "MutantReceiverAsksAtTheEnd" => self.ask(NextRead::End),
      | "ReceiverAsksAndTheReadFails" => self.ask(NextRead::Failure),
      | "ReceiverLeaves" | "MutantReceiverLeaves" => self.leave(None),
      | "ReceiverFails" => self.leave(Some(StreamError::from_message("downstream failed"))),
      | "StreamStops" | "MutantStreamStops" => {
        self.interpreter().try_abort(StreamError::from_message("the materializer was shut down"));
      },
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.interpreter().execute(EVENTS);
  }

  fn seen(&self) -> Seen {
    let (outcome, count) = self.outcome();
    let (received, receiver) = *self.receiver.0.lock().expect("receiver");
    Seen { outcome, count, closes: self.input.lock().expect("input").closes, received, receiver }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn input_stream_source_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || Replayed(Reads::default()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn input_stream_source_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, || Replayed(Reads::default()));
}
