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

//! Replays `specs/interface/output_stream_sink_contract.qnt` on the stage of `fromOutputStream`.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  io::{IoOperationIncompleteError, IoResultFuture, OutputStreamSinkStage},
  operators::SinkStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_port::{BlockingByteSinkPort, IoErrorKind, PortIoError};
use fraktor_testkit_itf::replay::StepView;
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
  seen_bench::{Bench, Replayed},
};

const SPEC: &str = "specs/interface/output_stream_sink_contract.qnt";

/// No step makes the interpreter handle as many events.
const EVENTS: usize = 100;
const UPSTREAM: usize = 0;
const SINK: usize = 1;

/// The runs of the contract, each with its number of states.
const RUNS: &[(&str, usize)] = &[
  ("writesEveryChunkTest", 6),
  ("autoFlushFollowsEveryWriteTest", 4),
  ("failedUpstreamClosesTheStreamTest", 4),
  ("failedOpeningClosesNothingTest", 2),
  ("failedWriteClosesTheStreamTest", 3),
  ("failedCloseIsTheOutcomeTest", 4),
  ("failedUpstreamComesBeforeTheFailedCloseTest", 3),
  ("failedFlushLeavesTheStreamOpenTest", 4),
  ("failedAutoFlushDoesNotCountTheBytesTest", 3),
  ("completionClosesTheStreamTest", 3),
  ("stopIsASuccessTest", 4),
];

/// The runs with a broken rule, each with the place where the stage first differs.
const MUTANTS: &[(&str, &str)] = &[
  ("mutantClosesTwiceTest", "step 3 MutantStreamStops.closes: expected 2, got 1"),
  (
    "mutantStopHidesTheFailureTest",
    r#"step 2 MutantUpstreamFails.outcome: expected {"tag":"Succeeded"}, got {"tag":"UpstreamFailed"}"#,
  ),
  ("mutantLeavesTheStreamOpenTest", "step 2 MutantUpstreamCompletes.closes: expected 0, got 1"),
];

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Fault {
  #[default]
  #[serde(rename = "NoFault")]
  None,
  #[serde(rename = "WriteFault")]
  Write,
  #[serde(rename = "FlushFault")]
  Flush,
  #[serde(rename = "CloseFault")]
  Close,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum IoEnd {
  #[default]
  NoOutcome,
  Succeeded,
  OpeningFailed,
  WriteFailed,
  FlushFailed,
  CloseFailed,
  UpstreamFailed,
}

impl IoEnd {
  /// The outcome that the `IOResult` tells, and its number of bytes.
  fn of(result: &IoResultFuture) -> (Self, u64) {
    match result.value() {
      | None => (Self::NoOutcome, 0),
      | Some(Ok(io)) => {
        assert!(io.was_successful(), "{io:?}");
        (Self::Succeeded, io.count())
      },
      | Some(Err(error)) => {
        let incomplete = error.downcast_ref::<IoOperationIncompleteError>().expect("the number of bytes");
        let outcome = match incomplete.cause().to_string().as_str() {
          | "opening failed" => Self::OpeningFailed,
          | "write failed" => Self::WriteFailed,
          | "flush failed" => Self::FlushFailed,
          | "close failed" => Self::CloseFailed,
          | "upstream failed" => Self::UpstreamFailed,
          | cause => panic!("the spec has no such outcome: {cause}"),
        };
        (outcome, incomplete.count())
      },
    }
  }
}

/// The calls that the `OutputStream` has got.
#[derive(Clone, Copy, Default)]
struct Calls {
  written: usize,
  flushes: usize,
  closes: usize,
}

struct Writer {
  fault: Fault,
  calls: Arc<Mutex<Calls>>,
}

impl Writer {
  fn answer(&self, fault: Fault, text: &str) -> Result<(), PortIoError> {
    if self.fault == fault {
      Err(PortIoError::new(IoErrorKind::Other, text))
    } else {
      Ok(())
    }
  }
}

impl BlockingByteSinkPort for Writer {
  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    self.answer(Fault::Write, "write failed")?;
    self.calls.lock().expect("calls").written += bytes.len();
    Ok(())
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    self.calls.lock().expect("calls").flushes += 1;
    self.answer(Fault::Flush, "flush failed")
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    self.calls.lock().expect("calls").closes += 1;
    self.answer(Fault::Close, "close failed")
  }
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  outcome: IoEnd,
  count: u64,
  written: usize,
  flushes: usize,
  closes: usize,
  demand: bool,
}

/// The stream, once it has started.
#[derive(Default)]
struct Writes {
  stream: Option<(GraphInterpreter, IoResultFuture)>,
  calls: Arc<Mutex<Calls>>,
  /// The stage waits for a chunk.
  demand: bool,
}

impl Writes {
  fn start(&mut self, auto_flush: bool, open: impl Fn() -> Result<Writer, StreamError> + Send + Sync + 'static) {
    let sink = OutputStreamSinkStage::new(move || Ok(Box::new(open()?) as Box<dyn BlockingByteSinkPort>), auto_flush);
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (sink, result) =
      sink.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("the stage");
    let mut upstream = StageLogic::new(Vec::new(), vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream));
    let connection = Connection::new(Some((UPSTREAM, 0)), Some((SINK, 0)));
    let mut interpreter = GraphInterpreter::new(vec![upstream, sink], vec![connection]);
    interpreter.init();
    self.stream = Some((interpreter, result));
  }

  fn interpreter(&mut self) -> &mut GraphInterpreter {
    &mut self.stream.as_mut().expect("the stream has started").0
  }

  fn upstream(&mut self, signal: impl FnOnce(&mut StageContext<'_>)) {
    self.interpreter().with_stage_context(UPSTREAM, signal).expect("the upstream is there");
  }
}

impl Bench for Writes {
  type Seen = Seen;

  fn apply(&mut self, action: &str, step: &dyn StepView) {
    match action {
      | "StreamStarts" => {
        let (fault, calls) = (pick(step, "fault"), self.calls.clone());
        self.start(pick(step, "autoFlush"), move || Ok(Writer { fault, calls: calls.clone() }));
      },
      | "StreamStartsWithoutOutput" => self.start(false, || Err(StreamError::from_message("opening failed"))),
      | "UpstreamSends" => self.upstream(|cx| {
        cx.push(OutletId::new(0), ByteString::from_array(&[1], 0, 1)).expect("the stage has asked");
      }),
      | "UpstreamCompletes" | "MutantUpstreamCompletes" => self.upstream(|cx| cx.complete(OutletId::new(0))),
      | "UpstreamFails" | "MutantUpstreamFails" => {
        self.upstream(|cx| cx.fail(OutletId::new(0), StreamError::from_message("upstream failed")));
      },
      | "StreamStops" | "MutantStreamStops" => {
        self.interpreter().try_abort(StreamError::from_message("the materializer was shut down"));
      },
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.interpreter().execute(EVENTS);
    let asked = self.interpreter().with_stage_context(SINK, |cx| cx.has_been_pulled(InletId::new(0)));
    self.demand = asked.unwrap_or(false);
  }

  fn seen(&self) -> Seen {
    let Calls { written, flushes, closes } = *self.calls.lock().expect("calls");
    let (outcome, count) = self.stream.as_ref().map(|(_, result)| IoEnd::of(result)).unwrap_or_default();
    Seen { outcome, count, written, flushes, closes, demand: self.demand }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn output_stream_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, || Replayed(Writes::default()));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn output_stream_sink_rejects_the_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, || Replayed(Writes::default()));
}
