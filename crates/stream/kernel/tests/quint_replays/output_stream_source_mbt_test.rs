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

//! Replays `specs/interface/output_stream_source_contract.qnt` on the stage and the writer of
//! `asOutputStream`.

use std::{
  future::Future,
  mem,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Wake, Waker},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  io::output_stream_source::{OutputStreamAdapter, OutputStreamSourceStage},
  operators::SourceStage,
  shape::InletId,
  stage::{callback::AsyncFeedback, CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/output_stream_source_contract.qnt";

/// No step makes the interpreter handle as many events.
const EVENTS: usize = 1_000;
const MAX_BUFFER: u32 = 2;
const RECEIVER: usize = 1;
const IN: InletId = InletId::new(0);

const RUNS: &[(&str, usize)] = &[
  ("readsBytesTest", 6),
  ("closeDrainsTheBufferTest", 9),
  ("closeOvertakesNoChunkTest", 9),
  ("fullBufferHoldsTheWriterTest", 10),
  ("chunkPushedAtOnceFreesTheWriterTest", 10),
  ("writeBehindACloseThatDrainsTest", 9),
  ("writeAfterCompletionFailsTest", 7),
  ("writeAfterCancellationFailsTest", 7),
  ("cancellationLeavesTheWriterWaitingTest", 7),
  ("stopLeavesTheWriterWaitingTest", 7),
  ("writeToAFullBufferAfterTheEndTimesOutTest", 10),
  ("writerThatGaveUpTakesNoPermitTest", 10),
  ("stopDuringTheDrainTest", 7),
  ("stopFailsACloseOnItsWayTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugCloseTruncates",
    run: "closeDrainsTheBufferTest",
    edits: &[
      ("if (s.queued == 0) ended(taken, Completed) else taken", "ended(taken, Completed)"),
      // The stage has ended then, and the run cannot go on.
      (
        "state.seen.closeCall == CloseDone and invariant)\n    .then(receiverAsks).expect(state.seen.receiver == \
         Receiving and invariant)\n    .then(receiverAsks).expect(state.seen.received == 2 and state.seen.receiver == \
         Completed and invariant)",
        "invariant)",
      ),
    ],
    violates: ("closeDoesNotTruncate", "stageTakesClose"),
    diverges: r#"closeDrainsTheBufferTest step 6 StageTakesClose.receiver: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugKeepsThePermit",
    run: "fullBufferHoldsTheWriterTest",
    edits: &[
      ("permits: s.permits + 1, asked: false,", "permits: s.permits, asked: false,"),
      // The writer waits for ever then, and no third chunk is on its way.
      ("    .then(stageTakesChunk).then(receiverAsks).then(receiverAsks)\n", ""),
    ],
    violates: ("permitsAreConserved", "receiverAsks"),
    diverges: "fullBufferHoldsTheWriterTest step 6 ReceiverAsks.waiting: expected true, got false",
  },
  Mutant {
    name: "BugStrandsTheWriter",
    run: "chunkPushedAtOnceFreesTheWriterTest",
    edits: &[
      (
        "    if (s.seen.waiting and released.permits > 0) withChunkSent({ ...released, seen: { ...released.seen, waiting: \
         false } })\n    else released\n",
        "    released\n",
      ),
      // The writer waits for ever then, and no third chunk is on its way.
      ("    .then(stageTakesChunk).then(stageTakesChunk).then(receiverAsks).then(receiverAsks)\n", ""),
    ],
    violates: ("writerWaitsOnlyForAPermit", "receiverAsks"),
    diverges: "chunkPushedAtOnceFreesTheWriterTest step 5 StageTakesChunk.waiting: expected true, got false",
  },
  Mutant {
    name: "BugFreesThePermitOfABufferedChunk",
    run: "fullBufferHoldsTheWriterTest",
    edits: &[("else { ...taken, queued: s.queued + 1 }", "else { ...taken, permits: s.permits + 1, queued: s.queued + 1 }")],
    violates: ("permitsAreConserved", "stageTakesChunk"),
    diverges: "fullBufferHoldsTheWriterTest step 5 WriterWrites.waiting: expected false, got true",
  },
  Mutant {
    name: "BugAcceptsAChunkOnItsWay",
    run: "readsBytesTest",
    edits: &[
      (
        "    else withChunkSent(counted)\n",
        "    else withChunkSent({ ...counted, seen: { ...s.seen, accepted: s.seen.accepted + 1 } })\n",
      ),
      ("    val taken = { ...s, seen: { ...s.seen, accepted: s.seen.accepted + 1 } }\n", "    val taken = s\n"),
    ],
    violates: ("acceptedChunksArriveInOrder", "writerWrites"),
    diverges: "readsBytesTest step 1 WriterWrites.accepted: expected 1, got 0",
  },
  // The defect of #3843, twice: the end of the stage answers a writer that has no permit.
  Mutant {
    name: "BugCancellationFreesTheWriter",
    run: "cancellationLeavesTheWriterWaitingTest",
    edits: &[
      (
        "refused: s.seen.refused + s.sent + s.sentAfterClose,\n",
        "refused: s.seen.refused + s.sent + s.sentAfterClose + (if (s.seen.waiting) 1 else 0),\n      waiting: \
         false,\n",
      ),
      // The writer waits no longer then, and cannot give up.
      (
        "    .expect(state.seen.accepted == 1 and state.seen.refused == 1 and state.seen.waiting and invariant)\n    \
         .then(writerTimesOut)\n",
        "",
      ),
    ],
    violates: ("permitsAreConserved", "receiverLeaves"),
    diverges: "cancellationLeavesTheWriterWaitingTest step 5 ReceiverLeaves.refused: expected 2, got 1",
  },
  Mutant {
    name: "BugTheEndNeedsNoPermit",
    run: "writeToAFullBufferAfterTheEndTimesOutTest",
    edits: &[
      (
        "    if (s.permits == 0) { ...counted, seen: { ...s.seen, waiting: true } }\n",
        "    if (s.over) { ...counted, seen: { ...s.seen, refused: s.seen.refused + 1 } }\n    else if (s.permits == 0) { \
         ...counted, seen: { ...s.seen, waiting: true } }\n",
      ),
      (
        "    .then(writerTimesOut).then(writerWrites).then(writerTimesOut)\n    .expect(state.seen.refused == 0 and \
         state.seen.timedOut == 2 and invariant)",
        "",
      ),
    ],
    violates: ("permitsAreConserved", "writerWrites"),
    diverges: "writeToAFullBufferAfterTheEndTimesOutTest step 6 WriterWrites.refused: expected 1, got 0",
  },
  Mutant {
    name: "BugDropsAChunkBehindClose",
    run: "writeBehindACloseThatDrainsTest",
    edits: &[
      ("    if (s.asked) pushed(taken) else", "    if (s.closing) taken else if (s.asked) pushed(taken) else"),
      // The stage has ended one chunk earlier then.
      (
        "    .expect(state.seen.receiver == Receiving and invariant)\n    .then(receiverAsks).expect(state.seen.received \
         == 2 and state.seen.receiver == Completed and invariant)",
        "",
      ),
    ],
    violates: ("acceptedChunksArriveInOrder", "stageTakesChunk"),
    diverges: r#"writeBehindACloseThatDrainsTest step 7 ReceiverAsks.receiver: expected {"tag":"Completed"}, got {"tag":"Receiving"}"#,
  },
  Mutant {
    name: "BugForgetsAChunkOnItsWay",
    run: "stopFailsACloseOnItsWayTest",
    edits: &[("refused: s.seen.refused + s.sent + s.sentAfterClose,", "refused: s.seen.refused,")],
    violates: ("everyWriteIsAnswered", "stageStops"),
    diverges: "stopFailsACloseOnItsWayTest step 3 StageStops.refused: expected 0, got 1",
  },
  Mutant {
    name: "BugLeavesTheCloserWaiting",
    run: "stopFailsACloseOnItsWayTest",
    edits: &[("closeCall: if (s.seen.closeCall == CloseSent) CloseFailed else s.seen.closeCall", "closeCall: s.seen.closeCall")],
    violates: ("closeIsAnswered", "receiverLeaves"),
    diverges: r#"stopFailsACloseOnItsWayTest step 3 StageStops.closeCall: expected {"tag":"CloseSent"}, got {"tag":"CloseFailed"}"#,
  },
];

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum CloseCall {
  #[default]
  NotClosed,
  CloseSent,
  CloseDone,
  CloseFailed,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum ReceiverEnd {
  #[default]
  Receiving,
  Left,
  Completed,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  accepted: usize,
  refused: usize,
  timed_out: usize,
  waiting: bool,
  close_call: CloseCall,
  received: usize,
  last_received: usize,
  receiver: ReceiverEnd,
}

/// Remembers that a waiting writer was woken.
#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
  fn wake(self: Arc<Self>) {
    self.0.store(true, Ordering::SeqCst);
  }
}

/// What the receiver has got: the number of each chunk, and how the stream ended.
#[derive(Clone, Default)]
struct Receiver(Arc<Mutex<(Vec<usize>, ReceiverEnd)>>);

impl InHandler for Receiver {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk: ByteString = cx.grab(IN)?;
    let number = chunk.iterator().map(usize::from).sum();
    self.0.lock().expect("receiver").0.push(number);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("receiver").1 = ReceiverEnd::Completed;
    Ok(())
  }
}

struct Bench {
  interpreter: GraphInterpreter,
  writer: OutputStreamAdapter,
  receiver: Receiver,
  woken: Arc<Woken>,
  waker: Waker,
  /// The number of the chunk that is sent next.
  number: u8,
  waiting: bool,
  accepted: usize,
  refused: usize,
  timed_out: usize,
  sent: Vec<AsyncFeedback>,
  closing: Option<AsyncFeedback>,
  close_call: CloseCall,
}

impl Bench {
  fn start() -> Self {
    let attributes = Attributes::input_buffer(MAX_BUFFER, MAX_BUFFER).expect("a valid buffer");
    let env = MaterializationEnv::empty();
    let (source, writer) = OutputStreamSourceStage::new()
      .create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env))
      .expect("the stage");
    let receiver = Receiver::default();
    let mut sink = StageLogic::new(vec![0], Vec::new());
    sink.set_in_handler(0, Box::new(receiver.clone()));
    let mut interpreter =
      GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((RECEIVER, 0)))]);
    interpreter.init();
    interpreter.execute(EVENTS);
    let woken = Arc::new(Woken::default());
    Self {
      interpreter,
      writer,
      receiver,
      waker: Waker::from(woken.clone()),
      woken,
      number: 1,
      waiting: false,
      accepted: 0,
      refused: 0,
      timed_out: 0,
      sent: Vec::new(),
      closing: None,
      close_call: CloseCall::NotClosed,
    }
  }

  fn write(&mut self) {
    let chunk = ByteString::from_array(&[self.number], 0, 1);
    let sent = self.writer.poll_send(&mut Context::from_waker(&self.waker), &chunk);
    self.waiting = sent.is_pending();
    match sent {
      | Poll::Pending => {},
      | Poll::Ready(feedback) => {
        self.number += 1;
        self.sent.push(feedback);
      },
    }
  }

  /// The write timeout has passed: the writer asks once more, as the blocking `OutputStream` does, and gives up.
  fn give_up(&mut self) {
    self.write();
    if mem::take(&mut self.waiting) {
      self.timed_out += 1;
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "WriterWrites" => self.write(),
      | "WriterTimesOut" => self.give_up(),
      | "WriterCloses" => {
        self.closing = Some(self.writer.close());
        self.close_call = CloseCall::CloseSent;
      },
      | "StageTakesChunk" | "StageTakesClose" => {
        assert_eq!(self.interpreter.run_async_inputs(1, EVENTS), 1, "{action}");
      },
      | "ReceiverAsks" => {
        let asked = self.interpreter.with_stage_context(RECEIVER, |cx| cx.pull(IN));
        asked.expect("the receiver is there").expect("the receiver may ask");
      },
      | "ReceiverLeaves" => {
        self.receiver.0.lock().expect("receiver").1 = ReceiverEnd::Left;
        self.interpreter.with_stage_context(RECEIVER, |cx| cx.cancel(IN, None)).expect("the receiver is there");
      },
      | "StageStops" => self.interpreter.try_abort(StreamError::from_message("the materializer was shut down")),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.interpreter.execute(EVENTS);
    // A writer that waits writes again only when it is woken.
    if self.waiting && self.woken.0.swap(false, Ordering::SeqCst) {
      self.write();
    }
    self.hear_answers();
  }

  fn hear_answers(&mut self) {
    let mut cx = Context::from_waker(Waker::noop());
    for mut feedback in mem::take(&mut self.sent) {
      match Pin::new(&mut feedback).poll(&mut cx) {
        | Poll::Pending => self.sent.push(feedback),
        | Poll::Ready(Ok(())) => self.accepted += 1,
        | Poll::Ready(Err(_)) => self.refused += 1,
      }
    }
    if let Some(mut feedback) = self.closing.take() {
      match Pin::new(&mut feedback).poll(&mut cx) {
        | Poll::Pending => self.closing = Some(feedback),
        | Poll::Ready(Ok(())) => self.close_call = CloseCall::CloseDone,
        | Poll::Ready(Err(_)) => self.close_call = CloseCall::CloseFailed,
      }
    }
  }

  fn seen(&self) -> Seen {
    let (numbers, end) = &*self.receiver.0.lock().expect("receiver");
    Seen {
      accepted: self.accepted,
      refused: self.refused,
      timed_out: self.timed_out,
      waiting: self.waiting,
      close_call: self.close_call,
      received: numbers.len(),
      last_received: numbers.last().copied().unwrap_or(0),
      receiver: *end,
    }
  }
}

struct Writes(Bench);

impl Writes {
  fn new() -> Self {
    Self(Bench::start())
  }
}

impl ReplayDriver for Writes {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    // The bench is new for each run, so the first step finds it as `Begin` leaves it.
    if step.action_taken() != "Begin" {
      self.0.apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.seen())
  }
}

impl Driver for Writes {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Writes> for Seen {
  fn from_driver(driver: &Writes) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn output_stream_source_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Writes::new);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn output_stream_source_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Writes::new);
}
