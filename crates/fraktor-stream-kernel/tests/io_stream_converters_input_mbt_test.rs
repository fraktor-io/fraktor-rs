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

//! SCN-SSC-001 and SCN-SSC-002 of io_stream_converters.qnt, replayed against the real
//! `InputStreamSinkStage` and its `InputStreamAdapter`.
//!
//! Each step drives the real stage or reader and compares what Rust observes with the model:
//! acknowledgements the stage receives (`acksSent`, `pendingAcks`), the chunks the reader takes,
//! finishes or drops, the stage's pull, its liveness and the reader's result. An acknowledgement
//! sent after the stage stopped never reaches it (the stage's callback rejects it, as Pekko's
//! `AsyncCallback` drops it), so the replay takes those out of the model's counts.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptStageTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  io::input_stream_sink::{InputStreamAdapter, InputStreamSinkStage},
  operators::SinkStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use serde::Deserialize;

const CHUNK: usize = 4;
const EVENTS: usize = 100;
const UPSTREAM: usize = 0;
const SINK: usize = 1;

fn chunk_bytes(id: u8) -> [u8; CHUNK] {
  [id, 0x55, 0xaa, !id]
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Adapter {
  interpreter: GraphInterpreter,
  reader: InputStreamAdapter,
  pushed: u8,
  acks_sent: usize,
  chunks_taken: usize,
  chunks_dropped: usize,
  remaining: usize,
  reader_result: u8,
}

impl Adapter {
  fn new() -> Self {
    let attrs = Attributes::input_buffer(2, 2).unwrap();
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(&attrs, &env);
    let (sink, reader) = InputStreamSinkStage::default().create_logic_and_materialized_value(0, &cx).unwrap();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream));
    let interpreter =
      GraphInterpreter::new(vec![upstream, sink], vec![Connection::new(Some((UPSTREAM, 0)), Some((SINK, 0)))]);
    Self {
      interpreter,
      reader,
      pushed: 0,
      acks_sent: 0,
      chunks_taken: 0,
      chunks_dropped: 0,
      remaining: 0,
      reader_result: 0,
    }
  }

  fn queued(&self) -> usize {
    self.interpreter.async_inputs().len()
  }

  fn upstream(&mut self, signal: impl FnOnce(&mut StageContext<'_>) -> Result<(), String>) -> Result<(), String> {
    let result =
      self.interpreter.with_stage_context(UPSTREAM, signal).unwrap_or_else(|| Err("upstream stopped".into()));
    self.interpreter.execute(EVENTS);
    result
  }

  fn read(&mut self, length: usize) {
    let before = self.queued();
    let mut array = [0_u8; CHUNK];
    let poll = self.reader.poll_read(&mut Context::from_waker(Waker::noop()), &mut array, 0, length);
    self.acks_sent += self.queued().saturating_sub(before);
    match poll {
      | Poll::Ready(Ok(Some(read))) => self.consume(&array[..read]),
      | Poll::Ready(Ok(None)) => self.reader_result = 1,
      | Poll::Ready(Err(_)) => self.reader_result = 2,
      | Poll::Pending => {},
    }
  }

  fn read_through_failure(&mut self, progress: bool) -> Result<(), String> {
    let mut array = [0_u8; CHUNK];
    let before = self.queued();
    let mut cx = Context::from_waker(Waker::noop());
    let poll = if progress {
      self.reader.poll_read_with_progress(&mut cx, &mut array, 0, CHUNK)
    } else {
      self.reader.poll_read(&mut cx, &mut array, 0, CHUNK).map_err(|error| (0, error))
    };
    self.acks_sent += self.queued().saturating_sub(before);
    match poll {
      | Poll::Ready(Err((n, error))) if error.to_string() == "upstream failed" => {
        if progress && n != self.remaining {
          return Err(format!("expected {} copied bytes, got {n}", self.remaining));
        }
        assert_eq!(&array[..self.remaining], &chunk_bytes(self.pushed)[CHUNK - self.remaining..]);
        self.reader_result = 2;
        self.chunks_dropped += 1;
        self.remaining = 0;
        Ok(())
      },
      | result => Err(format!("expected upstream failure after the chunk suffix, got {result:?}")),
    }
  }

  fn consume(&mut self, mut bytes: &[u8]) {
    while !bytes.is_empty() {
      if self.remaining == 0 {
        self.chunks_taken += 1;
        self.remaining = CHUNK;
      }
      let take = bytes.len().min(self.remaining);
      let expected = u8::try_from(self.chunks_taken).unwrap();
      let start = CHUNK - self.remaining;
      assert_eq!(&bytes[..take], &chunk_bytes(expected)[start..start + take], "chunk {expected}");
      self.remaining -= take;
      bytes = &bytes[take..];
    }
  }

  fn close(&mut self) {
    let before = self.queued();
    let stage_running = !self.interpreter.stage(SINK).is_finalized();
    self.reader.close();
    let sent = self.queued().saturating_sub(before);
    self.acks_sent += sent.saturating_sub(usize::from(stage_running));
    if self.remaining > 0 {
      self.chunks_dropped += 1;
      self.remaining = 0;
    }
    self.interpreter.run_async_inputs(sent, EVENTS);
    self.interpreter.execute(EVENTS);
  }

  fn apply(&mut self, action: &str, progress: bool) -> Result<(), String> {
    match action {
      | "init" => {
        self.interpreter.init();
        self.interpreter.execute(EVENTS);
        Ok(())
      },
      | "sinkOnPush" => {
        self.pushed += 1;
        let bytes = chunk_bytes(self.pushed);
        let chunk = ByteString::from_array(&bytes, 0, 2).concat(&ByteString::from_array(&bytes, 2, 2));
        self.upstream(|cx| cx.push(OutletId::new(0), chunk).map_err(|error| format!("{error:?}")))
      },
      | "sinkUpstreamFinish" => self.upstream(|cx| {
        cx.complete(OutletId::new(0));
        Ok(())
      }),
      | "sinkUpstreamFails" => self.upstream(|cx| {
        cx.fail(OutletId::new(0), StreamError::from_message("upstream failed"));
        Ok(())
      }),
      | "initDropped" | "sinkAbruptStop" => {
        self.interpreter.finish();
        Ok(())
      },
      | "readerInitFailed" => match self.reader.poll_initialized(&mut Context::from_waker(Waker::noop())) {
        | Poll::Ready(Err(error)) if error.downcast_ref::<AbruptStageTerminationError>().is_some() => {
          self.reader_result = 2;
          Ok(())
        },
        | result => Err(format!("expected abrupt stage termination, got {result:?}")),
      },
      | "readerReadThroughFailure" => self.read_through_failure(progress),
      | "readerInit" => {
        match self.reader.poll_initialized(&mut Context::from_waker(Waker::noop())) {
          | Poll::Ready(Err(_)) => self.reader_result = 2,
          | Poll::Ready(Ok(())) | Poll::Pending => {},
        }
        Ok(())
      },
      | "readerTakeChunk" | "readerPartialRead" | "bugAckPartialChunk" => {
        self.read(1);
        Ok(())
      },
      | "readerFinishChunk" | "bugFinishChunkWithoutAck" => {
        self.read(if self.remaining == 0 { CHUNK } else { self.remaining });
        Ok(())
      },
      | "readerSeeMarker" | "readerAfterFailure" => {
        self.reader_result = 0;
        self.read(CHUNK);
        Ok(())
      },
      | "stageOnAck" | "stageOnAckWithoutCapacity" | "stageOnAckWhilePulled" => {
        self.interpreter.run_async_inputs(1, EVENTS);
        self.interpreter.execute(EVENTS);
        Ok(())
      },
      | "readerClose" | "bugCloseAcksDetachedChunk" => {
        self.close();
        Ok(())
      },
      | _ => panic!("unknown action {action}"),
    }
  }

  fn observe(&mut self) -> State {
    State {
      acks_sent: self.acks_sent,
      pending_acks: self.queued(),
      chunks_taken: self.chunks_taken,
      chunks_dropped: self.chunks_dropped,
      detached: self.remaining > 0,
      pulled: self.interpreter.with_stage_context(SINK, |cx| cx.has_been_pulled(InletId::new(0))).unwrap_or(false),
      init_pending: !self.reader.is_initialized(),
      stage_alive: !self.interpreter.is_finished() && !self.interpreter.stage(SINK).is_finalized(),
      reader_result: ReaderResult { kernel: self.reader_result },
    }
  }
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
struct ReaderResult {
  kernel: u8,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
struct State {
  acks_sent: usize,
  pending_acks: usize,
  chunks_taken: usize,
  chunks_dropped: usize,
  detached: bool,
  pulled: bool,
  init_pending: bool,
  stage_alive: bool,
  reader_result: ReaderResult,
}

impl State {
  fn fields(&self) -> [(&'static str, String); 9] {
    [
      ("acksSent", self.acks_sent.to_string()),
      ("pendingAcks", self.pending_acks.to_string()),
      ("chunksTaken", self.chunks_taken.to_string()),
      ("chunksDropped", self.chunks_dropped.to_string()),
      ("detached", self.detached.to_string()),
      ("pulled", self.pulled.to_string()),
      ("initPending", self.init_pending.to_string()),
      ("stageAlive", self.stage_alive.to_string()),
      ("readerResult", self.reader_result.kernel.to_string()),
    ]
  }
}

#[derive(Deserialize)]
struct Step {
  action: String,
  st: State,
}

#[derive(Debug)]
struct Divergence {
  run: String,
  step: usize,
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

fn replay(json: &str, count: usize) -> Result<(), Divergence> {
  replay_path(json, count, false)
}

fn replay_path(json: &str, count: usize, progress: bool) -> Result<(), Divergence> {
  let traces: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  assert_eq!(traces.len(), count);
  for (run, steps) in traces {
    assert!(steps.len() > 1);
    let mut adapter = Adapter::new();
    let mut previous = State { stage_alive: true, ..State::default() };
    let mut unreachable_acks = 0;
    for (step, Step { action, st }) in steps.into_iter().enumerate() {
      if !previous.stage_alive {
        unreachable_acks += st.acks_sent - previous.acks_sent;
      }
      previous = st.clone();
      let expected =
        State { acks_sent: st.acks_sent - unreachable_acks, pending_acks: st.pending_acks - unreachable_acks, ..st };
      if let Err(failure) = adapter.apply(&action, progress) {
        return Err(Divergence { run, step, action, field: "action", expected: "accepted".into(), actual: failure });
      }
      let actual = adapter.observe();
      let mismatch = expected.fields().into_iter().zip(actual.fields()).find(|(want, got)| want.1 != got.1);
      if let Some(((field, expected), (_, actual))) = mismatch {
        return Err(Divergence { run, step, action, field, expected, actual });
      }
    }
  }
  Ok(())
}

#[test]
fn input_stream_adapter_replays_reader_runs() {
  let json = include_str!("io_stream_converters_input_traces.json");
  replay(json, 10).unwrap();
  replay_path(json, 10, true).unwrap();
}

#[test]
fn input_stream_adapter_rejects_premature_and_missing_acknowledgements() {
  let close = replay(include_str!("io_stream_converters_input_close_acks_detached_chunk_traces.json"), 1).unwrap_err();
  assert_eq!(
    (close.run.as_str(), close.step, close.action.as_str()),
    ("bugCloseAcksDetachedChunkTest", 5, "bugCloseAcksDetachedChunk")
  );
  assert_eq!((close.field, close.expected.as_str(), close.actual.as_str()), ("acksSent", "1", "0"));

  let finish = replay(include_str!("io_stream_converters_input_finish_chunk_without_ack_traces.json"), 1).unwrap_err();
  assert_eq!(
    (finish.run.as_str(), finish.step, finish.action.as_str()),
    ("bugFinishChunkWithoutAckTest", 4, "bugFinishChunkWithoutAck")
  );
  assert_eq!((finish.field, finish.expected.as_str(), finish.actual.as_str()), ("acksSent", "0", "1"));

  let partial = replay(include_str!("io_stream_converters_input_ack_partial_chunk_traces.json"), 1).unwrap_err();
  assert_eq!(
    (partial.run.as_str(), partial.step, partial.action.as_str()),
    ("bugAckPartialChunkTest", 5, "bugAckPartialChunk")
  );
  assert_eq!((partial.field, partial.expected.as_str(), partial.actual.as_str()), ("acksSent", "1", "0"));
}
