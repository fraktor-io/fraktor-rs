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

//! Replay the converter reader traces through the blocking DSL. The interpreter lets us
//! count real callbacks before dispatching them at the model's stageOnAck steps.

use std::{
  collections::BTreeMap,
  io::{self, Read},
  sync::Barrier,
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
  shape::{InletId, OutletId},
  stage::{CreateContext, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use serde::Deserialize;

use crate::support::TestTime;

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
  reader: InputStream,
  pushed: u8,
  consumed: usize,
  acks: usize,
  result: u8,
  abrupt: Option<io::Error>,
}

fn timeout() -> Duration {
  TestTime::dilated(Duration::from_millis(50))
}

impl Adapter {
  fn new(run: &str) -> Self {
    let attrs = Attributes::input_buffer(2, 2).unwrap();
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(&attrs, &env);
    let sink = match run {
      | "inputStreamReadsChunksTest" => StreamConverters::as_input_stream_with(Duration::MAX),
      | "inputStreamCapacityAfterInitTest"
      | "inputStreamAckWithoutCapacityTest"
      | "inputStreamReadThroughFailureTest" => StreamConverters::as_input_stream_with(timeout()),
      | "inputStreamAbruptStopWakesReaderTest" => {
        StreamConverters::as_input_stream_with(TestTime::dilated(Duration::from_secs(5)))
      },
      | _ => StreamConverters::as_input_stream(),
    };
    let (sink, reader) = sink.create_logic_and_materialized_value(0, &cx).unwrap();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream));
    let interpreter =
      GraphInterpreter::new(vec![upstream, sink], vec![Connection::new(Some((UPSTREAM, 0)), Some((SINK, 0)))]);
    Self { interpreter, reader, pushed: 0, consumed: 0, acks: 0, result: 0, abrupt: None }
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

  fn read(&mut self, length: usize) -> Result<(), String> {
    let mut bytes = [0; CHUNK];
    let before = self.queued();
    let n = if length == 1 {
      bytes[0] = self.reader.read_byte().map_err(|e| e.to_string())?.ok_or("unexpected EOF")?;
      1
    } else {
      self.reader.read(&mut bytes[..length]).map_err(|e| e.to_string())?
    };
    self.acks += self.queued() - before;
    let start = self.consumed % CHUNK;
    let chunk = chunk_bytes(u8::try_from(self.consumed / CHUNK + 1).unwrap());
    if n != length || bytes[..n] != chunk[start..start + length] {
      return Err(format!("expected {:?}, got {n} bytes {bytes:?}", &chunk[start..start + length]));
    }
    self.consumed += n;
    Ok(())
  }

  fn expect_timeout(&mut self, expected: &str) -> Result<(), String> {
    match self.reader.read_byte() {
      | Err(e) if e.to_string() == expected => Ok(()),
      | got => Err(format!("expected {expected}, got {got:?}")),
    }
  }

  fn stop_waiting_reader(&mut self) -> Result<(), String> {
    let ready = Barrier::new(2);
    let reader = &mut self.reader;
    let (error, elapsed) = thread::scope(|scope| {
      let waiting = scope.spawn(|| {
        ready.wait();
        reader.read_byte()
      });
      ready.wait();
      thread::sleep(TestTime::dilated(Duration::from_millis(30)));
      let start = Instant::now();
      self.interpreter.finish();
      (waiting.join().unwrap(), start.elapsed())
    });
    if elapsed >= TestTime::dilated(Duration::from_secs(2)) {
      return Err("reader did not wake on abrupt stop".into());
    }
    self.abrupt = Some(error.err().ok_or("missing abrupt stop error")?);
    Ok(())
  }

  fn marker(&mut self, action: &str) -> Result<(), String> {
    let start = Instant::now();
    let result = match self.abrupt.take() {
      | Some(error) => Err(error),
      | None => self.reader.read_byte(),
    };
    self.result = match result {
      | Ok(None) => 1,
      | Err(e) if e.to_string() == "Timeout on waiting for new data" && start.elapsed() >= timeout() => 3,
      | Err(e) if e.to_string() == "upstream failed" => 2,
      | Err(e)
        if e
          .get_ref()
          .and_then(|e| e.downcast_ref::<StreamError>())
          .is_some_and(|e| e.downcast_ref::<AbruptStageTerminationError>().is_some()) =>
      {
        2
      },
      | got => return Err(format!("{action} unexpected marker {got:?}")),
    };
    Ok(())
  }

  fn apply(&mut self, run: &str, action: &str, std_read: bool) -> Result<(), String> {
    match action {
      | "init" => {
        if run == "inputStreamCapacityAfterInitTest" {
          self.expect_timeout(&format!("Timeout after {:?} waiting for Initialized message from stage", timeout()))?;
        }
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
      | "initDropped" => {
        self.interpreter.finish();
        Ok(())
      },
      | "sinkAbruptStop" => self.stop_waiting_reader(),
      // With data queued, the public read consumes Initialized and data in one call.
      | "readerInit" if self.pushed == 0 && self.abrupt.is_none() => {
        self.expect_timeout("Timeout on waiting for new data")
      },
      | "readerInit" => Ok(()),
      | "readerTakeChunk" | "readerPartialRead" | "bugAckPartialChunk" => self.read(1),
      | "readerFinishChunk" | "bugFinishChunkWithoutAck" => self.read(CHUNK - self.consumed % CHUNK),
      | "readerSeeMarker" | "readerAfterFailure" | "readerInitFailed" => self.marker(action),
      | "readerReadThroughFailure" => {
        let mut bytes = [0; CHUNK + 1];
        let suffix = &chunk_bytes(self.pushed)[self.consumed % CHUNK..];
        self.result = if std_read {
          let n = self.reader.read(&mut bytes[1..]).map_err(|e| e.to_string())?;
          if n != suffix.len() {
            return Err(format!("expected {} copied bytes, got {n}", suffix.len()));
          }
          4
        } else {
          match self.reader.read_range(&mut bytes, 1, CHUNK) {
            | Err(e) if e.to_string() == "upstream failed" => {},
            | result => return Err(format!("expected upstream failure, got {result:?}")),
          }
          2
        };
        if bytes[0] != 0 || bytes[1..=suffix.len()] != *suffix {
          return Err(format!("expected suffix {suffix:?}, got {bytes:?}"));
        }
        Ok(())
      },
      | "stageOnAck" | "stageOnAckWithoutCapacity" | "stageOnAckWhilePulled" => {
        self.interpreter.run_async_inputs(1, EVENTS);
        self.interpreter.execute(EVENTS);
        Ok(())
      },
      | "readerClose" | "bugCloseAcksDetachedChunk" => {
        let before = self.queued();
        self.reader.close();
        let sent = self.queued() - before;
        self.acks += sent.saturating_sub(1);
        self.interpreter.run_async_inputs(sent, EVENTS);
        self.interpreter.execute(EVENTS);
        Ok(())
      },
      | _ => Err(format!("unknown action {action}")),
    }
  }

  fn check(&mut self, st: &State, unreachable: usize, std_read: bool) -> Result<(), String> {
    let pulled = self.interpreter.with_stage_context(SINK, |cx| cx.has_been_pulled(InletId::new(0))).unwrap_or(false);
    let alive = !self.interpreter.is_finished() && !self.interpreter.stage(SINK).is_finalized();
    let result = if std_read { st.reader_result.std_read } else { st.reader_result.range_read };
    for (name, expected, actual) in [
      ("acksSent", st.acks_sent - unreachable, self.acks),
      ("pendingAcks", st.pending_acks - unreachable, self.queued()),
      ("stageAlive", usize::from(st.stage_alive), usize::from(alive)),
      ("pulled", usize::from(st.pulled), usize::from(pulled)),
      ("readerResult", usize::from(result), usize::from(self.result)),
      ("chunksTaken", st.chunks_taken, self.consumed.div_ceil(CHUNK)),
    ] {
      if expected != actual {
        return Err(format!("{name} expected {expected}, got {actual}"));
      }
    }
    Ok(())
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  acks_sent: usize,
  pending_acks: usize,
  stage_alive: bool,
  pulled: bool,
  reader_result: ReaderResult,
  chunks_taken: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReaderResult {
  range_read: u8,
  std_read: u8,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  st: State,
}

fn replay(json: &str, count: usize, std_read: bool) -> Result<(), String> {
  let traces: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).unwrap();
  assert_eq!(traces.len(), count);
  for (run, steps) in traces {
    let mut adapter = Adapter::new(&run);
    let mut stopped_at = None;
    for (step, Step { action, st }) in steps.into_iter().enumerate() {
      // A finalized stage rejects callbacks. Only acknowledgements sent before it stopped arrive.
      let unreachable = st.acks_sent - stopped_at.unwrap_or(st.acks_sent);
      adapter
        .apply(&run, &action, std_read)
        .and_then(|()| adapter.check(&st, unreachable, std_read))
        .map_err(|e| format!("{run} step {step} {action}: {e}"))?;
      if !st.stage_alive {
        stopped_at.get_or_insert(st.acks_sent);
      }
    }
  }
  Ok(())
}

#[test]
fn public_input_stream_replays_reader_runs() {
  let json = include_str!("../../fraktor-stream-kernel/tests/io_stream_converters_input_traces.json");
  replay(json, 10, false).unwrap();
  replay(json, 10, true).unwrap();
}

#[test]
fn public_input_stream_rejects_ack_mutants() {
  for (json, expected) in [
    (
      include_str!(
        "../../fraktor-stream-kernel/tests/io_stream_converters_input_close_acks_detached_chunk_traces.json"
      ),
      "bugCloseAcksDetachedChunkTest step 5 bugCloseAcksDetachedChunk: acksSent expected 1, got 0",
    ),
    (
      include_str!("../../fraktor-stream-kernel/tests/io_stream_converters_input_finish_chunk_without_ack_traces.json"),
      "bugFinishChunkWithoutAckTest step 4 bugFinishChunkWithoutAck: acksSent expected 0, got 1",
    ),
    (
      include_str!("../../fraktor-stream-kernel/tests/io_stream_converters_input_ack_partial_chunk_traces.json"),
      "bugAckPartialChunkTest step 5 bugAckPartialChunk: acksSent expected 1, got 0",
    ),
  ] {
    assert_eq!(replay(json, 1, false).unwrap_err(), expected);
  }
}
