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

//! 1:1 MBT replay of the Quint run traces of `crates/stream/kernel/specs/interface/io_file_contract.qnt`
//! (`io_file_traces.json`, written by `scripts/quint_run_fixtures.py stream_io_file`) on
//! `FileSourceStage` and `FileSinkStage` over in-memory file ports (#1900).
//!
//! | Quint | Rust |
//! |---|---|
//! | `sinkOpen` / `sinkOpenFails` | `FileChannelOpenerPort::open_write` succeeds / fails in `preStart` |
//! | `sinkPush` + `sinkWrite` / `sinkWriteFails` | an element pushed and written / the write fails |
//! | `sinkUpstreamFinish` / `sinkUpstreamFails` / `sinkAbruptStop` | upstream completes / fails / the island stops |
//! | `srcOpen` / `srcOpenFails` | `open_read` succeeds / fails |
//! | `srcReadAhead` / `srcReadEof` / `srcReadFails` | `read_at` returns a full chunk / a short or empty read / fails |
//! | `srcBeginEmit` / `srcFinishEmit` / `srcReentrantPull` | chunks queued / the last pushed / a pull served from the queue |
//! | `srcPullAtEof` / `srcCancel` / `srcCancelWithFailure` | the pull at end of file / normal / failing cancel |
//! | `sinkMat`, `srcMat` | the `IoResultFuture` |
//! | `sinkCloses`, `srcCloses` | `FileChannelPort::close` calls |

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_domain::file_io::{ChunkRead, DispatcherSelection};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptStageTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  io::{FileSinkStage, FileSourceStage, IoOperationIncompleteError, IoResultFuture},
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_port::file::{FileChannelOpenerPort, FileChannelPort, FileWriteOptions};
use fraktor_stream_port::{IoErrorKind, PortIoError};
use serde::Deserialize;

const LIMIT: usize = 10_000;
const CHUNK: usize = 4;
const MAX_READ_AHEAD: u32 = 2;
const FILE_CHUNKS: usize = 3;

#[derive(Default)]
struct FakeFile {
  data: Vec<u8>,
  reads: usize,
  written: Vec<u8>,
  closes: usize,
  fail_open: bool,
  fail_read_at: Option<usize>,
  fail_write_at: Option<usize>,
  writes: usize,
}

type Shared = Arc<Mutex<FakeFile>>;

struct FakeChannel(Shared);

impl FileChannelPort for FakeChannel {
  fn read_at(&mut self, buffer: &mut [u8], position: u64) -> Result<usize, PortIoError> {
    let mut file = self.0.lock().unwrap();
    file.reads += 1;
    if file.fail_read_at == Some(file.reads) {
      return Err(PortIoError::new(IoErrorKind::Other, "read failed"));
    }
    let start = (position as usize).min(file.data.len());
    let n = buffer.len().min(file.data.len() - start);
    buffer[..n].copy_from_slice(&file.data[start..start + n]);
    Ok(n)
  }

  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    let mut file = self.0.lock().unwrap();
    file.writes += 1;
    if file.fail_write_at == Some(file.writes) {
      return Err(PortIoError::new(IoErrorKind::Other, "write failed"));
    }
    file.written.extend_from_slice(bytes);
    Ok(())
  }

  fn force(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    self.0.lock().unwrap().closes += 1;
    Ok(())
  }
}

struct FakeOpener(Shared);

impl FileChannelOpenerPort for FakeOpener {
  fn open_read(&self, _path: &str) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    if self.0.lock().unwrap().fail_open {
      return Err(PortIoError::new(IoErrorKind::NotFound, "no such file"));
    }
    Ok(Box::new(FakeChannel(self.0.clone())))
  }

  fn open_write(
    &self,
    path: &str,
    _options: FileWriteOptions,
    _start_position: u64,
  ) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    self.open_read(path)
  }
}

fn fake(file: FakeFile) -> (Shared, Arc<dyn FileChannelOpenerPort>) {
  let shared = Arc::new(Mutex::new(file));
  let opener: Arc<dyn FileChannelOpenerPort> = Arc::new(FakeOpener(shared.clone()));
  (shared, opener)
}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[derive(Default)]
struct Received {
  chunks: Vec<ByteString>,
  completed: bool,
}

struct Collector(Arc<Mutex<Received>>);

impl InHandler for Collector {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk = cx.grab::<ByteString>(InletId::new(0))?;
    self.0.lock().unwrap().chunks.push(chunk);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }
}

struct SourceRun {
  interpreter: GraphInterpreter,
  received: Arc<Mutex<Received>>,
  result: IoResultFuture,
}

impl SourceRun {
  fn new(stage: FileSourceStage, read_ahead: u32) -> Self {
    let received = Arc::new(Mutex::new(Received::default()));
    let attributes = Attributes::input_buffer(read_ahead, read_ahead).unwrap();
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(&attributes, &env);
    let (source, result) = stage.create_logic_and_materialized_value(0, &cx).expect("file source logic");
    let mut collector = StageLogic::new(vec![0], vec![]);
    collector.set_in_handler(0, Box::new(Collector(received.clone())));
    let mut interpreter =
      GraphInterpreter::new(vec![source, collector], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interpreter.init();
    interpreter.execute(LIMIT);
    Self { interpreter, received, result }
  }

  fn pull(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(1, |cx| {
      if !cx.has_been_pulled(InletId::new(0)) && !cx.is_closed_in(InletId::new(0)) {
        cx.pull(InletId::new(0)).expect("pull");
      }
    });
    self.interpreter.execute(LIMIT);
    self
  }

  fn cancel(&mut self, cause: Option<StreamError>) -> &mut Self {
    self.interpreter.with_stage_context(1, |cx| cx.cancel(InletId::new(0), cause));
    self.interpreter.execute(LIMIT);
    self
  }

  fn delivered(&self) -> usize {
    self.received.lock().unwrap().chunks.len()
  }

  fn completed(&self) -> bool {
    self.received.lock().unwrap().completed
  }
}

struct SinkRun {
  interpreter: GraphInterpreter,
  result: IoResultFuture,
}

impl SinkRun {
  fn new(stage: FileSinkStage) -> Self {
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Silent));
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let cx = CreateContext::new(&attrs, &env);
    let (sink, result) = stage.create_logic_and_materialized_value(0, &cx).expect("file sink logic");
    let mut interpreter =
      GraphInterpreter::new(vec![upstream, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interpreter.init();
    interpreter.execute(LIMIT);
    Self { interpreter, result }
  }

  fn push(&mut self, byte: u8) -> &mut Self {
    self
      .interpreter
      .with_stage_context(0, |cx| cx.push(OutletId::new(0), ByteString::from_array(&[byte], 0, 1)).expect("demand"));
    self.interpreter.execute(LIMIT);
    self
  }

  fn finish(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(LIMIT);
    self
  }

  fn fail(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(0, |cx| cx.fail(OutletId::new(0), StreamError::from_message("upstream")));
    self.interpreter.execute(LIMIT);
    self
  }
}

fn sink_stage(opener: Arc<dyn FileChannelOpenerPort>) -> FileSinkStage {
  FileSinkStage::new(opener, "f", FileWriteOptions::overwrite(), 0)
}

fn source_stage(opener: Arc<dyn FileChannelOpenerPort>) -> FileSourceStage {
  FileSourceStage::new(opener, "f", CHUNK, 0).expect("a positive chunk size")
}

fn incomplete_count(result: &IoResultFuture) -> Option<u64> {
  let error = result.value()?.err()?;
  error.downcast_ref::<IoOperationIncompleteError>().map(IoOperationIncompleteError::count)
}

fn file_of(len: usize) -> FakeFile {
  FakeFile { data: (0..len as u8).collect(), ..FakeFile::default() }
}

#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct FileState {
  sink_written: usize,
  sink_mat: u8,
  sink_reported_bytes: u64,
  sink_abrupt: bool,
  sink_closes: usize,
  src_buffered: usize,
  src_in_flight: usize,
  src_position: usize,
  src_eof: bool,
  src_delivered: usize,
  src_mat: u8,
  src_completed: bool,
  src_closes: usize,
}

#[derive(Deserialize, PartialEq, Eq)]
struct TraceRow {
  action: String,
  st: FileState,
}

type Traces = BTreeMap<String, Vec<TraceRow>>;

#[derive(Debug, PartialEq, Eq)]
enum Difference {
  SinkMaterialization { actual: u8, expected: u8 },
  SourceCompletion { actual: bool, expected: bool },
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step: usize,
  difference: Difference,
}

fn traces(json: &str) -> Traces {
  serde_json::from_str(json).expect("decode the io_file traces")
}

// 0 = pending, 1 = success, 2 = failure, as `sinkMat` and `srcMat` in `io_file.qnt`.
fn mat_code(result: &IoResultFuture) -> u8 {
  match result.value() {
    | None => 0,
    | Some(Ok(io)) if io.was_successful() => 1,
    | Some(_) => 2,
  }
}

// The bytes an IOResult reports, whether it is a successful or failed result or the failure.
fn source_count(result: &IoResultFuture) -> Option<u64> {
  match result.value()? {
    | Ok(io) => Some(io.count()),
    | Err(error) => error.downcast_ref::<IoOperationIncompleteError>().map(IoOperationIncompleteError::count),
  }
}

/// Applies each Quint action of one run to the real stages and checks the projection of the state
/// after it: written bytes, closes and the IOResult of the sink; delivered chunks, completion,
/// closes, the read position and the IOResult of the source.
///
/// The source reads ahead only when pulled, so `srcBeginEmit` pulls once: the stage reads the
/// chunks the model holds and pushes the first, which the model counts at `srcFinishEmit`. The
/// delivered chunks are therefore checked against the window from the model's delivered chunks to
/// those plus the chunks it holds.
fn replay(run: &str, rows: &[TraceRow]) -> Result<(), Divergence> {
  let fails_mid_read = rows.iter().any(|row| row.action == "srcReadFails");
  let read_ahead = rows.iter().map(|row| row.st.src_buffered).max().unwrap_or(1).max(1) + usize::from(fails_mid_read);
  let mut held_before = 0;
  let mut sink: Option<(Shared, SinkRun)> = None;
  let mut source: Option<(Shared, SourceRun)> = None;
  for (index, row) in rows.iter().enumerate() {
    let at = format!("{run} step {index} ({})", row.action);
    match row.action.as_str() {
      | "init" | "idle" | "sinkPush" | "srcReadEof" | "srcReentrantPull" => {},
      | "srcBeginEmit" => {
        source.as_mut().expect("source opened").1.pull();
      },
      | "sinkOpen" | "sinkOpenFails" => {
        let (file, opener) = fake(FakeFile { fail_open: row.action == "sinkOpenFails", ..FakeFile::default() });
        sink = Some((file, SinkRun::new(sink_stage(opener))));
      },
      | "sinkWrite" | "sinkWriteFails" => {
        let (file, run) = sink.as_mut().expect("sink opened");
        if row.action == "sinkWriteFails" {
          let next = file.lock().unwrap().writes + 1;
          file.lock().unwrap().fail_write_at = Some(next);
        }
        run.push(1);
      },
      | "sinkUpstreamFinish" => {
        sink.as_mut().expect("sink opened").1.finish();
      },
      | "sinkUpstreamFails" => {
        sink.as_mut().expect("sink opened").1.fail();
      },
      | "sinkAbruptStop" => sink.as_mut().expect("sink opened").1.interpreter.finish(),
      | "srcOpen" | "srcOpenFails" => {
        let (file, opener) = fake(FakeFile { fail_open: row.action == "srcOpenFails", ..FakeFile::default() });
        source = Some((file, SourceRun::new(source_stage(opener), read_ahead as u32)));
      },
      | "srcReadAhead" => {
        let (file, _) = source.as_ref().expect("source opened");
        let mut file = file.lock().unwrap();
        let next = file.data.len() as u8;
        file.data.extend((0..CHUNK as u8).map(|byte| next.wrapping_add(byte)));
      },
      | "srcFinishEmit" | "srcPullAtEof" => {
        let (_, run) = source.as_mut().expect("source opened");
        if row.action == "srcPullAtEof" {
          run.pull();
        }
        for _ in 0..FILE_CHUNKS {
          if run.delivered() >= row.st.src_delivered {
            break;
          }
          run.pull();
        }
      },
      | "srcCancel" => {
        source.as_mut().expect("source opened").1.cancel(None);
      },
      | "srcCancelWithFailure" => {
        source.as_mut().expect("source opened").1.cancel(Some(StreamError::from_message("downstream failed")));
      },
      | "srcReadFails" => {
        // The model read `srcPosition` chunks before this read fails; the stage reads the missing
        // ones in the same pull and then meets the failure.
        let (file, run) = source.as_mut().expect("source opened");
        let reads = file.lock().unwrap().reads;
        let missing = row.st.src_position.saturating_sub(reads);
        file.lock().unwrap().fail_read_at = Some(reads + missing + 1);
        run.pull();
      },
      | other => panic!("{at}: unexpected Quint action {other}"),
    }
    if let Some((file, run)) = &sink {
      let file = file.lock().unwrap();
      assert_eq!(file.written.len(), row.st.sink_written, "{at}: sinkWritten");
      assert_eq!(file.closes, row.st.sink_closes, "{at}: sinkCloses");
      let actual = mat_code(&run.result);
      let expected = row.st.sink_mat;
      if actual != expected {
        return Err(Divergence { step: index, difference: Difference::SinkMaterialization { actual, expected } });
      }
      if row.st.sink_mat == 1 {
        assert_eq!(run.result.value().unwrap().unwrap().count(), row.st.sink_reported_bytes, "{at}: reported bytes");
      }
      if row.st.sink_mat == 2 && row.st.sink_abrupt {
        let error = run.result.value().unwrap().unwrap_err();
        assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{at}: abrupt termination");
      }
      if row.st.sink_mat == 2 && !row.st.sink_abrupt {
        assert_eq!(incomplete_count(&run.result), Some(row.st.sink_reported_bytes), "{at}: reported bytes");
      }
    }
    if let Some((file, run)) = &source {
      let st = &row.st;
      let completed = run.completed();
      // A stage that read to the end completes, closes and succeeds when the last chunk is pushed,
      // which may be a step before the model's `srcFinishEmit`.
      let completed_early = completed && !st.src_completed;
      let (closes, mat) = if completed_early { (1, 1) } else { (st.src_closes, st.src_mat) };
      assert_eq!(file.lock().unwrap().closes, closes, "{at}: srcCloses");
      assert_eq!(mat_code(&run.result), mat, "{at}: srcMat");
      if st.src_mat != 0 {
        assert_eq!(source_count(&run.result), Some((st.src_position * CHUNK) as u64), "{at}: srcPosition bytes");
      }
      let held_now = st.src_in_flight + st.src_buffered;
      let held = if st.src_mat != 0 && !st.src_completed { held_now.max(held_before) } else { held_now };
      let delivered = run.delivered();
      assert!(delivered >= st.src_delivered, "{at}: delivered {delivered} < {}", st.src_delivered);
      assert!(delivered <= st.src_delivered + held, "{at}: delivered {delivered} beyond {} + {held}", st.src_delivered);
      if st.src_completed {
        assert_eq!(delivered, st.src_delivered, "{at}: srcDelivered at completion");
      } else if completed {
        assert!(
          st.src_eof && delivered == st.src_delivered + held_now,
          "{at}: completed before the model read to the end"
        );
      }
      if (st.src_completed || index + 1 == rows.len()) && completed != st.src_completed {
        let difference = Difference::SourceCompletion { actual: completed, expected: st.src_completed };
        return Err(Divergence { step: index, difference });
      }
      held_before = held_now;
    }
  }
  Ok(())
}

#[test]
fn io_file_runs_replay_on_interpreter() {
  let runs = traces(include_str!("io_file_traces.json"));
  assert_eq!(runs.len(), 10);
  for (run, rows) in &runs {
    if let Err(divergence) = replay(run, rows) {
      panic!("{run} ({}): {divergence:?}", rows[divergence.step].action);
    }
  }
  assert!(ChunkRead::new(2, 4).is_end_of_file());
  assert!(ChunkRead::new(-1, 4).is_end_of_file());
  assert!(!ChunkRead::new(4, 4).is_end_of_file());
  assert_eq!(DispatcherSelection::select(false), DispatcherSelection::BlockingIo);
  assert_eq!(DispatcherSelection::select(true), DispatcherSelection::Attribute);
}

fn assert_rejects_mutant(
  original: &Traces,
  json: &str,
  action: &str,
  difference: impl Fn(&FileState, &FileState) -> Difference,
) {
  let mutant = traces(json);
  assert_eq!(mutant.len(), 1);
  for (run, rows) in &mutant {
    let model = &original[run];
    assert_eq!(model.len(), rows.len(), "{run}: trace length");
    let step = model
      .iter()
      .zip(rows)
      .position(|(original, mutant)| original != mutant)
      .expect("the mutant model diverges from the original");
    assert_eq!((model[step].action.as_str(), rows[step].action.as_str()), (action, action), "{run}");

    let divergence = replay(run, rows).expect_err("the stage follows the mutant model");
    assert_eq!(divergence.step, step, "{run}: first divergent step");
    assert_eq!(divergence.difference, difference(&model[step].st, &rows[step].st), "{run}: materialized outcome");
  }
}

#[test]
fn io_file_rejects_negative_controls() {
  let original = traces(include_str!("io_file_traces.json"));
  assert_rejects_mutant(
    &original,
    include_str!("io_file_sink_finish_fails_traces.json"),
    "sinkUpstreamFinish",
    |model, mutant| Difference::SinkMaterialization { actual: model.sink_mat, expected: mutant.sink_mat },
  );
  assert_rejects_mutant(
    &original,
    include_str!("io_file_source_never_completes_traces.json"),
    "srcFinishEmit",
    |model, mutant| Difference::SourceCompletion { actual: model.src_completed, expected: mutant.src_completed },
  );
}

#[test]
fn io_file_stages_release_their_ports() {
  // The opener and the channels are moved into `preStart`, `postStop` and the handlers; dropping a
  // stopped island releases every clone, after a normal stop and after an abrupt one.
  let (file, opener) = fake(FakeFile::default());
  let mut run = SinkRun::new(sink_stage(opener));
  run.push(1).finish();
  drop(run);
  assert_eq!(Arc::strong_count(&file), 1, "sink after completion");

  let (file, opener) = fake(FakeFile::default());
  let mut run = SinkRun::new(sink_stage(opener));
  run.push(1);
  run.interpreter.finish();
  drop(run);
  assert_eq!(Arc::strong_count(&file), 1, "sink after abrupt stop");

  let (file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source_stage(opener), MAX_READ_AHEAD);
  run.pull().cancel(None);
  drop(run);
  assert_eq!(Arc::strong_count(&file), 1, "source after cancel");

  let (file, opener) = fake(file_of(FILE_CHUNKS * CHUNK));
  let mut run = SourceRun::new(source_stage(opener), MAX_READ_AHEAD);
  run.pull();
  run.interpreter.finish();
  drop(run);
  assert_eq!(Arc::strong_count(&file), 1, "source after abrupt stop");
}
