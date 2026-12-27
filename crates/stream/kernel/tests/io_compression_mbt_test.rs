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

//! MBT replay of `io_compression.qnt`, `io_inflate.qnt` and `io_zstd_decompression.qnt` on the
//! real stages under one `GraphInterpreter`, with scripted codec ports.
//!
//! `enc*` actions drive `CompressorStage` over a scripted compressor, `dec*` and `selectDeflate`
//! drive `ByteStringParserStage` with `InflateDecoderStep` over a scripted inflater, and `z*`
//! actions drive `ZstdDecompressorStage` over a scripted zstd context; `encSetupFails` runs the
//! real `ZstdCompressor` setup over a context that refuses the digested dictionary. After every
//! step the replay checks the stage's terminal state, its output, and the calls it made to the
//! port (compress after finish, closes and ends) against the model.

extern crate fraktor_actor;

use std::{
  any::Any,
  collections::{BTreeMap, VecDeque},
  error::Error,
  fmt::Debug,
  mem::take,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::kernel::compression::zstd::stages::{ZstdCompressor, ZstdDecompressorStage};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  compression::{
    zstd::{ZstdCompressionSettings, ZstdDecompressionSettings, ZstdDictionary, ZstdError},
    Compressor, CompressorStage, DeflateCompressor, InflateDecoderStep, ZipError,
  },
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  io::ByteStringParserStage,
  operators::FlowStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_kernel_domain::compression::{
  CompressedOutput, Crc32, DictionaryShape, GzipFlags, GzipHeaderDecision, GzipTrailerDecision, ZstdFinishDecision,
  ZstdParameterBounds,
};
use fraktor_stream_port::zstd::progress::{ZstdCompressProgress, ZstdDecompressProgress};
use fraktor_stream_port::zstd::{
  ZstdCodecFactoryPort, ZstdCompressContextPort, ZstdDecompressContextPort, ZstdDictCompressPort, ZstdEndDirective,
};
use fraktor_stream_port::{
  DeflateCodecFactoryPort, DeflateFlush, DeflaterPort, InflateProgress, InflaterPort, IoErrorKind, PortIoError,
};
use serde::Deserialize;

const LIMIT: usize = 10_000;
const CHUNK: usize = 4;

#[derive(Default)]
struct Observed {
  emitted: usize,
  emitted_bytes: usize,
  completed: bool,
  failure: Option<StreamError>,
}

type Shared = Arc<Mutex<Observed>>;

struct ManualUpstream;

impl OutHandler for ManualUpstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Collector {
  observed: Shared,
  auto_demand: bool,
}

impl InHandler for Collector {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let bytes = cx.grab::<ByteString>(InletId::new(0))?;
    {
      let mut observed = self.observed.lock().unwrap();
      observed.emitted += 1;
      observed.emitted_bytes += bytes.len();
    }
    if self.auto_demand {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.observed.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.observed.lock().unwrap().failure = Some(error);
    Ok(())
  }
}

/// `manual upstream -> stage -> collector` on one interpreter.
struct Pipeline {
  interpreter: GraphInterpreter,
  observed: Shared,
}

impl Pipeline {
  fn new(operator: StageLogic, auto_demand: bool) -> Self {
    let observed = Shared::default();
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(ManualUpstream));
    let mut collector = StageLogic::new(vec![1], vec![]);
    collector.set_in_handler(0, Box::new(Collector { observed: observed.clone(), auto_demand }));
    let mut interpreter = GraphInterpreter::new(
      vec![upstream, operator, collector],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    interpreter.execute(LIMIT);
    let mut pipeline = Self { interpreter, observed };
    pipeline.request();
    pipeline
  }

  fn request(&mut self) {
    self.interpreter.with_stage_context(2, |cx| {
      if !cx.has_been_pulled(InletId::new(0)) && !cx.is_closed_in(InletId::new(0)) {
        cx.pull(InletId::new(0)).expect("collector pull");
      }
    });
    self.interpreter.execute(LIMIT);
  }

  fn upstream_pulled(&mut self) -> bool {
    self.interpreter.with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0))).unwrap_or(false)
  }

  fn send(&mut self, bytes: &[u8]) {
    if !self.upstream_pulled() {
      self.request();
    }
    assert!(self.upstream_pulled(), "the stage pulls before an element is sent");
    let element = ByteString::from_array(bytes, 0, bytes.len());
    self.interpreter.with_stage_context(0, |cx| cx.push(OutletId::new(0), element).expect("demand"));
    self.interpreter.execute(LIMIT);
  }

  fn complete(&mut self) {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(LIMIT);
  }

  fn complete_with_output_demand(&mut self) {
    let bytes_before = self.emitted_bytes();
    self.request();
    let available = self.interpreter.with_stage_context(1, |cx| cx.is_available_out(OutletId::new(0)));
    assert_eq!(available, Some(true), "the decoder's outlet has demand");
    assert_eq!(self.emitted_bytes(), bytes_before, "the buffered output must still be pending at finish");
    self.complete();
  }

  fn cancel(&mut self) {
    self.interpreter.with_stage_context(2, |cx| cx.cancel(InletId::new(0), None));
    self.interpreter.execute(LIMIT);
  }

  fn completed(&self) -> bool {
    self.observed.lock().unwrap().completed
  }

  fn failed(&self) -> bool {
    self.observed.lock().unwrap().failure.is_some()
  }

  fn emitted(&self) -> usize {
    self.observed.lock().unwrap().emitted
  }

  fn emitted_bytes(&self) -> usize {
    self.observed.lock().unwrap().emitted_bytes
  }

  fn failure_is<E: Error + 'static>(&self, message: &str) -> bool {
    let observed = self.observed.lock().unwrap();
    observed.failure.as_ref().and_then(|error| error.downcast_ref::<E>()).is_some_and(|e| e.to_string() == message)
  }
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "camelCase")]
struct CompressionState {
  enc_chunks: usize,
  final_emitted: bool,
  enc_completed: bool,
  enc_failed: bool,
  enc_stopped: bool,
  ctx_closes: usize,
  dict_closes: usize,
  compress_after_finish: bool,
  enc_last_answer: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InflateState {
  dec_output: usize,
  member_output: usize,
  dec_completed: bool,
  dec_failed: bool,
  header_rejected: bool,
  trailer_verdict: usize,
  dec_inflater_ends: usize,
  dec_stopped: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ZstdState {
  z_completed: bool,
  z_failed: bool,
  z_truncated: bool,
  z_ctx_closes: usize,
  z_produced_bytes: usize,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum TraceState {
  Compression(CompressionState),
  Inflate(InflateState),
  Zstd(ZstdState),
}

impl TraceState {
  fn compression(&self) -> &CompressionState {
    match self {
      | Self::Compression(state) => state,
      | _ => panic!("expected a compression state"),
    }
  }

  fn inflate(&self) -> &InflateState {
    match self {
      | Self::Inflate(state) => state,
      | _ => panic!("expected an inflate state"),
    }
  }
}

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  st: TraceState,
}

type Traces = BTreeMap<String, Vec<TraceRow>>;

fn traces(json: &str) -> Traces {
  serde_json::from_str(json).expect("decode the io_compression traces")
}

#[derive(Default)]
struct PortLog {
  compress_calls: usize,
  finished: bool,
  compress_after_finish: bool,
  closes: usize,
  dict_closes: usize,
  next_empty: bool,
  panic_on_push: bool,
  panic_on_finish: bool,
  inflater_ends: usize,
  deflate_output: Vec<u8>,
  zstd_steps: VecDeque<(bool, bool, bool)>,
  zstd_calls: usize,
  fail_dict_load: bool,
}

type Log = Arc<Mutex<PortLog>>;

/// A compressor that answers each element with one byte, or nothing when the trace's next push
/// is `encPushEmpty`, and a final block of one byte.
struct ScriptedCompressor(Log);

impl ScriptedCompressor {
  fn element(&self) -> ByteString {
    let panic_on_push = self.0.lock().unwrap().panic_on_push;
    assert!(!panic_on_push, "codec panics during compression");
    let mut log = self.0.lock().unwrap();
    log.compress_calls += 1;
    log.compress_after_finish |= log.finished;
    if log.next_empty {
      ByteString::empty()
    } else {
      ByteString::from_string("c")
    }
  }
}

impl Compressor for ScriptedCompressor {
  fn compress(&mut self, _input: &ByteString) -> Result<ByteString, StreamError> {
    Ok(self.element())
  }

  fn flush(&mut self) -> Result<ByteString, StreamError> {
    Ok(ByteString::empty())
  }

  fn finish(&mut self) -> Result<ByteString, StreamError> {
    let panic_on_finish = self.0.lock().unwrap().panic_on_finish;
    assert!(!panic_on_finish, "codec panics during finish");
    self.0.lock().unwrap().finished = true;
    Ok(ByteString::from_string("f"))
  }

  fn compress_and_flush(&mut self, _input: &ByteString) -> Result<ByteString, StreamError> {
    Ok(self.element())
  }

  fn compress_and_finish(&mut self, _input: &ByteString) -> Result<ByteString, StreamError> {
    Ok(self.element())
  }

  fn close(&mut self) {
    self.0.lock().unwrap().closes += 1;
  }
}

#[test]
fn compressor_closes_exactly_once_when_a_codec_callback_panics() {
  for panic_on_push in [true, false] {
    let log = Arc::new(Mutex::new(PortLog { panic_on_push, panic_on_finish: !panic_on_push, ..PortLog::default() }));
    let compressor_log = log.clone();
    let stage = CompressorStage::new(move || Ok(Box::new(ScriptedCompressor(compressor_log.clone()))), false);
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let cx = CreateContext::new(&attrs, &env);
    let (operator, _) = stage.create_logic_and_materialized_value(0, 1, &cx).expect("compressor logic");
    let mut pipeline = Pipeline::new(operator, false);
    if panic_on_push {
      pipeline.send(b"data");
    } else {
      pipeline.complete();
    }
    assert!(pipeline.failed(), "the interpreter must report the panic as a failure");
    assert_eq!(log.lock().unwrap().closes, 1);
  }
}

/// Inflates `D` into one byte, `P` into two with one buffered, and ends the stream at `E`.
struct ScriptedInflater {
  log: Log,
  pending: bool,
}

impl InflaterPort for ScriptedInflater {
  fn inflate(&mut self, input: &[u8], output: &mut [u8]) -> Result<InflateProgress, PortIoError> {
    match input.first() {
      | Some(b'D') => {
        output[0] = b'x';
        Ok(InflateProgress { consumed: 1, produced: 1, finished: false })
      },
      | Some(b'P') => {
        self.pending = true;
        output[0] = b'x';
        Ok(InflateProgress { consumed: 1, produced: 1, finished: false })
      },
      | Some(b'E') => Ok(InflateProgress { consumed: 1, produced: 0, finished: true }),
      | Some(_) => Err(PortIoError::new(IoErrorKind::DataFormat, "unexpected byte")),
      | None if self.pending => {
        self.pending = false;
        output[0] = b'x';
        Ok(InflateProgress { consumed: 0, produced: 1, finished: true })
      },
      | None => Ok(InflateProgress { consumed: 0, produced: 0, finished: false }),
    }
  }

  fn reset(&mut self) {}

  fn end(&mut self) {
    self.log.lock().unwrap().inflater_ends += 1;
  }
}

struct ScriptedDictionary(Log);

impl ZstdDictCompressPort for ScriptedDictionary {
  fn close(&mut self) {
    self.0.lock().unwrap().dict_closes += 1;
  }

  fn as_any(&self) -> &dyn Any {
    self
  }
}

/// A zstd context whose decompression calls answer with the trace's codec arguments.
struct ScriptedContext(Log);

impl ZstdCompressContextPort for ScriptedContext {
  fn set_level(&mut self, _level: i32) -> Result<(), PortIoError> {
    Ok(())
  }

  fn set_window_log(&mut self, _window_log: i32) -> Result<(), PortIoError> {
    Ok(())
  }

  fn load_dictionary(&mut self, _dictionary: &[u8]) -> Result<(), PortIoError> {
    Ok(())
  }

  fn load_dict_compress(&mut self, _dictionary: &dyn ZstdDictCompressPort) -> Result<(), PortIoError> {
    if self.0.lock().unwrap().fail_dict_load {
      return Err(PortIoError::new(IoErrorKind::Zstd, "dictionary refused"));
    }
    Ok(())
  }

  fn compress_stream(
    &mut self,
    input: &[u8],
    output: &mut [u8],
    _directive: ZstdEndDirective,
  ) -> Result<ZstdCompressProgress, PortIoError> {
    let count = input.len().min(output.len());
    output[..count].copy_from_slice(&input[..count]);
    Ok(ZstdCompressProgress { consumed: count, produced: count, flushed: count == input.len() })
  }

  fn close(&mut self) {
    self.0.lock().unwrap().closes += 1;
  }
}

impl ZstdDecompressContextPort for ScriptedContext {
  fn set_window_log_max(&mut self, _window_log_max: i32) -> Result<(), PortIoError> {
    if self.0.lock().unwrap().fail_dict_load {
      return Err(PortIoError::new(IoErrorKind::Zstd, "window refused"));
    }
    Ok(())
  }

  fn load_dictionary(&mut self, _dictionary: &[u8]) -> Result<(), PortIoError> {
    Ok(())
  }

  fn decompress_stream(&mut self, input: &[u8], output: &mut [u8]) -> Result<ZstdDecompressProgress, PortIoError> {
    let mut log = self.0.lock().unwrap();
    log.zstd_calls += 1;
    let (frame_done, output_full, consumed_all) = log.zstd_steps.pop_front().expect("a scripted zstd call");
    let produced = if output_full { output.len() } else { 1 };
    let consumed = if consumed_all { input.len() } else { input.len().saturating_sub(1) };
    Ok(ZstdDecompressProgress { consumed, produced, frame_complete: frame_done })
  }

  fn close(&mut self) {
    self.0.lock().unwrap().closes += 1;
  }
}

struct ScriptedFactory(Log);

struct ScriptedDeflater(Log);

impl DeflaterPort for ScriptedDeflater {
  fn deflate(&mut self, _: &[u8], _: DeflateFlush, output: &mut Vec<u8>) -> Result<(), PortIoError> {
    *output = take(&mut self.0.lock().unwrap().deflate_output);
    Ok(())
  }

  fn end(&mut self) {}
}

impl DeflateCodecFactoryPort for ScriptedFactory {
  fn new_deflater(&self, _: i32, _: bool) -> Result<Box<dyn DeflaterPort>, PortIoError> {
    Ok(Box::new(ScriptedDeflater(self.0.clone())))
  }

  fn new_inflater(&self, _: bool) -> Box<dyn InflaterPort> {
    Box::new(ScriptedInflater { log: self.0.clone(), pending: false })
  }
}

#[test]
fn deflate_hands_the_codec_output_to_the_byte_string() {
  let output = b"compressed".to_vec();
  let original = output.as_ptr();
  let log = PortLog { deflate_output: output, ..PortLog::default() };
  let factory = ScriptedFactory(Arc::new(Mutex::new(log)));
  let mut compressor = DeflateCompressor::new(&factory, 1, false).unwrap();
  let compressed = compressor.compress(&ByteString::from_string("input")).unwrap();
  let bytes = compressed.as_byte_slices().next().unwrap();
  assert_eq!(bytes.as_ptr(), original);
  assert_eq!(bytes, b"compressed");
  assert!(compressor.finish().unwrap().is_empty());
}

#[test]
fn zstd_keeps_previous_output_when_the_codec_reuses_its_buffer() {
  let mut compressor = ZstdCompressor::with_defaults(&ScriptedFactory(Log::default())).unwrap();
  let input = ByteString::from_string("ab").concat(&ByteString::from_string("cd"));
  let first = compressor.compress(&input).unwrap();
  let second = compressor.compress(&ByteString::from_string("xy")).unwrap();
  assert_eq!(first.to_vec(), b"abcd");
  assert_eq!(second.to_vec(), b"xy");
  assert!(compressor.finish().unwrap().is_empty());
  compressor.close();
}

impl ZstdCodecFactoryPort for ScriptedFactory {
  fn new_compress_context(&self) -> Box<dyn ZstdCompressContextPort> {
    Box::new(ScriptedContext(self.0.clone()))
  }

  fn new_dict_compress(&self, _dictionary: &[u8], _level: i32) -> Result<Box<dyn ZstdDictCompressPort>, PortIoError> {
    Ok(Box::new(ScriptedDictionary(self.0.clone())))
  }

  fn new_decompress_context(&self) -> Box<dyn ZstdDecompressContextPort> {
    Box::new(ScriptedContext(self.0.clone()))
  }
}

fn gzip_trailer(output: usize) -> Vec<u8> {
  let crc = Crc32::new().update(&vec![b'x'; output]).value();
  let mut trailer = crc.to_le_bytes().to_vec();
  trailer.extend((output as u32).to_le_bytes());
  trailer
}

fn has(rows: &[TraceRow], prefix: &str) -> bool {
  rows.iter().any(|row| row.action.starts_with(prefix))
}

fn zstd_step(action: &str) -> Option<(bool, bool, bool)> {
  let (name, arguments) = action.split_once('(')?;
  if !matches!(name, "zPush" | "zDecompressStep" | "zUpstreamFinishWithDemand") {
    return None;
  }
  let arguments = arguments.strip_suffix(')')?;
  let flags: Vec<bool> = arguments.split(',').map(|flag| flag.trim() == "true").collect();
  Some((flags[0], flags[1], flags[2]))
}

#[derive(Debug)]
struct ReplayMismatch {
  at: String,
  field: &'static str,
  observed: String,
  expected: String,
}

fn compare<T: Debug + PartialEq>(
  at: &str,
  field: &'static str,
  observed: T,
  expected: T,
) -> Result<(), ReplayMismatch> {
  if observed == expected {
    Ok(())
  } else {
    Err(ReplayMismatch {
      at: at.to_owned(),
      field,
      observed: format!("{observed:?}"),
      expected: format!("{expected:?}"),
    })
  }
}

fn replay(run: &str, rows: &[TraceRow]) -> Result<(), ReplayMismatch> {
  let log = Log::default();
  log.lock().unwrap().zstd_steps = rows.iter().filter_map(|row| zstd_step(&row.action)).collect();
  if has(rows, "encSetupFails") {
    replay_compressor_setup(run, rows, &log);
    return Ok(());
  }
  let (stage, auto_demand): (Box<dyn FlowStage<Mat = NotUsed>>, bool) = if has(rows, "enc") {
    let compressor_log = log.clone();
    (
      Box::new(CompressorStage::new(
        move || Ok(Box::new(ScriptedCompressor(compressor_log.clone())) as Box<dyn Compressor>),
        true,
      )),
      false,
    )
  } else if has(rows, "zSetupFails") {
    log.lock().unwrap().fail_dict_load = true;
    let settings = ZstdDecompressionSettings::new().with_window_log_max(20).unwrap();
    (Box::new(ZstdDecompressorStage::new(Arc::new(ScriptedFactory(log.clone())), &settings).unwrap()), false)
  } else if has(rows, "z") {
    let settings = ZstdDecompressionSettings::new().with_max_bytes_per_chunk(CHUNK as i32).unwrap();
    (Box::new(ZstdDecompressorStage::new(Arc::new(ScriptedFactory(log.clone())), &settings).unwrap()), false)
  } else {
    let buffered = has(rows, "decInflateBuffered");
    let is_deflate = has(rows, "selectDeflate");
    let inflater_log = log.clone();
    (
      Box::new(ByteStringParserStage::new(move || {
        let inflater = Box::new(ScriptedInflater { log: inflater_log.clone(), pending: false });
        if is_deflate {
          InflateDecoderStep::deflate(inflater, if buffered { 1 } else { CHUNK })
        } else {
          InflateDecoderStep::gzip(inflater, CHUNK)
        }
      })),
      !buffered,
    )
  };
  let env = MaterializationEnv::empty();
  let attrs = Attributes::none();
  let cx = CreateContext::new(&attrs, &env);
  let (mut operator, _) = stage.create_logic_and_materialized_value(0, 1, &cx).expect("compression logic");
  let hold_pull = has(rows, "zUpstreamFinishWithDemand(");
  if hold_pull {
    // deliver_pull sets OutReady and calls on_pull in one event. Hold the callback in this
    // replay so the production upstream-finish handler sees demand before draining the buffer.
    operator.set_out_handler(0, Box::new(ManualUpstream));
  }
  let mut pipeline = Pipeline::new(operator, auto_demand);
  if hold_pull {
    pipeline
      .interpreter
      .with_stage_context(1, |cx| cx.pull(InletId::new(0)))
      .expect("the decoder is active")
      .expect("request the first compressed element");
    pipeline.interpreter.execute(LIMIT);
  }
  let mut previous: Option<&TraceRow> = None;
  let mut pushed = 0;
  for (index, row) in rows.iter().enumerate() {
    let at = format!("{run} step {index} ({})", row.action);
    let emitted_before = pipeline.emitted();
    let bytes_before = pipeline.emitted_bytes();
    drive(&mut pipeline, &log, row, previous);
    if row.action.starts_with("encPush") {
      let state = row.st.compression();
      let answered_by_push = pipeline.emitted() > emitted_before;
      compare(&at, "pushed downstream", answered_by_push, state.enc_last_answer == 1)?;
      compare(&at, "pulled upstream", pipeline.upstream_pulled(), state.enc_last_answer == 2)?;
      pushed += usize::from(answered_by_push);
    }
    if let TraceState::Zstd(st) = &row.st {
      let expected_bytes = zstd_step(&row.action).map_or(0, |_| st.z_produced_bytes);
      compare(&at, "zstd emitted bytes", pipeline.emitted_bytes() - bytes_before, expected_bytes)?;
    }
    check(&pipeline, &log, row, pushed, &at)?;
    previous = Some(row);
  }
  Ok(())
}

fn drive(pipeline: &mut Pipeline, log: &Log, row: &TraceRow, previous: Option<&TraceRow>) {
  match row.action.as_str() {
    | "init" | "idle" | "selectDeflate" | "zSetupFails" => {},
    | "decInflateEnd" => pipeline.send(b"E"),
    | "decTrailerOk" => {
      pipeline.send(&gzip_trailer(previous.map_or(0, |previous| previous.st.inflate().member_output)))
    },
    | "decTrailerCorrupt" => pipeline.send(&[0xFF; 4]),
    | "encPush" | "encPushEmpty" => {
      log.lock().unwrap().next_empty = row.action == "encPushEmpty";
      pipeline.request();
      pipeline.send(b"e");
    },
    | "encCallbackPanics" => {
      log.lock().unwrap().panic_on_push = true;
      pipeline.send(b"e");
    },
    | "encUpstreamFinish" | "decUpstreamFinish" | "zUpstreamFinish" | "decFinishWhileBuffered" => pipeline.complete(),
    | "encEmitFinal" | "encReentrantPull" | "zFinishOnPull" | "decDrainBuffered" | "decFinishOnPull" => {
      pipeline.request()
    },
    | "encStop" | "decStop" | "zStop" => pipeline.cancel(),
    | "decHeaderOk" => pipeline.send(&[0x1F, 0x8B, 8, 0, 0, 0, 0, 0, 0, 0]),
    | "decHeaderCorrupt(1)" => pipeline.send(&[0]),
    | "decHeaderCorrupt(2)" => pipeline.send(&[0x1F, 0]),
    | "decInflateChunk" => pipeline.send(b"D"),
    | "decInflateBuffered" => pipeline.send(b"P"),
    | action if action.starts_with("zPush(") => pipeline.send(b"zz"),
    | action if action.starts_with("configure(") => configure(action),
    | action if action.starts_with("zDecompressStep(") => pipeline.request(),
    | action if action.starts_with("zUpstreamFinishWithDemand(") => pipeline.complete_with_output_demand(),
    | other => panic!("unexpected Quint action {other}"),
  }
}

// `configure(level, windowLog, maxBytesPerChunk, windowLogMax, hasLevel, hasOffset, hasLength)`: the
// real settings and the decoder accept what the model configures.
fn configure(action: &str) {
  let arguments: Vec<&str> =
    action.trim_start_matches("configure(").trim_end_matches(')').split(',').map(str::trim).collect();
  let number = |index: usize| arguments[index].parse::<i32>().expect("an integer argument");
  let flag = |index: usize| arguments[index] == "true";
  let compression = ZstdCompressionSettings::new()
    .with_level(number(0))
    .and_then(|settings| settings.with_window_log(number(1)))
    .expect("compression settings in range");
  assert_eq!((compression.level(), compression.window_log()), (number(0), number(1)), "{action}");
  let dictionary = ZstdDictionary::from_parts(
    ByteString::from_string("dictionary"),
    flag(4).then_some(ZstdParameterBounds::DEFAULT_LEVEL),
    flag(5).then_some(0),
    flag(6).then_some(4),
  );
  let decompression = ZstdDecompressionSettings::new()
    .with_max_bytes_per_chunk(number(2))
    .and_then(|settings| settings.with_window_log_max(number(3)))
    .expect("decompression settings in range")
    .with_dictionary(dictionary);
  let stage = ZstdDecompressorStage::new(Arc::new(ScriptedFactory(Log::default())), &decompression);
  assert!(stage.is_ok(), "{action}: decompression settings and dictionary");
}

fn check(pipeline: &Pipeline, log: &Log, row: &TraceRow, pushed: usize, at: &str) -> Result<(), ReplayMismatch> {
  let port = log.lock().unwrap();
  if let TraceState::Zstd(st) = &row.st {
    if !row.action.starts_with('z') {
      return Ok(());
    }
    compare(at, "zstd completed", pipeline.completed(), st.z_completed)?;
    assert_eq!(pipeline.failed(), st.z_failed, "{at}: failed");
    if st.z_truncated {
      assert!(pipeline.failure_is::<ZstdError>("Truncated zstd stream"), "{at}: truncation");
    }
    if row.action == "zStop" || row.action == "zSetupFails" {
      compare(at, "zstd context closes", port.closes, st.z_ctx_closes)?;
    }
  } else if row.action.starts_with("enc") {
    let st = row.st.compression();
    assert_eq!(port.compress_calls, st.enc_chunks, "{at}: compressor calls");
    assert_eq!(port.compress_after_finish, st.compress_after_finish, "{at}: compress after finish");
    assert_eq!(pipeline.completed(), st.enc_completed, "{at}: completed");
    assert_eq!(pipeline.failed(), st.enc_failed, "{at}: failed");
    assert_eq!(pipeline.emitted(), pushed + usize::from(st.final_emitted), "{at}: emitted");
    if st.enc_stopped {
      compare(at, "compressor closes", port.closes, st.ctx_closes)?;
    }
  } else if row.action.starts_with("dec") || row.action == "selectDeflate" {
    let st = row.st.inflate();
    assert_eq!(pipeline.emitted(), st.dec_output, "{at}: inflated chunks");
    compare(at, "gzip/deflate completed", pipeline.completed(), st.dec_completed)?;
    compare(at, "gzip/deflate failed", pipeline.failed(), st.dec_failed)?;
    if st.header_rejected {
      assert!(pipeline.failure_is::<ZipError>("Not in GZIP format"), "{at}: header rejected");
    }
    if st.trailer_verdict == 1 && st.dec_failed {
      assert!(pipeline.failure_is::<ZipError>("Corrupt data (CRC32 checksum error)"), "{at}: CRC rejected");
    }
    if st.dec_stopped {
      assert_eq!(port.inflater_ends, st.dec_inflater_ends, "{at}: inflater ends");
    }
    if row.action == "decUpstreamFinish" && st.dec_failed {
      assert!(pipeline.failure_is::<ZipError>("Truncated GZIP stream"), "{at}: truncation");
    }
  }
  Ok(())
}

fn replay_compressor_setup(run: &str, rows: &[TraceRow], log: &Log) {
  log.lock().unwrap().fail_dict_load = true;
  let level = ZstdParameterBounds::DEFAULT_LEVEL;
  let dictionary = ZstdDictionary::with_level(ByteString::from_string("dictionary"), level);
  let created = ZstdCompressor::new(&ScriptedFactory(log.clone()), level, Some(&dictionary), 0);
  assert!(created.is_err(), "{run}: the setup fails");
  let last = rows.last().expect("a run has steps").st.compression();
  let port = log.lock().unwrap();
  assert_eq!(port.closes, last.ctx_closes, "{run}: context closes");
  assert_eq!(port.dict_closes, last.dict_closes, "{run}: dictionary closes");
}

#[test]
fn io_compression_runs_replay_on_interpreter() {
  assert_replays(include_str!("io_compression_traces.json"), 6);
}

#[test]
fn io_inflate_runs_replay_on_interpreter() {
  assert_replays(include_str!("io_inflate_traces.json"), 9);
}

#[test]
fn io_zstd_decompression_runs_replay_on_interpreter() {
  assert_replays(include_str!("io_zstd_decompression_traces.json"), 5);
}

fn assert_replays(json: &str, count: usize) {
  let runs = traces(json);
  assert_eq!(runs.len(), count);
  for (run, rows) in &runs {
    if let Err(mismatch) = replay(run, rows) {
      panic!("{mismatch:?}");
    }
  }
}

#[test]
fn io_compression_rejects_negative_controls() {
  assert_counterexamples(&[
    (
      include_str!("io_compression_empty_output_pushes_traces.json"),
      "compressEmptyOutputPullsTest step 1 (encPushEmpty)",
      "pushed downstream",
      "false",
      "true",
    ),
    (
      include_str!("io_compression_panic_leaks_context_traces.json"),
      "compressorPanicClosesOnceTest step 1 (encCallbackPanics)",
      "compressor closes",
      "1",
      "0",
    ),
  ]);
}

#[test]
fn io_inflate_rejects_negative_controls() {
  assert_counterexamples(&[
    (
      include_str!("io_inflate_gzip_truncation_completes_traces.json"),
      "gzipTruncatedInputFailsTest step 4 (decUpstreamFinish)",
      "gzip/deflate completed",
      "false",
      "true",
    ),
    (
      include_str!("io_inflate_waits_for_gzip_method_traces.json"),
      "corruptHeaderFailsEarlyTest step 1 (decHeaderCorrupt(1))",
      "gzip/deflate failed",
      "true",
      "false",
    ),
    (
      include_str!("io_inflate_waits_for_gzip_isize_traces.json"),
      "corruptTrailerFailsTest step 3 (decTrailerCorrupt)",
      "gzip/deflate failed",
      "true",
      "false",
    ),
    (
      include_str!("io_inflate_discards_pending_deflate_output_traces.json"),
      "deflateDrainsBeforeCompletionTest step 3 (decFinishWhileBuffered)",
      "gzip/deflate completed",
      "false",
      "true",
    ),
  ]);
}

#[test]
fn io_zstd_decompression_rejects_negative_controls() {
  assert_counterexamples(&[
    (
      include_str!("io_zstd_decompression_waits_despite_demand_traces.json"),
      "zstdPendingOutputWithDemandDrainsDuringFinishTest step 2 (zUpstreamFinishWithDemand(true, false, true))",
      "zstd emitted bytes",
      "1",
      "0",
    ),
    (
      include_str!("io_zstd_decompression_drained_output_is_empty_traces.json"),
      "zstdPendingOutputDrainedAfterFinishTest step 3 (zDecompressStep(true, false, true))",
      "zstd emitted bytes",
      "1",
      "0",
    ),
    (
      include_str!("io_zstd_decompression_zstd_truncation_completes_traces.json"),
      "zstdTruncatedFrameFailsTest step 2 (zUpstreamFinish)",
      "zstd completed",
      "false",
      "true",
    ),
    (
      include_str!("io_zstd_decompression_stop_leaves_context_open_traces.json"),
      "zstdFramesCompleteTest step 5 (zStop)",
      "zstd context closes",
      "1",
      "0",
    ),
  ]);
}

fn assert_counterexamples(cases: &[(&str, &str, &str, &str, &str)]) {
  for &(json, step, field, observed, expected) in cases {
    let runs = traces(json);
    assert_eq!(runs.len(), 1, "{step}: each negative fixture must have one run");
    for (run, rows) in &runs {
      let mismatch = replay(run, rows).expect_err("the replay must reject the mutant trace");
      assert_eq!(
        (mismatch.at.as_str(), mismatch.field, mismatch.observed.as_str(), mismatch.expected.as_str()),
        (step, field, observed, expected)
      );
    }
  }
}

#[test]
fn io_compression_pure_judgments_match_the_spec() {
  // The `pure def`s of `io_compression.qnt` checked by its runs (`crc32KnownAnswerTest`,
  // `gzipDecoderStopEndsInflaterTest`, `zstdFramesCompleteTest`, `compressFinishEmitsFinalBlockTest`,
  // `zstdSetupFailureClosesContextTest`, `compressEmptyOutputPullsTest`).
  assert_eq!(Crc32::new().update(&[]).value(), 0);
  assert_eq!(Crc32::new().update(b"123456789").value(), 3_421_780_262);
  assert_eq!(Crc32::new().update(b"123").update(b"456789"), Crc32::new().update(b"123456789"));
  assert_eq!(GzipHeaderDecision::decide(31, 139, 8), GzipHeaderDecision::Accept);
  assert_eq!(GzipHeaderDecision::decide(0, 1, 2), GzipHeaderDecision::NotGzip);
  assert_eq!(GzipHeaderDecision::decide(31, 139, 7), GzipHeaderDecision::UnsupportedMethod);
  assert!(GzipFlags::new(28).has_extra() && GzipFlags::new(28).has_comment() && !GzipFlags::new(28).has_header_crc());
  assert_eq!(GzipTrailerDecision::decide(5, 5, 7, 7), GzipTrailerDecision::Accept);
  assert_eq!(GzipTrailerDecision::decide(5, 6, 7, 7), GzipTrailerDecision::CrcMismatch);
  assert_eq!(GzipTrailerDecision::decide(5, 5, 7, 4_294_967_303), GzipTrailerDecision::Accept);
  assert_eq!(GzipTrailerDecision::decide(5, 5, 8, 7), GzipTrailerDecision::SizeMismatch);
  assert_eq!(DictionaryShape::classify(false, false, false), DictionaryShape::Whole);
  assert_eq!(DictionaryShape::classify(true, false, false), DictionaryShape::WholeWithLevel);
  assert_eq!(DictionaryShape::classify(true, true, true), DictionaryShape::SliceWithLevel);
  assert_eq!(DictionaryShape::classify(false, true, true), DictionaryShape::Slice);
  assert_eq!(DictionaryShape::classify(false, true, false), DictionaryShape::Unpaired);
  assert!(ZstdParameterBounds::compression_valid(3, 0));
  assert!(!ZstdParameterBounds::compression_valid(23, 0));
  assert!(!ZstdParameterBounds::compression_valid(3, 9));
  assert!(ZstdParameterBounds::decompression_valid(1024, 0));
  assert!(!ZstdParameterBounds::decompression_valid(0, 0));
  assert!(!ZstdParameterBounds::decompression_valid(1024, 9));
  assert_eq!(ZstdFinishDecision::on_upstream_finish(false, false, true, false), ZstdFinishDecision::Complete);
  assert_eq!(ZstdFinishDecision::on_upstream_finish(false, false, false, true), ZstdFinishDecision::Truncated);
  assert_eq!(ZstdFinishDecision::on_upstream_finish(true, false, true, true), ZstdFinishDecision::Decompress);
  assert_eq!(ZstdFinishDecision::on_upstream_finish(false, true, false, false), ZstdFinishDecision::Wait);
  assert_eq!(CompressedOutput::of(3), CompressedOutput::Push);
  assert_eq!(CompressedOutput::of(0), CompressedOutput::Pull);
}
