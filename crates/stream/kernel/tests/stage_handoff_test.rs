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

//! What the stages hand to a port or to the next stage without copying it (#3163).
//!
//! Not a port of a Pekko case. A port sees the same calls with the same bytes whether an element
//! has one fragment or several, and large elements are not allocated again on their way.

extern crate fraktor_actor;

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  future::ready,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_stream_kernel::{
  async_map::ScanAsyncStage,
  async_time::{
    throttle::{ThrottleMode, ThrottleStage},
    timers::KeepAliveStage,
    ManualClock, SharedClock, StageTimerRegistry,
  },
  kernel::{
    attributes::Attributes,
    compression::{
      zstd::{stages::ZstdDecompressorStage, ZstdDecompressionSettings},
      Compressor, DeflateCompressor,
    },
    error::StreamError,
    flow_control::monitor::WatchTerminationFlow,
    framing::JsonObjectParser,
    interpreter::{Connection, GraphInterpreter},
    io::{tcp::TcpConnectionStage, FileSinkStage, IoOperationIncompleteError, IoResultFuture, OutputStreamSinkStage},
    operators::{
      recover::{RecoverStage, RecoverWithStage},
      BufferStage, DoOnCancelStage, FlowStage, MapErrorStage, OnErrorCompleteStage, OverflowStrategy, SinkStage,
    },
    shape::{InletId, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  },
};
use fraktor_stream_port::{
  file::{FileChannelOpenerPort, FileChannelPort, FileWriteOptions},
  tcp::{TcpCloseCommand, TcpConnectionEvent, TcpConnectionPort},
  zstd::{
    progress::ZstdDecompressProgress, ZstdCodecFactoryPort, ZstdCompressContextPort, ZstdDecompressContextPort,
    ZstdDictCompressPort,
  },
  BlockingByteSinkPort, DeflateCodecFactoryPort, DeflateFlush, DeflaterPort, InflaterPort, IoErrorKind, PortIoError,
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 100;
/// Larger than anything the interpreter allocates for itself.
const LARGE: usize = 50_000;

thread_local! {
  static LARGE_ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

fn count(size: usize) {
  if size >= LARGE {
    LARGE_ALLOCATIONS.set(LARGE_ALLOCATIONS.get() + 1);
  }
}

struct LargeAllocations;

// SAFETY: every call is forwarded to the system allocator unchanged.
unsafe impl GlobalAlloc for LargeAllocations {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    count(layout.size());
    // SAFETY: the caller's layout is passed on as given.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, address: *mut u8, layout: Layout) {
    // SAFETY: the pointer came from the system allocator with the same layout.
    unsafe { System.dealloc(address, layout) }
  }

  unsafe fn realloc(&self, address: *mut u8, layout: Layout, size: usize) -> *mut u8 {
    count(size);
    // SAFETY: the pointer came from the system allocator with the same layout.
    unsafe { System.realloc(address, layout, size) }
  }
}

#[global_allocator]
static ALLOCATOR: LargeAllocations = LargeAllocations;

/// Returns how many large blocks `work` allocates on this thread.
fn large_allocations(work: impl FnOnce()) -> usize {
  let before = LARGE_ALLOCATIONS.get();
  work();
  LARGE_ALLOCATIONS.get() - before
}

/// The address and the bytes of each slice a port got.
type Calls = Arc<Mutex<Vec<(usize, Vec<u8>)>>>;

fn record(calls: &Calls, bytes: &[u8]) {
  calls.lock().unwrap().push((bytes.as_ptr() as usize, bytes.to_vec()));
}

fn texts(calls: &Calls) -> Vec<String> {
  calls.lock().unwrap().iter().map(|(_, bytes)| String::from_utf8(bytes.clone()).unwrap()).collect()
}

fn joined(parts: &[&str]) -> ByteString {
  parts.iter().fold(ByteString::empty(), |all, part| all.concat(&ByteString::from_string(part)))
}

fn addresses(bytes: &ByteString) -> Vec<usize> {
  bytes.as_non_empty_byte_slices().map(|slice| slice.as_ptr() as usize).collect()
}

struct Upstream;

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// Keeps every element in the box it came in.
struct Downstream<T>(Arc<Mutex<Vec<Box<T>>>>);

impl<T: Send + 'static> InHandler for Downstream<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab_any(IN).expect("an element").downcast::<T>().expect("the element's type");
    self.0.lock().unwrap().push(element);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

/// `source ~> stage ~> sink`, where the test is the source and the sink always has demand.
struct Line<T> {
  graph: GraphInterpreter,
  seen: Arc<Mutex<Vec<Box<T>>>>,
}

impl<T: Send + 'static> Line<T> {
  fn new(stage: StageLogic) -> Self {
    Self::after(StageLogic::new(vec![], vec![0]), stage)
  }

  fn after(mut source: StageLogic, stage: StageLogic) -> Self {
    let seen: Arc<Mutex<Vec<Box<T>>>> = Arc::default();
    source.set_out_handler(0, Box::new(Upstream));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(Downstream(seen.clone())));
    sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
    let mut graph = GraphInterpreter::new(vec![source, stage, sink], connections);
    graph.init();
    graph.execute(EVENTS);
    Self { graph, seen }
  }

  fn of(stage: &impl FlowStage) -> Self {
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (logic, _) =
      stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attributes, &env)).expect("a stage");
    Self::new(logic)
  }

  fn settle(&mut self) {
    self.graph.execute(EVENTS);
    while !self.graph.async_inputs().is_empty() {
      self.graph.run_async_inputs(16, EVENTS);
    }
  }

  fn push<S: Send + 'static>(&mut self, element: Box<S>) {
    self.graph.with_stage_context(0, |cx| cx.push_any(OUT, element).expect("demand")).expect("a source");
    self.settle();
  }
}

struct Payload {
  id: u8,
  _bytes: [u8; LARGE],
}

fn payload(id: u8) -> Box<Payload> {
  Box::new(Payload { id, _bytes: [0; LARGE] })
}

/// Asserts that two elements pass `line` in order and in the boxes that the source made.
fn assert_passes_boxes(name: &str, mut line: Line<Payload>) {
  let elements = [payload(1), payload(2)];
  let allocated = large_allocations(|| elements.into_iter().for_each(|element| line.push(element)));
  let ids: Vec<u8> = line.seen.lock().unwrap().iter().map(|element| element.id).collect();
  assert_eq!(ids, [1, 2], "{name}");
  assert_eq!(allocated, 0, "{name} boxed an element again");
}

#[test]
fn a_stage_that_does_not_change_an_element_passes_its_box_on() {
  let clock = SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO)));
  let registry = StageTimerRegistry::new(clock);
  let second = Duration::from_secs(1);
  assert_passes_boxes("watchTermination", Line::of(&WatchTerminationFlow::<Payload>::new()));
  assert_passes_boxes("onErrorComplete", Line::of(&OnErrorCompleteStage::<Payload>::all()));
  assert_passes_boxes("doOnCancel", Line::of(&DoOnCancelStage::<Payload>::new(|_, _| {})));
  assert_passes_boxes("mapError", Line::of(&MapErrorStage::<Payload>::new(|_| None)));
  assert_passes_boxes("recover", Line::of(&RecoverStage::<Payload>::new(|_| None)));
  assert_passes_boxes("recoverWith", Line::of(&RecoverWithStage::<Payload>::new(|_| None)));
  assert_passes_boxes("buffer", Line::of(&BufferStage::<Payload>::new(2, OverflowStrategy::Backpressure)));
  let keep_alive = KeepAliveStage::new(second, || *payload(0));
  assert_passes_boxes("keepAlive", Line::new(keep_alive.build_stage_logic(1, 0, 1, &registry)));
  let throttle = ThrottleStage::<Payload>::per_element(2, second, 2, ThrottleMode::Shaping).expect("a rate");
  assert_passes_boxes("throttle", Line::new(throttle.build_stage_logic(1, 0, 1, &registry).expect("a stage")));
}

#[test]
fn a_delayed_element_of_throttle_leaves_in_its_box() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
  let second = Duration::from_secs(1);
  let throttle = ThrottleStage::<Payload>::per_element(1, second, 1, ThrottleMode::Shaping).expect("a rate");
  let mut line = Line::<Payload>::new(throttle.build_stage_logic(1, 0, 1, &registry).expect("a stage"));
  let elements = [payload(1), payload(2)];
  let allocated = large_allocations(|| {
    elements.into_iter().for_each(|element| line.push(element));
    assert_eq!(line.seen.lock().unwrap().len(), 1, "the second element waits");
    clock.advance(second);
    registry.fire_due(&mut line.graph, EVENTS);
  });
  assert_eq!(line.seen.lock().unwrap().iter().map(|element| element.id).collect::<Vec<_>>(), [1, 2]);
  assert_eq!(allocated, 0);
}

#[test]
fn a_pass_through_stage_still_rejects_an_element_of_another_type() {
  let mut line = Line::<u8>::of(&WatchTerminationFlow::<u8>::new());
  line.push(Box::new("not a byte"));
  assert!(line.seen.lock().unwrap().is_empty());
  assert!(line.graph.is_completed(), "the stage failed at the element");
}

/// Writes to `calls`, and fails from call `fails_at` on.
struct RecordingPort {
  calls: Calls,
  fails_at: usize,
}

impl RecordingPort {
  fn write(&self, bytes: &[u8]) -> Result<(), PortIoError> {
    record(&self.calls, bytes);
    if self.calls.lock().unwrap().len() > self.fails_at {
      return Err(PortIoError::new(IoErrorKind::Other, "disk full"));
    }
    Ok(())
  }
}

impl BlockingByteSinkPort for RecordingPort {
  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    self.write(bytes)
  }

  fn flush(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

impl FileChannelPort for RecordingPort {
  fn read_at(&mut self, _buffer: &mut [u8], _position: u64) -> Result<usize, PortIoError> {
    Ok(0)
  }

  fn write_all(&mut self, bytes: &[u8]) -> Result<(), PortIoError> {
    self.write(bytes)
  }

  fn force(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }

  fn close(&mut self) -> Result<(), PortIoError> {
    Ok(())
  }
}

struct Opener {
  calls: Calls,
  fails_at: usize,
}

impl FileChannelOpenerPort for Opener {
  fn open_read(&self, _path: &str) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    Err(PortIoError::new(IoErrorKind::NotFound, "write only"))
  }

  fn open_write(
    &self,
    _path: &str,
    _options: FileWriteOptions,
    _start_position: u64,
  ) -> Result<Box<dyn FileChannelPort>, PortIoError> {
    Ok(Box::new(RecordingPort { calls: self.calls.clone(), fails_at: self.fails_at }))
  }
}

/// Sends `elements` to `sink` until it stops asking for them.
fn run_sink(sink: &impl SinkStage<Mat = IoResultFuture>, elements: &[ByteString]) -> IoResultFuture {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  let (logic, result) =
    sink.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a sink");
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(Upstream));
  let mut graph = GraphInterpreter::new(vec![source, logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  graph.execute(EVENTS);
  for element in elements {
    if !graph.is_completed() {
      graph.with_stage_context(0, |cx| cx.push(OUT, element.clone()).expect("demand")).expect("a source");
      graph.execute(EVENTS);
    }
  }
  if !graph.is_completed() {
    graph.with_stage_context(0, |cx| cx.complete(OUT)).expect("a source");
    graph.execute(EVENTS);
  }
  graph.finish();
  result
}

/// Runs the file sink and the output stream sink over `elements`, with ports that fail from write
/// `fails_at` on.
fn run_sinks(elements: &[ByteString], fails_at: usize) -> [(Calls, IoResultFuture); 2] {
  let (file, stream) = (Calls::default(), Calls::default());
  let opener = Arc::new(Opener { calls: file.clone(), fails_at });
  let file_sink = FileSinkStage::new(opener, "out", FileWriteOptions::overwrite(), 0);
  let calls = stream.clone();
  let stream_sink = OutputStreamSinkStage::new(
    move || Ok(Box::new(RecordingPort { calls: calls.clone(), fails_at }) as Box<dyn BlockingByteSinkPort>),
    false,
  );
  [(file, run_sink(&file_sink, elements)), (stream, run_sink(&stream_sink, elements))]
}

#[test]
fn a_sink_writes_each_element_with_one_call_whatever_its_fragments_are() {
  let elements = [joined(&["whole"]), joined(&["in ", "three ", "parts"]), ByteString::empty(), joined(&["end"])];
  for (calls, result) in run_sinks(&elements, usize::MAX) {
    assert_eq!(texts(&calls), ["whole", "in three parts", "", "end"]);
    let calls = calls.lock().unwrap();
    assert_eq!(calls[0].0, addresses(&elements[0])[0], "a single fragment is not copied");
    assert_eq!(result.value().expect("completed").expect("successful").count(), 22);
  }
}

#[test]
fn a_failed_write_of_a_fragmented_element_counts_none_of_its_bytes() {
  let elements = [joined(&["whole"]), joined(&["in ", "parts"]), joined(&["never"])];
  for (calls, result) in run_sinks(&elements, 1) {
    assert_eq!(texts(&calls), ["whole", "in parts"]);
    let error = result.value().expect("completed").expect_err("failed");
    assert_eq!(error.downcast_ref::<IoOperationIncompleteError>().expect("incomplete").count(), 5);
  }
}

struct Codec(Calls);

impl DeflaterPort for Codec {
  fn deflate(&mut self, input: &[u8], _flush: DeflateFlush, output: &mut Vec<u8>) -> Result<(), PortIoError> {
    record(&self.0, input);
    output.extend_from_slice(input);
    Ok(())
  }

  fn end(&mut self) {}
}

impl DeflateCodecFactoryPort for Codec {
  fn new_deflater(&self, _level: i32, _nowrap: bool) -> Result<Box<dyn DeflaterPort>, PortIoError> {
    Ok(Box::new(Codec(self.0.clone())))
  }

  fn new_inflater(&self, _nowrap: bool) -> Box<dyn InflaterPort> {
    panic!("the test only compresses")
  }
}

#[test]
fn the_deflater_gets_each_element_in_one_call() {
  let calls = Calls::default();
  let mut compressor = DeflateCompressor::new(&Codec(calls.clone()), 9, true).expect("a compressor");
  let whole = joined(&["whole"]);
  for (input, output) in [(whole.clone(), "whole"), (joined(&["in ", "parts"]), "in parts"), (joined(&[]), "")] {
    assert_eq!(compressor.compress(&input).expect("compressed").decode_string(), output);
  }
  assert_eq!(texts(&calls), ["whole", "in parts", ""]);
  assert_eq!(calls.lock().unwrap()[0].0, addresses(&whole)[0], "a single fragment is not copied");
}

/// Consumes two bytes a call and gives one back.
impl ZstdDecompressContextPort for Codec {
  fn set_window_log_max(&mut self, _window_log_max: i32) -> Result<(), PortIoError> {
    Ok(())
  }

  fn load_dictionary(&mut self, _dictionary: &[u8]) -> Result<(), PortIoError> {
    Ok(())
  }

  fn decompress_stream(&mut self, input: &[u8], output: &mut [u8]) -> Result<ZstdDecompressProgress, PortIoError> {
    record(&self.0, input);
    output[0] = input[0];
    Ok(ZstdDecompressProgress { consumed: input.len().min(2), produced: 1, frame_complete: true })
  }

  fn close(&mut self) {}
}

impl ZstdCodecFactoryPort for Codec {
  fn new_compress_context(&self) -> Box<dyn ZstdCompressContextPort> {
    panic!("the test only decompresses")
  }

  fn new_dict_compress(&self, _dictionary: &[u8], _level: i32) -> Result<Box<dyn ZstdDictCompressPort>, PortIoError> {
    panic!("the test only decompresses")
  }

  fn new_decompress_context(&self) -> Box<dyn ZstdDecompressContextPort> {
    Box::new(Codec(self.0.clone()))
  }
}

#[test]
fn the_zstd_decoder_reads_each_fragment_where_it_lies() {
  let calls = Calls::default();
  let settings = ZstdDecompressionSettings::default().with_max_bytes_per_chunk(4).unwrap();
  let stage = ZstdDecompressorStage::new(Arc::new(Codec(calls.clone())), &settings).expect("a decoder");
  let mut line = Line::<ByteString>::of(&stage);
  let (fragmented, whole) = (joined(&["abcde", "fg", "h"]), joined(&["ijk"]));
  for element in [&fragmented, &ByteString::empty(), &whole] {
    line.push(Box::new(element.clone()));
  }
  assert_eq!(texts(&calls), ["abcde", "cde", "e", "fg", "h", "ijk", "k"]);
  let decoded: Vec<String> = line.seen.lock().unwrap().iter().map(|chunk| chunk.decode_string()).collect();
  assert_eq!(decoded.concat(), "acefhik");
  let [first, second, third] = addresses(&fragmented)[..] else { panic!("three fragments") };
  let last = addresses(&whole)[0];
  let read: Vec<usize> = calls.lock().unwrap().iter().map(|(address, _)| *address).collect();
  assert_eq!(read, [first, first + 2, first + 4, second, third, last, last + 2]);
}

struct Socket(Arc<Mutex<Vec<usize>>>, Calls);

impl TcpConnectionPort for Socket {
  fn write(&mut self, bytes: Vec<u8>) -> Result<(), PortIoError> {
    self.0.lock().unwrap().push(bytes.len());
    if bytes.len() < LARGE {
      record(&self.1, &bytes);
    }
    Ok(())
  }

  fn close(&mut self, _command: TcpCloseCommand) {}

  fn resume_reading(&mut self) {}

  fn poll_event(&mut self) -> Option<TcpConnectionEvent> {
    None
  }
}

fn connected(socket: Socket) -> Line<ByteString> {
  let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
  // Measure the allocation of the payload handoff alone.
  let stage =
    TcpConnectionStage::outbound().with_write_buffer_size(4).expect("a positive size").with_coalesce_writes(0);
  let (logic, handle) =
    stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attributes, &env)).expect("a stage");
  let mut line = Line::new(logic);
  handle.connect(Box::new(socket));
  line.settle();
  line
}

#[test]
fn a_tcp_connection_writes_the_fragments_of_an_element_together() {
  let (lengths, calls) = (Arc::default(), Calls::default());
  let mut line = connected(Socket(Arc::clone(&lengths), calls.clone()));
  line.push(Box::new(joined(&["in ", "three ", "parts"])));
  assert_eq!(texts(&calls), ["in three parts"]);

  let mut line = connected(Socket(Arc::clone(&lengths), calls));
  let element = Box::new(ByteString::from_array(&[7; LARGE], 0, LARGE));
  assert_eq!(large_allocations(|| line.push(element)), 1, "only the write buffer grows");
  assert_eq!(*lengths.lock().unwrap(), [14, LARGE]);
}

#[test]
fn the_json_parser_finds_an_object_across_fragments() {
  let mut parser = JsonObjectParser::default();
  parser.offer(&joined(&["{\"a\"", ":1}", ",{\"b"]));
  assert_eq!(parser.poll().expect("valid").expect("an object").decode_string(), "{\"a\":1}");
  parser.offer(&joined(&["\":", "2}"]));
  assert_eq!(parser.poll().expect("valid").expect("an object").decode_string(), "{\"b\":2}");

  let input = ByteString::from_array(&[b' '; LARGE], 0, LARGE);
  let mut parser = JsonObjectParser::default();
  assert_eq!(large_allocations(|| parser.offer(&input)), 1, "only the parser's buffer grows");
}

/// A sum that counts how often it is cloned.
struct Sum(i32, Arc<AtomicUsize>);

impl Clone for Sum {
  fn clone(&self) -> Self {
    self.1.fetch_add(1, Ordering::Relaxed);
    Self(self.0, self.1.clone())
  }
}

#[test]
fn scan_async_clones_the_current_value_only_to_use_it() {
  let clones = Arc::new(AtomicUsize::new(0));
  let stage =
    ScanAsyncStage::new(Sum(0, clones.clone()), |sum: Sum, next: i32| Ok(ready(Ok(Sum(sum.0 + next, sum.1)))));
  let logic = stage.build_stage_logic(0, 1);
  let created = clones.load(Ordering::Relaxed);
  let mut line = Line::<Sum>::new(logic);
  assert_eq!(clones.load(Ordering::Relaxed) - created, 1, "the zero that is emitted");
  for (index, element) in [1, 2, 3].into_iter().enumerate() {
    line.push(Box::new(element));
    // One for the scan function and one for downstream.
    assert_eq!(clones.load(Ordering::Relaxed) - created, 1 + 2 * (index + 1));
  }
  assert_eq!(line.seen.lock().unwrap().iter().map(|sum| sum.0).collect::<Vec<_>>(), [0, 1, 3, 6]);
}

#[test]
fn scan_async_emits_its_zero_when_upstream_finished_before_the_first_pull() {
  let scan = ScanAsyncStage::new(7, |sum: i32, next: i32| Ok(ready(Ok(sum + next)))).build_stage_logic(0, 1);
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_pre_start(|cx| {
    cx.complete(OUT);
    Ok(())
  });
  let line = Line::<i32>::after(source, scan);
  assert_eq!(line.seen.lock().unwrap().iter().map(|sum| **sum).collect::<Vec<_>>(), [7]);
  assert!(line.graph.is_completed(), "the stage completes behind its zero");
}
