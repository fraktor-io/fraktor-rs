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

//! Port of `stream-tests/src/test/scala/org/apache/pekko/stream/scaladsl/FramingSpec.scala` (#1900).

extern crate fraktor_actor;

use std::{
  fmt::Debug,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, LazyLock, Mutex,
  },
  time::{SystemTime, UNIX_EPOCH},
};

use fraktor_actor_kernel::kernel::bytes::{byte_iterator::ByteOrder, byte_string::ByteString};
use fraktor_stream::dsl::Framing;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  framing::FramingError,
  graph_ops::{BidiFlow, GraphDsl, GraphFlow},
  io::IllegalArgumentError,
  operators::{FlowStage, MapStage, TypedFlowStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::{GraphSeqSink, GraphVecSource};
use fraktor_stream_testkit::testkit::LinearStreamProbe;

static SEED: AtomicU64 = AtomicU64::new(0);

fn next_random() -> u64 {
  let mut seed = SEED.load(Ordering::Relaxed);
  if seed == 0 {
    seed = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0x9E37_79B9, |d| d.as_nanos() as u64) | 1;
  }
  seed ^= seed << 13;
  seed ^= seed >> 7;
  seed ^= seed << 17;
  SEED.store(seed, Ordering::Relaxed);
  seed
}

fn random_bool() -> bool {
  next_random() & 1 == 1
}

fn random_below(bound: usize) -> usize {
  (next_random() % bound as u64) as usize
}

struct Rechunker;

struct RechunkerState {
  buffer: ByteString,
}

impl RechunkerState {
  fn rechunk(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_closed_in(InletId::new(0)) && random_bool() {
      return cx.pull(InletId::new(0)).map_err(StreamError::from_protocol);
    }
    let size = if self.buffer.is_empty() { 0 } else { random_below(self.buffer.len() + 1) };
    let chunk = self.buffer.take(size).compact();
    self.buffer = self.buffer.drop(size).compact();
    cx.push(OutletId::new(0), chunk).map_err(StreamError::from_protocol)?;
    if cx.is_closed_in(InletId::new(0)) && self.buffer.is_empty() {
      cx.complete_stage();
    }
    Ok(())
  }
}

type Shared = Arc<Mutex<RechunkerState>>;

struct RechunkerIn(Shared);
struct RechunkerOut(Shared);

impl InHandler for RechunkerIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let chunk = cx.grab::<ByteString>(InletId::new(0))?;
    let mut state = self.0.lock().unwrap();
    state.buffer = state.buffer.concat(&chunk);
    state.rechunk(cx)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let mut state = self.0.lock().unwrap();
    if state.buffer.is_empty() {
      cx.complete_stage();
      Ok(())
    } else if cx.is_available_out(OutletId::new(0)) {
      state.rechunk(cx)
    } else {
      Ok(())
    }
  }
}

impl OutHandler for RechunkerOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().rechunk(cx)
  }
}

impl TypedFlowStage for Rechunker {
  type In = ByteString;
  type Out = ByteString;
}

impl FlowStage for Rechunker {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let state: Shared = Arc::new(Mutex::new(RechunkerState { buffer: ByteString::empty() }));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_label("rechunker");
    logic.set_in_handler(0, Box::new(RechunkerIn(state.clone())));
    logic.set_out_handler(0, Box::new(RechunkerOut(state)));
    Ok((logic, NotUsed))
  }
}

static RECHUNK: LazyLock<Arc<Rechunker>> = LazyLock::new(|| Arc::new(Rechunker));

fn bytes(text: &str) -> ByteString {
  ByteString::from_string(text)
}

fn simple_lines(delimiter: &str, maximum: i32, allow_truncation: bool) -> Vec<Arc<dyn FlowStage<Mat = NotUsed>>> {
  vec![
    Framing::delimiter(bytes(delimiter), maximum, allow_truncation).unwrap(),
    Arc::new(MapStage::new(|frame: ByteString| frame.decode_string())),
  ]
}

fn run_lines(
  input: Vec<ByteString>,
  stages: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
) -> Result<Vec<String>, StreamError> {
  LinearStreamProbe::<ByteString, String>::from_elements(input, stages).run_to_seq()
}

fn run_bytes(
  input: Vec<ByteString>,
  stages: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
) -> Result<Vec<ByteString>, StreamError> {
  LinearStreamProbe::<ByteString, ByteString>::from_elements(input, stages).run_to_seq()
}

fn assert_framing_error(result: Result<impl Debug, StreamError>) -> StreamError {
  let error = result.expect_err("the stream must fail");
  assert!(error.downcast_ref::<FramingError>().is_some(), "expected FramingException, got {error}");
  error
}

#[test]
fn work_with_various_delimiters_and_test_sequences() {
  let base = ["", "foo", "hello world"];
  for delimiter in ["\n", "\r\n", "FOO"] {
    let delimiter = bytes(delimiter);
    for _ in 1..=5 {
      let mut sequence = Vec::new();
      for prefix in 0..delimiter.len() {
        for s in base {
          sequence.push(delimiter.take(prefix).concat(&bytes(s)));
        }
      }
      let input = sequence.iter().map(|s| s.concat(&delimiter)).collect();
      let result = run_bytes(input, vec![RECHUNK.clone(), Framing::delimiter(delimiter.clone(), 256, false).unwrap()]);
      assert_eq!(result.unwrap(), sequence, "delimiter: {delimiter:?}");
    }
  }
}

#[test]
fn respect_maximum_line_settings() {
  assert_eq!(run_lines(vec![bytes("a\nb\nc\nd\n")], simple_lines("\n", 1, true)).unwrap(), vec!["a", "b", "c", "d"]);
  assert_framing_error(run_lines(vec![bytes("ab\n")], simple_lines("\n", 1, true)));
  assert_framing_error(run_lines(vec![bytes("aaa")], simple_lines("\n", 2, true)));
}

#[test]
fn delimiter_work_with_empty_streams() {
  assert_eq!(run_lines(Vec::new(), simple_lines("\n", 256, true)).unwrap(), Vec::<String>::new());
}

#[test]
fn delimiter_report_truncated_frames() {
  assert_framing_error(run_lines(vec![bytes("I have no end")], simple_lines("\n", 256, false)));
}

#[test]
fn allow_truncated_frames_if_configured_so() {
  assert_eq!(run_lines(vec![bytes("I have no end")], simple_lines("\n", 256, true)).unwrap(), vec!["I have no end"]);
}

#[test]
fn support_simple_framing_adapter() {
  let rechunk = GraphFlow::from_flow_stage::<Rechunker>(RECHUNK.clone());
  let codec = Framing::simple_framing_protocol(1024)
    .atop(BidiFlow::from_flows(rechunk.clone(), rechunk))
    .atop(Framing::simple_framing_protocol(1024).reversed())
    .join(GraphFlow::identity());

  let reference = reference_chunk();
  let input: Vec<_> = (0..100).map(|_| reference.take(random_below(1024))).collect();
  let mut b = GraphDsl::new();
  let (shape, codec_mat) = codec.add_to(&mut b).unwrap();
  b.discard(codec_mat).unwrap();
  let source = b.add(GraphVecSource::new(input.clone()));
  let (target, sink_mat) = b.add_mat(GraphSeqSink::new());
  b.connect(source, shape.inlet()).unwrap();
  b.connect(shape.outlet(), target).unwrap();
  let (mut graph, sink) = b.build(sink_mat).unwrap().materialize(&MaterializationEnv::empty()).unwrap();
  graph.init();
  graph.execute(100_000);
  assert!(graph.is_completed());
  assert_eq!(sink.terminal(), Some(Ok(())));
  assert_eq!(sink.elements(), input);
}

const FRAME_LENGTHS: [usize; 13] = [0, 1, 2, 3, 0xFF, 0x100, 0x101, 0xFFF, 0x1000, 0x1001, 0xFFFF, 0x10000, 0x10001];
const FIELD_LENGTHS: [usize; 4] = [1, 2, 3, 4];
const FIELD_OFFSETS: [usize; 10] = [0, 1, 2, 3, 15, 16, 31, 32, 44, 107];
const BYTE_ORDERS: [ByteOrder; 2] = [ByteOrder::BigEndian, ByteOrder::LittleEndian];

fn reference_chunk() -> ByteString {
  ByteString::from_iterator((0..0x100001).map(|_| (next_random() & 0xFF) as u8))
}

fn encode_complex_frame(
  payload: &ByteString,
  field_length: usize,
  byte_order: ByteOrder,
  offset: &ByteString,
  tail: &ByteString,
) -> ByteString {
  let size = payload.len() as u32;
  let header = match byte_order {
    | ByteOrder::LittleEndian => size.to_le_bytes()[..field_length].to_vec(),
    | ByteOrder::BigEndian => size.to_be_bytes()[4 - field_length..].to_vec(),
  };
  offset.concat(&ByteString::from_array(&header, 0, header.len())).concat(payload).concat(tail)
}

fn encode(payload: &ByteString, field_offset: usize, field_length: usize, byte_order: ByteOrder) -> ByteString {
  let offset = ByteString::from_array(&vec![0; field_offset], 0, field_offset);
  encode_complex_frame(payload, field_length, byte_order, &offset, &ByteString::empty())
}

fn fits(length: usize, field_length: usize) -> bool {
  (length as u64) < (1_u64 << (field_length * 8))
}

#[test]
fn work_with_various_byte_orders_frame_lengths_and_offsets() {
  let reference = reference_chunk();
  for byte_order in BYTE_ORDERS {
    for offset in FIELD_OFFSETS {
      for field_length in FIELD_LENGTHS {
        let frames: Vec<ByteString> = FRAME_LENGTHS
          .iter()
          .filter(|length| fits(**length, field_length))
          .map(|length| encode(&reference.take(*length), offset, field_length, byte_order))
          .collect();
        let result = run_bytes(
          frames.clone(),
          vec![RECHUNK.clone(), Framing::length_field(field_length, offset, i32::MAX, byte_order).unwrap()],
        );
        assert_eq!(
          result.unwrap(),
          frames,
          "byteOrder: {byte_order:?}, fieldOffset: {offset}, fieldLength: {field_length}"
        );
      }
    }
  }
}

#[test]
fn work_with_various_byte_orders_frame_lengths_and_offsets_using_compute_frame_size() {
  let reference = reference_chunk();
  for byte_order in BYTE_ORDERS {
    for field_offset in FIELD_OFFSETS {
      for field_length in FIELD_LENGTHS {
        let compute = move |offset: &[u8], length: i32| -> i32 {
          let without_tail = offset.len() as i32 + field_length as i32 + length;
          if offset.is_empty() {
            without_tail
          } else {
            i32::from(offset[0]) + without_tail
          }
        };
        let frames: Vec<ByteString> = FRAME_LENGTHS
          .iter()
          .filter(|length| fits(**length, field_length))
          .map(|length| {
            let mut offset = vec![0_u8; field_offset];
            if let Some(first) = offset.first_mut() {
              *first = random_below(128) as u8;
            }
            let tail = vec![0_u8; offset.first().map_or(0, |b| usize::from(*b))];
            encode_complex_frame(
              &reference.take(*length),
              field_length,
              byte_order,
              &ByteString::from_array(&offset, 0, offset.len()),
              &ByteString::from_array(&tail, 0, tail.len()),
            )
          })
          .collect();
        let result = run_bytes(
          frames.clone(),
          vec![
            RECHUNK.clone(),
            Framing::length_field_with_compute_frame_size(field_length, field_offset, i32::MAX, byte_order, compute)
              .unwrap(),
          ],
        );
        assert_eq!(
          result.unwrap(),
          frames,
          "byteOrder: {byte_order:?}, fieldOffset: {field_offset}, fieldLength: {field_length}"
        );
      }
    }
  }
}

#[test]
fn length_field_work_with_empty_streams() {
  assert!(run_bytes(Vec::new(), vec![Framing::length_field(4, 0, i32::MAX, ByteOrder::BigEndian).unwrap()])
    .unwrap()
    .is_empty());
}

#[test]
fn work_with_grouped_frames() {
  let group_size = 5;
  let single = encode(&reference_chunk().take(100), 0, 1, ByteOrder::BigEndian);
  let grouped = (0..group_size).fold(ByteString::empty(), |acc, _| acc.concat(&single));
  let mut probe = LinearStreamProbe::<ByteString, ByteString>::manual(
    vec![Framing::length_field(1, 0, i32::MAX, ByteOrder::BigEndian).unwrap()],
    &Attributes::none(),
  );
  probe.request(1).send_next(grouped).send_complete().expect_next(single.clone());
  for _ in 1..group_size {
    probe.request_next(single.clone());
  }
  probe.request(1).expect_complete();
}

#[test]
fn report_oversized_frames() {
  let reference = reference_chunk();
  assert_framing_error(run_bytes(
    vec![encode(&reference.take(100), 0, 1, ByteOrder::BigEndian)],
    vec![Framing::length_field(1, 0, 99, ByteOrder::BigEndian).unwrap()],
  ));
  assert_framing_error(run_bytes(
    vec![encode(&reference.take(100), 49, 1, ByteOrder::BigEndian)],
    vec![Framing::length_field(1, 0, 100, ByteOrder::BigEndian).unwrap()],
  ));
}

#[test]
fn length_field_report_truncated_frames() {
  let reference = reference_chunk();
  for byte_order in BYTE_ORDERS {
    for field_offset in FIELD_OFFSETS {
      for field_length in FIELD_LENGTHS {
        for frame_length in FRAME_LENGTHS.iter().copied().filter(|l| fits(*l, field_length) && *l != 0) {
          let full = encode(&reference.take(frame_length), field_offset, field_length, byte_order);
          let partial = full.drop_right(1);
          let result = run_bytes(
            vec![full, partial],
            vec![RECHUNK.clone(), Framing::length_field(field_length, field_offset, i32::MAX, byte_order).unwrap()],
          );
          assert!(
            result.as_ref().is_err_and(|e| e.downcast_ref::<FramingError>().is_some()),
            "byteOrder: {byte_order:?}, fieldOffset: {field_offset}, fieldLength: {field_length}, frameLength: \
             {frame_length}"
          );
        }
      }
    }
  }
}

#[test]
fn fail_the_stage_on_negative_length_field_values() {
  let bs = ByteString::from_array(&(-4_i32).to_le_bytes(), 0, 4);
  let error = assert_framing_error(run_bytes(
    vec![bs],
    vec![Framing::length_field(4, 0, 1000, ByteOrder::LittleEndian).unwrap()],
  ));
  assert_eq!(error.to_string(), "Decoded frame header reported negative size -4");
}

#[test]
fn ignore_length_field_value_when_provided_compute_frame_size() {
  let mut raw = (0xFF01_0203_u32 as i32).to_le_bytes().to_vec();
  raw.extend_from_slice(&0x0405_0607_i32.to_le_bytes());
  let bs = ByteString::from_array(&raw, 0, raw.len());
  let result = run_bytes(
    vec![bs.clone()],
    vec![Framing::length_field_with_compute_frame_size(4, 0, 1000, ByteOrder::LittleEndian, |_, _| 8).unwrap()],
  );
  assert_eq!(result.unwrap(), vec![bs]);
}

#[test]
fn fail_the_stage_on_compute_frame_size_values_less_than_minimum_chunk_size() {
  let bs = ByteString::from_array(&4_i32.to_le_bytes(), 0, 4);
  let error = assert_framing_error(run_bytes(
    vec![bs],
    vec![Framing::length_field_with_compute_frame_size(4, 0, 1000, ByteOrder::LittleEndian, |_, _| 3).unwrap()],
  ));
  assert_eq!(error.to_string(), "Computed frame size 3 is less than minimum chunk size 4");
}

#[test]
fn let_zero_length_field_values_pass_through() {
  let payload = encode(&ByteString::from_array(&[42], 0, 1), 0, 4, ByteOrder::LittleEndian);
  let empty = encode(&ByteString::empty(), 0, 4, ByteOrder::LittleEndian);
  let input = vec![empty.clone(), payload.clone(), empty.clone()];
  let result = run_bytes(input, vec![Framing::length_field(4, 0, 1000, ByteOrder::LittleEndian).unwrap()]);
  assert_eq!(result.unwrap(), vec![empty.clone(), payload, empty]);
}

#[test]
fn refuse_an_empty_delimiter() {
  let error = Framing::delimiter(ByteString::empty(), 256, true).err().expect("an empty delimiter is refused");
  assert_eq!(
    error.downcast_ref::<IllegalArgumentError>(),
    Some(&IllegalArgumentError::new("delimiter must not be empty"))
  );
}

#[test]
fn refuse_a_length_field_that_is_not_1_to_4_bytes_long() {
  let refusal = IllegalArgumentError::requirement_failed("Length field length must be 1, 2, 3 or 4.");
  for field_length in [0, 5, usize::MAX] {
    for stage in [
      Framing::length_field(field_length, 0, 1000, ByteOrder::BigEndian),
      Framing::length_field_with_compute_frame_size(field_length, 0, 1000, ByteOrder::BigEndian, |_, length| length),
    ] {
      let error = stage.err().expect("the field length is refused");
      assert_eq!(error.downcast_ref::<IllegalArgumentError>(), Some(&refusal), "fieldLength: {field_length}");
    }
  }
}
