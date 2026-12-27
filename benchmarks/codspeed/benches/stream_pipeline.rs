// SPDX-License-Identifier: Apache-2.0

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicU64, Ordering},
  Arc,
};

use codspeed_criterion_compat::{criterion_group, criterion_main, Criterion, Throughput};
use fraktor_actor_kernel::kernel::bytes::{byte_iterator::ByteOrder, byte_string::ByteString};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  framing::{LengthFieldFramingStage, SimpleFramingProtocolEncoderStage},
  graph_ops::{
    junction::{Balance, Broadcast, Merge},
    GraphDsl, GraphStage, TypedFlow,
  },
  operators::MapStage,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};

const ELEMENTS: u64 = 1_000;
const FRAMING_MESSAGES: u64 = 256;
const FRAMING_PAYLOAD_BYTES: usize = 64;
const FRAMING_HEADER_BYTES: u64 = 4;
const EVENT_LIMIT: usize = 1_024;

#[derive(Clone)]
struct RangeSource(u64);

struct RangeOut {
  next: u64,
  end: u64,
}

impl OutHandler for RangeOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.next == self.end {
      cx.complete(OutletId::new(0));
      return Ok(());
    }
    let value = self.next;
    self.next += 1;
    cx.push(OutletId::new(0), value).map_err(StreamError::from_protocol)
  }
}

impl GraphStage for RangeSource {
  type Mat = ();
  type Shape = Outlet<u64>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_out_handler(0, Box::new(RangeOut { next: 0, end: self.0 }));
    Ok((logic, ()))
  }
}

#[derive(Clone)]
struct SumSink;

struct SumIn {
  sum: u64,
  result: Arc<AtomicU64>,
}

impl InHandler for SumIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.sum += cx.grab::<u64>(InletId::new(0))?;
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.result.store(self.sum, Ordering::Relaxed);
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for SumSink {
  type Mat = Arc<AtomicU64>;
  type Shape = Inlet<u64>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let result = Arc::new(AtomicU64::new(u64::MAX));
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_in_handler(0, Box::new(SumIn { sum: 0, result: result.clone() }));
    Ok((logic, result))
  }
}

fn fused_map_fold(c: &mut Criterion) {
  let mut b = GraphDsl::new();
  let source = b.add(RangeSource(ELEMENTS));
  let double = b.add(TypedFlow::new(MapStage::new(|x: u64| x * 2)));
  let increment = b.add(TypedFlow::new(MapStage::new(|x: u64| x + 1)));
  let (sink, sum) = b.add_mat(SumSink);
  b.connect(source, double.inlet()).expect("connect source");
  b.connect(double.outlet(), increment.inlet()).expect("connect maps");
  b.connect(increment.outlet(), sink).expect("connect sink");
  let graph = b.build(sum).expect("closed graph");
  let env = MaterializationEnv::empty();
  let expected = ELEMENTS * (ELEMENTS - 1) + ELEMENTS;

  let mut group = c.benchmark_group("stream_pipeline");
  group.throughput(Throughput::Elements(ELEMENTS));
  group.bench_function("map_map_fold_1000", |bencher| {
    bencher.iter(|| {
      let (mut interpreter, sum) = graph.materialize(&env).expect("materialize");
      interpreter.init();
      while !interpreter.is_completed() {
        assert!(interpreter.execute(EVENT_LIMIT) > 0, "interpreter stalled before completion");
      }
      assert_eq!(sum.load(Ordering::Relaxed), expected, "fold saw every mapped element");
    });
  });
  group.finish();
}

#[derive(Clone)]
struct ByteChunkSource {
  count: u64,
  payload: ByteString,
}

struct ByteChunkOut {
  remaining: u64,
  payload: ByteString,
}

impl OutHandler for ByteChunkOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.remaining == 0 {
      cx.complete(OutletId::new(0));
      return Ok(());
    }
    self.remaining -= 1;
    cx.push(OutletId::new(0), self.payload.clone()).map_err(StreamError::from_protocol)
  }
}

impl GraphStage for ByteChunkSource {
  type Mat = ();
  type Shape = Outlet<ByteString>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_out_handler(0, Box::new(ByteChunkOut { remaining: self.count, payload: self.payload.clone() }));
    Ok((logic, ()))
  }
}

#[derive(Clone)]
struct FramedCountSink;

struct FramedCountIn {
  frames: u64,
  bytes: u64,
  result: Arc<(AtomicU64, AtomicU64)>,
}

impl InHandler for FramedCountIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let frame = cx.grab::<ByteString>(InletId::new(0))?;
    self.frames += 1;
    self.bytes += frame.len() as u64;
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.result.0.store(self.frames, Ordering::Relaxed);
    self.result.1.store(self.bytes, Ordering::Relaxed);
    cx.complete_stage();
    Ok(())
  }
}

impl GraphStage for FramedCountSink {
  type Mat = Arc<(AtomicU64, AtomicU64)>;
  type Shape = Inlet<ByteString>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inputs: Vec<usize>,
    outputs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let result = Arc::new((AtomicU64::new(0), AtomicU64::new(0)));
    let mut logic = StageLogic::new(inputs, outputs);
    logic.set_pre_start(|cx| cx.pull(InletId::new(0)).map_err(StreamError::from_protocol));
    logic.set_in_handler(0, Box::new(FramedCountIn { frames: 0, bytes: 0, result: result.clone() }));
    Ok((logic, result))
  }
}

fn broadcast_merge(c: &mut Criterion) {
  let mut b = GraphDsl::new();
  let source = b.add(RangeSource(ELEMENTS));
  let broadcast = b.add(Broadcast::<u64>::new(2, false).expect("valid broadcast"));
  let left = b.add(TypedFlow::new(MapStage::new(|x: u64| x * 2)));
  let right = b.add(TypedFlow::new(MapStage::new(|x: u64| x + 1)));
  let merge = b.add(Merge::<u64>::new(2, false).expect("valid merge"));
  let (sink, sum) = b.add_mat(SumSink);
  b.connect(source, broadcast.inlet()).expect("connect source to broadcast");
  b.connect(broadcast.out(0), left.inlet()).expect("connect broadcast left");
  b.connect(broadcast.out(1), right.inlet()).expect("connect broadcast right");
  b.connect(left.outlet(), merge.in_port(0)).expect("connect left to merge");
  b.connect(right.outlet(), merge.in_port(1)).expect("connect right to merge");
  b.connect(merge.outlet(), sink).expect("connect merge to sink");
  let graph = b.build(sum).expect("closed broadcast/merge graph");
  let env = MaterializationEnv::empty();
  let expected = ELEMENTS * (ELEMENTS - 1) + (ELEMENTS * (ELEMENTS - 1) / 2 + ELEMENTS);

  let mut group = c.benchmark_group("stream_pipeline");
  group.throughput(Throughput::Elements(ELEMENTS * 2));
  group.bench_function("broadcast_merge_1000", |bencher| {
    bencher.iter(|| {
      let (mut interpreter, sum) = graph.materialize(&env).expect("materialize broadcast/merge");
      interpreter.init();
      while !interpreter.is_completed() {
        assert!(interpreter.execute(EVENT_LIMIT) > 0, "broadcast/merge interpreter stalled");
      }
      assert_eq!(sum.load(Ordering::Relaxed), expected, "broadcast/merge saw every element");
    });
  });
  group.finish();
}

fn balance_merge(c: &mut Criterion) {
  let mut b = GraphDsl::new();
  let source = b.add(RangeSource(ELEMENTS));
  let balance = b.add(Balance::<u64>::new(2, false).expect("valid balance"));
  let left = b.add(TypedFlow::new(MapStage::new(|x: u64| x + 1)));
  let right = b.add(TypedFlow::new(MapStage::new(|x: u64| x + 1)));
  let merge = b.add(Merge::<u64>::new(2, false).expect("valid merge"));
  let (sink, sum) = b.add_mat(SumSink);
  b.connect(source, balance.inlet()).expect("connect source to balance");
  b.connect(balance.out(0), left.inlet()).expect("connect balance left");
  b.connect(balance.out(1), right.inlet()).expect("connect balance right");
  b.connect(left.outlet(), merge.in_port(0)).expect("connect left to merge");
  b.connect(right.outlet(), merge.in_port(1)).expect("connect right to merge");
  b.connect(merge.outlet(), sink).expect("connect merge to sink");
  let graph = b.build(sum).expect("closed balance/merge graph");
  let env = MaterializationEnv::empty();
  let expected = ELEMENTS * (ELEMENTS - 1) / 2 + ELEMENTS;

  let mut group = c.benchmark_group("stream_pipeline");
  group.throughput(Throughput::Elements(ELEMENTS));
  group.bench_function("balance_merge_1000", |bencher| {
    bencher.iter(|| {
      let (mut interpreter, sum) = graph.materialize(&env).expect("materialize balance/merge");
      interpreter.init();
      while !interpreter.is_completed() {
        assert!(interpreter.execute(EVENT_LIMIT) > 0, "balance/merge interpreter stalled");
      }
      assert_eq!(sum.load(Ordering::Relaxed), expected, "balance/merge saw every element");
    });
  });
  group.finish();
}

fn length_field_framing(c: &mut Criterion) {
  let payload = ByteString::from_array(&[0x5A; FRAMING_PAYLOAD_BYTES], 0, FRAMING_PAYLOAD_BYTES);
  let mut b = GraphDsl::new();
  let source = b.add(ByteChunkSource { count: FRAMING_MESSAGES, payload });
  let encoder = b.add(TypedFlow::new(SimpleFramingProtocolEncoderStage::new(1024)));
  let framing = LengthFieldFramingStage::new(4, 0, 1024, ByteOrder::BigEndian).expect("a length field of 4 bytes");
  let decoder = b.add(TypedFlow::new(framing));
  let (sink, counts) = b.add_mat(FramedCountSink);
  b.connect(source, encoder.inlet()).expect("connect source to framing encoder");
  b.connect(encoder.outlet(), decoder.inlet()).expect("connect encoder to length-field decoder");
  b.connect(decoder.outlet(), sink).expect("connect decoder to sink");
  let graph = b.build(counts).expect("closed framing graph");
  let env = MaterializationEnv::empty();
  let expected_bytes = FRAMING_MESSAGES * (FRAMING_HEADER_BYTES + FRAMING_PAYLOAD_BYTES as u64);

  let mut group = c.benchmark_group("stream_pipeline");
  group.throughput(Throughput::Elements(FRAMING_MESSAGES));
  group.bench_function("length_field_framing_256", |bencher| {
    bencher.iter(|| {
      let (mut interpreter, counts) = graph.materialize(&env).expect("materialize framing graph");
      interpreter.init();
      while !interpreter.is_completed() {
        assert!(interpreter.execute(EVENT_LIMIT) > 0, "framing interpreter stalled");
      }
      assert_eq!(
        (counts.0.load(Ordering::Relaxed), counts.1.load(Ordering::Relaxed)),
        (FRAMING_MESSAGES, expected_bytes),
        "framing round-tripped every frame",
      );
    });
  });
  group.finish();
}

criterion_group!(benches, fused_map_fold, broadcast_merge, balance_merge, length_field_framing);
criterion_main!(benches);
