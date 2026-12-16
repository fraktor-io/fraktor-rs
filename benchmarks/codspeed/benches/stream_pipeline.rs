// SPDX-License-Identifier: Apache-2.0

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicU64, Ordering},
  Arc,
};

use codspeed_criterion_compat::{criterion_group, criterion_main, Criterion, Throughput};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage, Inlet, Outlet, TypedFlow},
  operators::MapStage,
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};

const ELEMENTS: u64 = 1_000;
const EVENT_LIMIT: usize = 1_024;

#[derive(Clone)]
struct RangeSource(u64);

struct RangeOut {
  next: u64,
  end:  u64,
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
  sum:    u64,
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

criterion_group!(benches, fused_map_fold);
criterion_main!(benches);
