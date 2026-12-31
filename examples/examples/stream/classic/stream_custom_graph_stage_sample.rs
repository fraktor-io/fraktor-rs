// SPDX-License-Identifier: Apache-2.0

//! Custom `StageLogic` (`InHandler` / `OutHandler`) executed inside `GraphInterpreter`.
//!
//! Teaches:
//! - Implementing custom source, stateful filter-and-running-sum, and sink handlers via `InHandler`
//!   and `OutHandler`
//! - Registering `pre_start` and `post_stop` lifecycle hooks on `StageLogic`
//! - Wiring stages with `Connection` and driving execution with `GraphInterpreter::init`,
//!   `execute`, and `finish`
//! - Decoupling upstream completion from downstream demand using `DetacherLogic`
//!
//! Pekko v2.0.0:
//! - `docs/src/test/scala/docs/stream/customization/CustomLinearProcessingSpec.scala`
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_custom_graph_stage_sample`

extern crate fraktor_actor;

use std::{
  io::{self, Write},
  sync::{Arc, Mutex},
};

use fraktor_examples::run_example;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  fusing::DetacherLogic,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};

struct RangeSourceOut {
  outlet: OutletId,
  next: i32,
  end_inclusive: i32,
}

impl OutHandler for RangeSourceOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.next <= self.end_inclusive {
      let value = self.next;
      self.next += 1;
      cx.push(self.outlet, value).map_err(|err| StreamError::from_message(format!("source push failed: {err:?}")))?;
    } else {
      cx.complete(self.outlet);
    }
    Ok(())
  }
}

struct EvenRunningSumIn {
  inlet: InletId,
  outlet: OutletId,
  running_sum: i32,
}

impl InHandler for EvenRunningSumIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value: i32 = cx.grab(self.inlet)?;
    if value % 2 == 0 {
      self.running_sum += value;
      cx.push(self.outlet, (value, self.running_sum))
        .map_err(|err| StreamError::from_message(format!("filter-sum push failed: {err:?}")))?;
    } else {
      cx.pull(self.inlet).map_err(|err| StreamError::from_message(format!("filter-sum re-pull failed: {err:?}")))?;
    }
    Ok(())
  }
}

struct ForwardPullOut {
  inlet: InletId,
}

impl OutHandler for ForwardPullOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(self.inlet).map_err(|err| StreamError::from_message(format!("forward pull failed: {err:?}")))
  }
}

struct PairCollectorIn {
  inlet: InletId,
  collected: Arc<Mutex<Vec<(i32, i32)>>>,
}

impl InHandler for PairCollectorIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let pair: (i32, i32) = cx.grab(self.inlet)?;
    if let Ok(mut guard) = self.collected.lock() {
      guard.push(pair);
    }
    cx.pull(self.inlet).map_err(|err| StreamError::from_message(format!("sink pull failed: {err:?}")))
  }
}

fn build_custom_pipeline(
  collected: Arc<Mutex<Vec<(i32, i32)>>>,
  lifecycle: Arc<Mutex<Vec<&'static str>>>,
) -> GraphInterpreter {
  let mut source = StageLogic::new(Vec::new(), vec![0]);
  source.set_label("range-1..=6");
  source.set_out_handler(0, Box::new(RangeSourceOut { outlet: OutletId::new(0), next: 1, end_inclusive: 6 }));

  let mut filter_sum = StageLogic::new(vec![0], vec![1]);
  filter_sum.set_label("even-running-sum");
  let pre_log = Arc::clone(&lifecycle);
  filter_sum.set_pre_start(move |_cx| {
    if let Ok(mut guard) = pre_log.lock() {
      guard.push("filter-sum:pre_start");
    }
    Ok(())
  });
  let post_log = Arc::clone(&lifecycle);
  filter_sum.set_post_stop(move || {
    if let Ok(mut guard) = post_log.lock() {
      guard.push("filter-sum:post_stop");
    }
  });
  filter_sum
    .set_in_handler(0, Box::new(EvenRunningSumIn { inlet: InletId::new(0), outlet: OutletId::new(0), running_sum: 0 }));
  filter_sum.set_out_handler(0, Box::new(ForwardPullOut { inlet: InletId::new(0) }));

  let mut sink = StageLogic::new(vec![1], Vec::new());
  sink.set_label("pair-sink");
  sink.set_pre_start(|cx| {
    cx.pull(InletId::new(0)).map_err(|err| StreamError::from_message(format!("sink initial pull failed: {err:?}")))
  });
  sink.set_in_handler(0, Box::new(PairCollectorIn { inlet: InletId::new(0), collected }));

  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
  GraphInterpreter::new(vec![source, filter_sum, sink], connections)
}

fn run_custom_stage_pipeline(out: &mut dyn Write) -> io::Result<()> {
  let collected = Arc::new(Mutex::new(Vec::new()));
  let lifecycle = Arc::new(Mutex::new(Vec::new()));

  let mut interpreter = build_custom_pipeline(Arc::clone(&collected), Arc::clone(&lifecycle));
  interpreter.init();
  let before_snapshot = interpreter.to_snapshot();
  writeln!(
    out,
    "before-exec: running_stages={} suspended={}",
    before_snapshot.running_stages, before_snapshot.is_suspended
  )?;

  let processed = interpreter.execute(64);
  let completed = interpreter.is_completed();
  let filter_counts = (interpreter.stage(1).pre_start_count(), interpreter.stage(1).post_stop_count());
  interpreter.finish();

  let pairs = collected.lock().map_or_else(|_| Vec::new(), |guard| guard.clone());
  let hooks = lifecycle.lock().map_or_else(|_| Vec::new(), |guard| guard.clone());
  writeln!(out, "after-exec: processed={processed} completed={completed} filter_counts={filter_counts:?}")?;
  writeln!(out, "collected: {pairs:?}")?;
  writeln!(out, "lifecycle: {hooks:?}")
}

/// Completes together with its only element.
struct SingleSourceOut {
  outlet: OutletId,
  element: i32,
}

impl OutHandler for SingleSourceOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(self.outlet, self.element)
      .map_err(|err| StreamError::from_message(format!("source push failed: {err:?}")))?;
    cx.complete(self.outlet);
    Ok(())
  }
}

struct LastElementIn {
  inlet: InletId,
  delivered: Arc<Mutex<Option<i32>>>,
}

impl InHandler for LastElementIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value = cx.grab(self.inlet)?;
    if let Ok(mut guard) = self.delivered.lock() {
      *guard = Some(value);
    }
    Ok(())
  }
}

fn run_detacher_demo(out: &mut dyn Write) -> io::Result<()> {
  let delivered = Arc::new(Mutex::new(None));
  let mut source = StageLogic::new(Vec::new(), vec![0]);
  source.set_out_handler(0, Box::new(SingleSourceOut { outlet: OutletId::new(0), element: 100 }));
  let detacher = DetacherLogic::<i32>::new(InletId::new(0), OutletId::new(0));
  let mut sink = StageLogic::new(vec![1], Vec::new());
  sink.set_in_handler(0, Box::new(LastElementIn { inlet: InletId::new(0), delivered: Arc::clone(&delivered) }));

  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
  let mut interpreter = GraphInterpreter::new(vec![source, detacher.build_stage_logic(0, 1), sink], connections);
  interpreter.init();
  // The detacher asks at once, so its upstream has completed before the sink asks.
  interpreter.execute(16);
  let before_pull = (detacher.is_holding(), detacher.is_upstream_finished(), detacher.is_completed());

  interpreter
    .with_stage_context(2, |cx| cx.pull(InletId::new(0)))
    .ok_or_else(|| io::Error::other("the sink has stopped"))?
    .map_err(|err| io::Error::other(format!("sink pull failed: {err:?}")))?;
  interpreter.execute(16);
  interpreter.finish();
  let delivered = delivered.lock().map_or(None, |guard| *guard);
  let after_pull = (detacher.is_holding(), detacher.is_upstream_finished(), detacher.is_completed());
  writeln!(out, "detacher: before_pull={before_pull:?} delivered={delivered:?} after_pull={after_pull:?}")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  run_custom_stage_pipeline(out)?;
  run_detacher_demo(out)
}

fn main() -> io::Result<()> {
  run_example(run)
}
