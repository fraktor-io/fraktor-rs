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

//! The messages that name a substream (#3622), on streams that run in an actor system:
//! `FlowPrefixAndTailSpec.scala:101-122` and `:124-144`, and the same errors of the other stages that
//! hand out a substream. `:119` looks for the spec class in a JVM stack trace, which a Rust error has not.

extern crate fraktor_actor;

#[expect(dead_code, reason = "the integration tests use the other ways to start the system")]
mod stream_system;

use std::{
  env,
  future::ready,
  num::NonZeroUsize,
  sync::{Arc, Mutex},
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::{
  async_map::StageFuture,
  kernel::{
    attributes::{StreamAttributes, SubscriptionTimeoutMode},
    dsl::{Flow, Sink, Source},
    error::{StreamError, SubscriptionTimeoutError},
    graph_ops::{GraphFragment, GraphStage},
    operators::{
      flatten::{FlattenStage, FlattenSubSource},
      lazy_future_unfold::{EagerFutureSink, EagerInnerSink},
      FlowStage, SinkStage, SourceStage, TypedFlowStage,
    },
    shape::{Inlet, Outlet},
    stage::{CreateContext, OutHandler, StageContext, StageLogic},
    substream::{
      prefix_and_tail::PrefixAndTailStage, sink::SubSink, source::SubSource, GroupByStage, SplitStage,
      SubstreamMaterializedTwiceError,
    },
    traversal::NotUsed,
  },
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};

use stream_system::StreamSystem;

const TIMEOUT_MILLIS: u64 = 300;

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|value| value.trim().parse::<f64>().ok());
  duration.mul_f64(factor.filter(|factor| factor.is_finite()).map_or(1.0, |factor| factor.max(1.0)))
}

/// Polls `probe` until it returns a value.
fn await_some<T>(what: &str, mut probe: impl FnMut() -> Option<T>) -> T {
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  loop {
    if let Some(value) = probe() {
      return value;
    }
    assert!(Instant::now() < deadline, "timed out waiting for {what}");
    sleep(dilated(Duration::from_millis(1)));
  }
}

/// Gives a source stage the outlet that a graph needs.
struct SourceOf<S>(S);

impl<S: SourceStage> GraphStage for SourceOf<S> {
  type Mat = S::Mat;
  type Shape = Outlet<i32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Outlet<i32> {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _ins: Vec<usize>,
    outs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, S::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(outs[0], cx)
  }
}

/// Gives a sink stage the inlet that a graph needs.
struct SinkOf<S>(S);

impl<S: SinkStage> GraphStage for SinkOf<S> {
  type Mat = S::Mat;
  type Shape = Inlet<i32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Inlet<i32> {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    _outs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, S::Mat), StreamError> {
    self.0.create_logic_and_materialized_value(ins[0], cx)
  }
}

/// `Flow[Int].prefixAndTail(1)`.
struct PrefixAndTail;

impl FlowStage for PrefixAndTail {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let (registry, id) = (cx.env().timers().expect("stage timers"), cx.stage_id().expect("a stage id"));
    let stage = PrefixAndTailStage::<i32>::new(1);
    Ok((stage.build_stage_logic(id, in_conn, out_conn, registry, cx.inherited())?, NotUsed))
  }
}

impl TypedFlowStage for PrefixAndTail {
  type In = i32;
  type Out = (Vec<i32>, SubSource<i32>);
}

/// Runs `sub` into a probe.
fn run_substream(sub: &SubSource<i32>, system: &StreamSystem) -> Arc<TestSubscriber<i32>> {
  Source::from_graph(GraphFragment::from_stage(SourceOf(sub.clone())))
    .run_with(&TestSink::probe(), system)
    .expect("the substream runs")
}

/// Runs `sub`, which fails at once (`expectSubscriptionAndError`).
fn failure_of(sub: &SubSource<i32>, system: &StreamSystem) -> StreamError {
  let probe = run_substream(sub, system);
  probe.expect_subscription();
  probe.expect_error()
}

/// `Source(1 to last).prefixAndTail(1)` with the tail that it hands out.
fn prefix_and_tail(last: i32, system: &StreamSystem) -> SubSource<i32> {
  let probe = Source::from_vec((1..=last).collect())
    .via_stage(PrefixAndTail)
    .run_with(&TestSink::probe(), system)
    .expect("the stream runs");
  let (prefix, tail) = probe.request(1).expect_next_pf(|(prefix, tail)| Some((prefix.clone(), tail.clone())));
  assert_eq!(prefix, vec![1]);
  tail
}

/// The message of a second materialization of `sub`, whose first one stays intact.
fn message_of_second_source(sub: &SubSource<i32>, system: &StreamSystem) -> String {
  let _first = run_substream(sub, system).expect_subscription();
  let error = failure_of(sub, system);
  assert!(error.downcast_ref::<SubstreamMaterializedTwiceError>().is_some(), "{error}");
  error.to_string()
}

#[test]
fn throw_if_tail_is_attempted_to_be_materialized_twice() {
  let system = StreamSystem::start();
  let tail = prefix_and_tail(3, &system);

  let first = run_substream(&tail, &system);
  first.request(1).expect_next(2);

  let error = failure_of(&tail, &system);
  assert_eq!(error.to_string(), "Substream Source(TailSource) cannot be materialized more than once");

  first.request(1).expect_next(3).expect_complete();
}

#[test]
fn signal_error_if_substream_has_been_not_subscribed_in_time() {
  let system = StreamSystem::with_stream_attributes(
    StreamAttributes::defaults()
      .with_subscription_timeout_mode(SubscriptionTimeoutMode::Cancel)
      .with_subscription_timeout_millis(TIMEOUT_MILLIS),
  );
  let tail = prefix_and_tail(2, &system);
  sleep(dilated(Duration::from_secs(1)));

  let error = failure_of(&tail, &system);
  assert!(error.downcast_ref::<SubscriptionTimeoutError>().is_some(), "{error}");
  assert_eq!(error.to_string(), "Substream Source(TailSource) has not been materialized in 300 milliseconds");
}

/// `Split`, `StreamOfStreams.scala:665`.
#[test]
fn a_split_substream_is_named_split_source() {
  let system = StreamSystem::start();
  let probe = Source::from_vec(vec![1, 2])
    .via_stage(SplitStage::when(|_: &i32| Ok(false)))
    .run_with(&TestSink::probe(), &system)
    .expect("the stream runs");
  let sub = probe.request(1).expect_next_pf(|sub| Some(sub.clone()));
  assert_eq!(
    message_of_second_source(&sub, &system),
    "Substream Source(SplitSource) cannot be materialized more than once"
  );
}

/// `GroupBy` numbers its substreams from 1, `StreamOfStreams.scala:408`, `:414`, `:497`.
#[test]
fn a_group_by_substream_is_named_with_its_number() {
  let system = StreamSystem::start();
  let two = NonZeroUsize::new(2).expect("not zero");
  let probe = Source::from_vec(vec![10, 20])
    .via_stage(GroupByStage::new(two, |element: &i32| Ok(*element)))
    .run_with(&TestSink::probe(), &system)
    .expect("the stream runs");
  probe.request(2);
  for number in 1..=2 {
    let sub = probe.expect_next_pf(|sub| Some(sub.clone()));
    // The first element of a substream has to leave before the stage takes the next one.
    let first = run_substream(&sub, &system);
    first.request(1).expect_next(number * 10);
    let error = failure_of(&sub, &system);
    assert_eq!(
      error.to_string(),
      format!("Substream Source(GroupBySource {number}) cannot be materialized more than once")
    );
  }
}

/// `EagerFutureSink`, `Sinks.scala:704`.
#[test]
fn the_source_of_an_eager_future_sink_is_named_after_it() {
  let system = StreamSystem::start();
  let stage = EagerFutureSink::new(|| -> StageFuture<EagerInnerSink<i32, SubSource<i32>>> {
    Box::pin(ready(Ok(Box::new(|sub| sub) as EagerInnerSink<i32, SubSource<i32>>)))
  });
  let sink = Sink::from_graph(GraphFragment::from_stage(SinkOf(stage)));
  let value = Source::maybe().run_with(&sink, &system).expect("the stream runs");
  let sub = await_some("the inner sink", || value.value()).expect("the future succeeds");
  assert_eq!(
    message_of_second_source(&sub, &system),
    "Substream Source(EagerFutureSink) cannot be materialized more than once"
  );
}

type Shared<T> = Arc<Mutex<Option<T>>>;

/// Offers nothing, and keeps the cause with which its downstream cancels.
struct KeepsCause(Shared<StreamError>);

impl OutHandler for KeepsCause {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    *self.0.lock().expect("cause") = cause;
    cx.complete_stage();
    Ok(())
  }
}

impl SourceStage for KeepsCause {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    out_conn: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_out_handler(0, Box::new(Self(self.0.clone())));
    Ok((logic, NotUsed))
  }
}

/// Runs a source that offers nothing into `sub`, and returns the slot for the cause of a cancellation.
fn run_into_substream(sub: &SubSink<i32>, system: &StreamSystem) -> Shared<StreamError> {
  let cause = Shared::default();
  let sink = Sink::from_graph(GraphFragment::from_stage(SinkOf(sub.clone())));
  Source::from_graph(GraphFragment::from_stage(SourceOf(KeepsCause(cause.clone()))))
    .run_with(&sink, system)
    .expect("the substream runs");
  cause
}

/// `SubSink`, `StreamOfStreams.scala:885-886`, with the names of `FlattenMerge` (`:215`) and of
/// `FlattenConcat` (`FlattenConcat.scala:226`).
#[test]
fn the_sink_of_a_flattened_source_is_named_after_its_operator() {
  let one = NonZeroUsize::MIN;
  for (stage, name) in
    [(FlattenStage::<i32>::merge(one), "FlattenMergeSink"), (FlattenStage::concat(one), "FlattenConcatSink")]
  {
    let system = StreamSystem::start();
    let handed_out: Shared<SubSink<i32>> = Shared::default();
    let slot = handed_out.clone();
    let binder = Flow::from_function(move |_: i32| -> FlattenSubSource<i32> {
      let slot = slot.clone();
      Box::new(move |sub| {
        *slot.lock().expect("sink") = Some(sub);
        Ok(())
      })
    });
    let probe = Source::from_vec(vec![1])
      .via(binder)
      .via_stage(stage)
      .run_with(&TestSink::probe(), &system)
      .expect("the stream runs");
    probe.request(1);
    let sub = await_some("the sink of the inner source", || handed_out.lock().expect("sink").take());

    let first = run_into_substream(&sub, &system);
    let second = run_into_substream(&sub, &system);
    let error = await_some("the cancellation", || second.lock().expect("cause").take());
    assert!(error.downcast_ref::<SubstreamMaterializedTwiceError>().is_some(), "{error}");
    assert_eq!(error.to_string(), format!("Substream Sink({name}) cannot be materialized more than once"));
    assert!(first.lock().expect("cause").is_none(), "the first materialization goes on");
  }
}
