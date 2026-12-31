// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which supervision strategy an operator inside a `group_by` substream sees. `SubFlow::to` runs each
//! substream with `runWith` on the plain materializer (`Flow.scala:2732-2734`), so the attributes of
//! the enclosing graph do not reach it. `merge_substreams` passes them on
//! (`StreamOfStreams.scala:229-230`), beneath those of the sub-flow
//! (`PhasedFusingActorMaterializer.scala:567-568`).
//!
//! `to` calls `runWith` in the function of a `Sink.foreach` (`Flow.scala:2732-2734`), which is a `map`
//! (`Sink.scala:343-344`). A sink that cannot be materialized is therefore a failure of that `map`, and
//! the strategy of the enclosing graph decides about it (`Ops.scala:68-80`).

extern crate fraktor_actor;

mod support {
  mod test_system;
  mod test_time;

  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  error::Error,
  fmt,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_domain::supervision::SupervisionDirective;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Subscriber, Subscription},
  dsl::{Flow, RunnableGraph, Sink, Source, SubFlow},
  error::StreamError,
  graph_ops::{GraphDsl, GraphFlow, GraphFragment, GraphStage},
  materializer::StreamMaterializer,
  operators::{sink::ForeachSink, MapStage, SinkStage},
  shape::Inlet,
  stage::{CreateContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use support::{TestSystem, TestTime};

const FAILING: i32 = 2;

#[derive(Debug)]
struct Boom;

impl fmt::Display for Boom {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the operator inside the substream failed")
  }
}

impl Error for Boom {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
  Completed,
  Boom,
}

#[derive(Default)]
struct Seen {
  items: Vec<i32>,
  end: Option<End>,
}

/// Requests everything and keeps what arrives.
#[derive(Clone, Default)]
struct Collector(Arc<Mutex<Seen>>);

impl Collector {
  fn sink(&self) -> Sink<i32, NotUsed> {
    Sink::from_subscriber(Arc::new(self.clone()))
  }
}

impl Subscriber<i32> for Collector {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(i64::MAX)
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.0.lock().expect("seen").items.push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    assert!(error.downcast_ref::<Boom>().is_some(), "unexpected error: {error}");
    self.0.lock().expect("seen").end = Some(End::Boom);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.0.lock().expect("seen").end = Some(End::Completed);
    Ok(())
  }
}

fn resuming() -> Attributes {
  Attributes::supervision_strategy(SupervisionDecider::resuming())
}

fn stopping() -> Attributes {
  Attributes::supervision_strategy(SupervisionDecider::stopping())
}

fn numbers() -> Source<i32, NotUsed> {
  Source::from_vec(vec![1, FAILING, 3])
}

/// Adds an operator that fails on [`FAILING`] to each substream, with `nested` as its attributes.
fn fallible<P>(sub: SubFlow<P, i32, i32>, nested: Attributes) -> SubFlow<P, i32, i32> {
  sub.via_stage(MapStage::try_new(|elem| if elem == FAILING { Err(Boom) } else { Ok(elem) })).add_attributes(nested)
}

type Build = fn(Attributes, &Collector) -> RunnableGraph<NotUsed>;

/// `group_by(...).via(fallible).to(sink)` on each of the three types that have `group_by`.
const TO_SINK: [(&str, Build); 3] = [
  ("Source", |nested, seen| fallible(numbers().group_by(1, |_| 0, false), nested).to(seen.sink())),
  ("Flow", |nested, seen| {
    let flow = Flow::<i32, i32, NotUsed>::from_graph(GraphFlow::identity());
    numbers().to(fallible(flow.group_by(1, |_| 0, false), nested).to(seen.sink()))
  }),
  ("PortOps", |nested, seen| {
    let mut builder = GraphDsl::new();
    let (outlet, value) = numbers().graph().add_to(&mut builder).expect("add the source");
    let sub = builder.from(outlet).group_by(1, |_| 0, false).expect("wire group_by");
    fallible(sub, nested).to(seen.sink()).expect("wire the sink");
    RunnableGraph::from_graph(builder.build(value).expect("a closed graph"))
  }),
];

/// `group_by(...).via(fallible).merge_substreams().to(sink)` on the same three types.
const MERGED: [(&str, Build); 3] = [
  ("Source", |nested, seen| fallible(numbers().group_by(1, |_| 0, false), nested).merge_substreams().to(seen.sink())),
  ("Flow", |nested, seen| {
    let flow = Flow::<i32, i32, NotUsed>::from_graph(GraphFlow::identity());
    numbers().via(fallible(flow.group_by(1, |_| 0, false), nested).merge_substreams()).to(seen.sink())
  }),
  ("PortOps", |nested, seen| {
    let mut builder = GraphDsl::new();
    let (outlet, value) = numbers().graph().add_to(&mut builder).expect("add the source");
    let (inlet, sink_value) = seen.sink().graph().add_to(&mut builder).expect("add the sink");
    builder.discard(sink_value).expect("discard the value of the sink");
    let sub = builder.from(outlet).group_by(1, |_| 0, false).expect("wire group_by");
    fallible(sub, nested).merge_substreams().expect("merge").to(inlet).expect("wire the sink");
    RunnableGraph::from_graph(builder.build(value).expect("a closed graph"))
  }),
];

/// Runs each graph with `enclosing` as its attributes, and checks what the sink has seen at its end.
fn check(builds: [(&str, Build); 3], enclosing: &Attributes, nested: &Attributes, items: &[i32], end: End) {
  for (front, build) in builds {
    let (mut system, supervisor) = TestSystem::start("sub-flow-supervision");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let seen = Collector::default();
    build(nested.clone(), &seen).with_attributes(enclosing.clone()).run(&materializer).expect("runs");
    let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
    while seen.0.lock().expect("seen").end.is_none() && Instant::now() < deadline {
      system.run_until_idle();
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
    let seen = seen.0.lock().expect("seen");
    assert_eq!((seen.items.as_slice(), seen.end), (items, Some(end)), "{front}");
  }
}

#[test]
fn to_sink_does_not_carry_the_enclosing_supervision_into_substreams() {
  check(TO_SINK, &resuming(), &Attributes::none(), &[1], End::Boom);
}

#[test]
fn to_sink_keeps_the_supervision_of_the_sub_flow() {
  check(TO_SINK, &stopping(), &resuming(), &[1, 3], End::Completed);
}

#[test]
fn merge_substreams_carries_the_enclosing_supervision_into_substreams() {
  check(MERGED, &resuming(), &Attributes::none(), &[1, 3], End::Completed);
}

#[test]
fn merge_substreams_lets_the_supervision_of_the_sub_flow_win() {
  check(MERGED, &resuming(), &stopping(), &[1], End::Boom);
  check(MERGED, &stopping(), &resuming(), &[1, 3], End::Completed);
}

/// How the first materialization of [`RefusingSink`] goes wrong.
#[derive(Clone, Copy, Debug)]
enum Refusal {
  Error,
  Panic,
}

/// `Sink.foreach` whose first materialization goes wrong. The later ones keep what arrives.
struct RefusingSink {
  refusal: Refusal,
  refused: Arc<AtomicBool>,
  sink: ForeachSink<i32>,
}

impl GraphStage for RefusingSink {
  type Mat = NotUsed;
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
    in_connections: Vec<usize>,
    _out_connections: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    if !self.refused.swap(true, Ordering::SeqCst) {
      match self.refusal {
        | Refusal::Error => return Err(StreamError::from_error(Boom)),
        | Refusal::Panic => panic!("the sink cannot be materialized"),
      }
    }
    let (logic, _completion) = self.sink.create_logic_and_materialized_value(in_connections[0], cx)?;
    Ok((logic, NotUsed))
  }
}

type BuildTo = fn(Sink<i32, NotUsed>) -> RunnableGraph<NotUsed>;

/// `group_by(...).to(sink)` with a substream for each element, on the three types.
const EACH_TO_SINK: [(&str, BuildTo); 3] = [
  ("Source", |sink| numbers().group_by(3, |elem| *elem, false).add_attributes(resuming()).to(sink)),
  ("Flow", |sink| {
    let flow = Flow::<i32, i32, NotUsed>::from_graph(GraphFlow::identity());
    numbers().to(flow.group_by(3, |elem| *elem, false).add_attributes(resuming()).to(sink))
  }),
  ("PortOps", |sink| {
    let mut builder = GraphDsl::new();
    let (outlet, value) = numbers().graph().add_to(&mut builder).expect("add the source");
    let sub = builder.from(outlet).group_by(3, |elem| *elem, false).expect("wire group_by");
    sub.add_attributes(resuming()).to(sink).expect("wire the sink");
    RunnableGraph::from_graph(builder.build(value).expect("a closed graph"))
  }),
];

/// Runs each graph with a sink that refuses its first substream, and checks what the enclosing decider
/// was asked and which elements the sinks of the later substreams got. The sub-flow itself resumes, which
/// must not matter. The end of the stream is not looked at: Pekko waits for a substream that never ran.
fn check_refusal(directive: SupervisionDirective, items: &[i32]) {
  for refusal in [Refusal::Error, Refusal::Panic] {
    for (front, build) in EACH_TO_SINK {
      let (mut system, supervisor) = TestSystem::start("sub-flow-refusal");
      let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
      let (got, asked) = (Arc::new(Mutex::new(Vec::new())), Arc::new(Mutex::new(Vec::new())));
      let (keep, ask) = (got.clone(), asked.clone());
      let sink = Sink::from_graph(GraphFragment::from_stage(RefusingSink {
        refusal,
        refused: Arc::new(AtomicBool::new(false)),
        sink: ForeachSink::new(move |elem| keep.lock().expect("got").push(elem)),
      }));
      let decider = SupervisionDecider::new(move |error| {
        ask.lock().expect("asked").push(error.downcast_ref::<Boom>().is_some());
        directive
      });
      let graph = build(sink).with_attributes(Attributes::supervision_strategy(decider));
      graph.run(&materializer).expect("runs");
      let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
      let arrived = || !asked.lock().expect("asked").is_empty() && got.lock().expect("got").len() >= items.len();
      while !arrived() && Instant::now() < deadline {
        system.run_until_idle();
        thread::sleep(TestTime::dilated(Duration::from_millis(1)));
      }
      system.run_until_idle();
      let mut got = got.lock().expect("got").clone();
      got.sort_unstable();
      let is_error = matches!(refusal, Refusal::Error);
      let asked = asked.lock().expect("asked").clone();
      assert_eq!((got.as_slice(), asked), (items, vec![is_error]), "{front}, {refusal:?}");
    }
  }
}

#[test]
fn to_sink_runs_later_substreams_after_a_refused_one_when_the_graph_resumes() {
  check_refusal(SupervisionDirective::Resume, &[2, 3]);
}

#[test]
fn to_sink_runs_later_substreams_after_a_refused_one_when_the_graph_restarts() {
  check_refusal(SupervisionDirective::Restart, &[2, 3]);
}

#[test]
fn to_sink_stops_at_a_refused_substream_when_the_graph_stops() {
  check_refusal(SupervisionDirective::Stop, &[]);
}
