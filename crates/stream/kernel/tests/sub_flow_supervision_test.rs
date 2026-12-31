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
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Subscriber, Subscription},
  dsl::{Flow, RunnableGraph, Sink, Source, SubFlow},
  error::StreamError,
  graph_ops::{GraphDsl, GraphFlow},
  materializer::StreamMaterializer,
  operators::MapStage,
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
