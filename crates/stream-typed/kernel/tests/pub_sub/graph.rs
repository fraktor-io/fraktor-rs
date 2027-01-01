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

//! Drives one connection at a time so that demand and delivery can be scheduled separately.

use std::{
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  pubsub::topic::{Topic, TopicCommand, TopicStats},
};
use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, OutletId},
  stage::{CreateContext, InHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::GraphSourceProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

use crate::dsl_graph::connect;

pub type Payload = Arc<String>;
pub type TopicRef = ActorRef<TopicCommand<Payload>>;
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const LIMIT: usize = 100_000;

pub fn await_subscribers(kit: &ActorTestKit, topic: &TopicRef, count: usize) {
  let probe = kit.create_test_probe::<TopicStats>();
  probe.await_assert_default(|| {
    topic.tell(Topic::get_topic_stats(probe.actor_ref().clone()));
    let stats = probe.receive_message();
    assert_eq!(stats.local_subscriber_count(), count);
    assert_eq!(stats.topic_instance_count(), count.min(1));
  });
}

fn start<A: Send + 'static, B: Send + 'static>(
  sup: &StreamSupervisor,
  source: &Source<Payload, A>,
  sink: &Sink<Payload, B>,
) -> (GraphInterpreter, A, B) {
  let (mut graph, left, right) = connect(sup, source, sink).expect("the graph materializes");
  graph.init();
  graph.execute(LIMIT);
  (graph, left, right)
}

pub fn publish(sup: &StreamSupervisor, sink: &Sink<Payload, NotUsed>, value: Payload) {
  let up = Source::from_graph(GraphFragment::from_stage(GraphSourceProbe::new("up", Arc::default())));
  let (mut graph, NotUsed, NotUsed) = start(sup, &up, sink);
  graph.with_stage_context(0, |cx| cx.push(OUT, value).expect("push")).expect("upstream");
  graph.execute(LIMIT);
  graph.with_stage_context(0, |cx| cx.complete(OUT)).expect("upstream");
  graph.execute(LIMIT);
}

#[derive(Default)]
struct Output {
  element: Option<Payload>,
  failed: bool,
}

struct Downstream(Arc<Mutex<Output>>);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<Payload>(IN)?;
    self.0.lock().expect("downstream").element = Some(element);
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("downstream").failed = true;
    cx.fail_stage(error);
    Ok(())
  }
}

/// Takes one element for each `pull` of the test, and materializes what it received.
struct ManualSink;

impl GraphStage for ManualSink {
  type Shape = Inlet<Payload>;
  type Mat = Arc<Mutex<Output>>;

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
    in_connections: Vec<usize>,
    out_connections: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    let output = Arc::default();
    let mut logic = StageLogic::new(in_connections, out_connections);
    logic.set_in_handler(0, Box::new(Downstream(Arc::clone(&output))));
    Ok((logic, output))
  }
}

pub struct Subscription {
  graph: GraphInterpreter,
  output: Arc<Mutex<Output>>,
}

impl Subscription {
  pub fn start(sup: &StreamSupervisor, source: &Source<Payload, NotUsed>) -> Self {
    let sink = Sink::from_graph(GraphFragment::from_stage(ManualSink));
    let (graph, NotUsed, output) = start(sup, source, &sink);
    Self { graph, output }
  }

  pub fn receive(&mut self, sup: &StreamSupervisor) -> bool {
    let factor = TestTimeFactor::from_env();
    let deadline = Instant::now() + factor.dilated(Duration::from_secs(3));
    loop {
      sup.system().run_until_idle();
      if self.graph.run_async_inputs(usize::MAX, LIMIT) > 0 {
        return self.output.lock().expect("downstream").failed;
      }
      assert!(Instant::now() < deadline, "no message reached ActorSource");
      thread::sleep(factor.dilated(Duration::from_millis(2)));
    }
  }

  pub fn pull(&mut self) -> Payload {
    self.graph.with_stage_context(1, |cx| cx.pull(IN).expect("pull")).expect("downstream");
    self.graph.execute(LIMIT);
    self.output.lock().expect("downstream").element.take().expect("delivery")
  }

  pub fn cancel(&mut self) {
    self.graph.with_stage_context(1, |cx| cx.cancel(IN, None)).expect("downstream");
    self.graph.execute(LIMIT);
    assert!(self.graph.is_completed(), "cancellation must terminate the graph");
  }
}
