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
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::GraphInterpreterSpecKit;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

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

fn start(sup: &StreamSupervisor, up: StageLogic, down: StageLogic) -> GraphInterpreter {
  let conn = Connection::new(Some((0, 0)), Some((1, 0)));
  let mut graph = GraphInterpreter::new(vec![up, down], vec![conn]).with_supervisor(sup.clone());
  graph.init();
  graph.execute(LIMIT);
  graph
}

pub fn publish(sup: &StreamSupervisor, sink: &impl SinkStage<Mat = NotUsed>, value: Payload) {
  let env = MaterializationEnv::empty().with_supervisor(sup.clone());
  let (down, NotUsed) =
    sink.create_logic_and_materialized_value(0, &CreateContext::new(&Attributes::none(), &env)).expect("sink");
  let up = GraphInterpreterSpecKit::upstream_probe("up", 0, Arc::default());
  let mut graph = start(sup, up, down);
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

pub struct Subscription {
  graph: GraphInterpreter,
  output: Arc<Mutex<Output>>,
}

impl Subscription {
  pub fn start(sup: &StreamSupervisor, source: &impl SourceStage<Mat = NotUsed>) -> Self {
    let env = MaterializationEnv::empty().with_supervisor(sup.clone());
    let (up, NotUsed) =
      source.create_logic_and_materialized_value(0, &CreateContext::new(&Attributes::none(), &env)).expect("source");
    let output = Arc::default();
    let mut down = StageLogic::new(vec![0], vec![]);
    down.set_in_handler(0, Box::new(Downstream(Arc::clone(&output))));
    Self { graph: start(sup, up, down), output }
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
