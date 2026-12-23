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

//! The subscription timeout of `groupBy` in an actor system whose dispatchers run on threads, on the
//! real clock (`GroupBy.onTimer`, `StreamOfStreams.scala:511-520`).

extern crate fraktor_actor;

mod support {
  mod test_time;

  pub(super) use test_time::TestTime;
}

use std::{
  num::NonZeroUsize,
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::{
  async_time::StageTimerRegistry,
  kernel::{
    attributes::{Attributes, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    materializer::StreamMaterializer,
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
    stage_actor::StreamSupervisor,
    substream::{source::SubSource, GroupByStage},
  },
};
use support::TestTime;

const IN: InletId = InletId::new(0);
const TIMEOUT: Duration = Duration::from_millis(100);
const WAIT: Duration = Duration::from_secs(10);

/// Emits one element and completes.
struct OneElement;

impl OutHandler for OneElement {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.push(OutletId::new(0), 1).map_err(StreamError::from_protocol)?;
    cx.complete(OutletId::new(0));
    Ok(())
  }
}

#[derive(Default)]
struct Seen {
  /// The substream, which nobody materializes, and when it came.
  substream: Option<(SubSource<i32>, Instant)>,
  completed: Option<Instant>,
}

struct Downstream(Arc<Mutex<Seen>>);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let source = cx.grab(IN)?;
    self.0.lock().expect("seen").substream = Some((source, Instant::now()));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("seen").completed = Some(Instant::now());
    Ok(())
  }
}

fn start_pooled(name: &str) -> ActorSystem {
  let boundary = Arc::new(ChannelBoundary::new());
  let executors = [
    (DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().expect("default")),
    (INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory().expect("internal")),
  ];
  let dispatchers = executors
    .into_iter()
    .fold(Dispatchers::with_defaults(), |all, (id, factory)| all.with_executor(id, factory, Throughput::new(5)));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, boundary, setup)
}

#[test]
fn an_unused_substream_does_not_keep_a_completed_stream_open_on_threads() {
  let timeout = TestTime::dilated(TIMEOUT);
  let mut system = start_pooled("GroupByTimeout");
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  let registry = StageTimerRegistry::new(supervisor.clock().expect("a platform clock"));
  let attributes = Attributes::from_attribute(SubscriptionTimeoutAttribute::new(
    SubscriptionTimeoutMode::Cancel,
    u64::try_from(timeout.as_millis()).expect("millis"),
  ));
  let stage = GroupByStage::new(NonZeroUsize::new(4).expect("positive"), |element: &i32| Ok(*element));
  let group_by = stage.build_stage_logic(1, 0, 1, &registry, &attributes).expect("stage");
  let seen: Arc<Mutex<Seen>> = Arc::default();
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(OneElement));
  let mut sink = StageLogic::new(vec![1], vec![]);
  sink.set_in_handler(0, Box::new(Downstream(seen.clone())));
  sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
  let interpreter = GraphInterpreter::new(vec![source, group_by, sink], connections);
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  materializer.materialize_interpreter(interpreter, Some(registry)).expect("hosted");

  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while seen.lock().expect("seen").completed.is_none() && Instant::now() < deadline {
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
  let mut seen = seen.lock().expect("seen");
  let (_substream, came) = seen.substream.take().expect("a substream");
  let completed = seen.completed.expect("the stream completes once the stage forgot the substream");
  assert!(completed - came >= timeout, "completed after {:?}", completed - came);
  drop(seen);
  materializer.shutdown();
}
