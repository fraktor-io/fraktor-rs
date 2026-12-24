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

//! A `MergeHub` whose streams run in actors on threads.

extern crate fraktor_actor;

mod support {
  mod test_time;

  pub(super) use test_time::TestTime;
}

use std::{
  sync::{Arc, Mutex, MutexGuard},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  hub::merge::{MergeHub, MergeHubSink},
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::{SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
};
use support::TestTime;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const WAIT: Duration = Duration::from_secs(20);

/// What a producer gives: which one it is, and its how many-th element this is.
type Element = (usize, usize);

#[derive(Default)]
struct Given {
  count: usize,
  cancelled: bool,
}

/// The upstream of a producer. It stays open after its last element.
#[derive(Clone)]
struct Upstream {
  who: usize,
  end: usize,
  given: Arc<Mutex<Given>>,
}

impl Upstream {
  fn given(&self) -> MutexGuard<'_, Given> {
    self.given.lock().expect("given")
  }
}

impl OutHandler for Upstream {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let count = self.given().count;
    if count < self.end {
      self.given().count += 1;
      cx.push(OUT, (self.who, count)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.given().cancelled = true;
    Ok(())
  }
}

/// The consumer. It cancels after `take` elements.
#[derive(Clone)]
struct Downstream {
  got: Arc<Mutex<Vec<Element>>>,
  take: usize,
}

impl Downstream {
  fn got(&self) -> MutexGuard<'_, Vec<Element>> {
    self.got.lock().expect("got")
  }
}

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    self.got().push(element);
    if self.got().len() == self.take {
      cx.cancel(IN, None);
      return Ok(());
    }
    cx.pull(IN).map_err(StreamError::from_protocol)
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

fn materializer(system: &ActorSystem) -> StreamMaterializer {
  StreamMaterializer::defaults().with_supervisor(&StreamSupervisor::start(system).expect("supervisor"))
}

fn run(materializer: &StreamMaterializer, upstream: StageLogic, downstream: StageLogic) {
  let interpreter =
    GraphInterpreter::new(vec![upstream, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  materializer.materialize_interpreter(interpreter, None).expect("hosted");
}

fn run_hub(materializer: &StreamMaterializer, buffer: usize, take: usize) -> (MergeHubSink<Element>, Downstream) {
  let (env, attributes) = (MaterializationEnv::empty(), Attributes::none());
  let hub = MergeHub::new(buffer).expect("a valid buffer size");
  let (logic, sink) =
    hub.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a hub");
  let downstream = Downstream { got: Arc::default(), take };
  let mut consumer = StageLogic::new(vec![0], vec![]);
  consumer.set_in_handler(0, Box::new(downstream.clone()));
  consumer.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  run(materializer, logic, consumer);
  (sink, downstream)
}

fn run_producer(materializer: &StreamMaterializer, sink: &MergeHubSink<Element>, who: usize, end: usize) -> Upstream {
  let (env, attributes) = (MaterializationEnv::empty(), Attributes::none());
  let (logic, _) =
    sink.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a producer");
  let upstream = Upstream { who, end, given: Arc::default() };
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(upstream.clone()));
  run(materializer, source, logic);
  upstream
}

fn wait_until(system: &mut ActorSystem, what: &str, condition: impl Fn() -> bool) {
  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while !condition() {
    assert!(Instant::now() < deadline, "timed out: {what}");
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
}

/// `Hub.scala:346-364`: `postStop` of the hub runs when its actor stops, and cancels the producers of
/// another materializer and every later one.
#[test]
fn producers_are_cancelled_when_the_actor_of_their_hub_stops() {
  let mut system = start_pooled("MergeHubActorStops");
  let (of_hub, of_producers) = (materializer(&system), materializer(&system));
  let (sink, consumer) = run_hub(&of_hub, 4, usize::MAX);
  let producers = [0, 1].map(|who| run_producer(&of_producers, &sink, who, 3));
  wait_until(&mut system, "the consumer reads everything", || consumer.got().len() == 6);
  assert!(producers.iter().all(|producer| !producer.given().cancelled), "a producer was cancelled before its hub");

  of_hub.shutdown();
  wait_until(&mut system, "every producer is cancelled", || {
    producers.iter().all(|producer| producer.given().cancelled)
  });
  let late = run_producer(&of_producers, &sink, 2, 3);
  wait_until(&mut system, "a later producer is cancelled", || late.given().cancelled);
  assert_eq!(late.given().count, 0);
  of_producers.shutdown();
}

/// Producers on many threads put their elements into one queue. None is lost, each producer keeps its
/// order, and the hub is woken whenever it waits.
#[test]
fn many_producers_on_threads_lose_no_element() {
  const PRODUCERS: usize = 24;
  const ELEMENTS: usize = 200;
  let mut system = start_pooled("MergeHubManyProducers");
  let materializer = materializer(&system);
  let (sink, consumer) = run_hub(&materializer, 8, PRODUCERS * ELEMENTS);
  let producers: Vec<_> = (0..PRODUCERS).map(|who| run_producer(&materializer, &sink, who, ELEMENTS)).collect();
  wait_until(&mut system, "the consumer cancels and its producers hear of it", || {
    producers.iter().all(|producer| producer.given().cancelled)
  });
  let got = consumer.got().clone();
  assert_eq!(got.len(), PRODUCERS * ELEMENTS);
  for producer in 0..PRODUCERS {
    let own = got.iter().filter(|(who, _)| *who == producer).map(|(_, nth)| *nth);
    assert!(own.eq(0..ELEMENTS), "the elements of producer {producer} are out of order");
  }
  materializer.shutdown();
}
