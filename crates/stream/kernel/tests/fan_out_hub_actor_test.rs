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

//! A `BroadcastHub` and a `PartitionHub` whose streams run in actors on threads.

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
  hub::{broadcast::BroadcastHub, partition::PartitionHub},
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

/// Gives `0..end` and completes, or stays open after the last element.
struct Numbers {
  next: usize,
  end: usize,
  completes: bool,
  /// The island of the hub then has an input boundary, which fails when its actor stops.
  on_another_island: bool,
}

impl OutHandler for Numbers {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.next < self.end {
      cx.push(OUT, self.next).map_err(StreamError::from_protocol)?;
      self.next += 1;
    }
    if self.completes && self.next == self.end {
      cx.complete(OUT);
    }
    Ok(())
  }
}

#[derive(Default)]
struct Seen {
  got: Vec<usize>,
  end: Option<Result<(), String>>,
}

/// The downstream of a consumer. It cancels after `take` elements.
#[derive(Clone)]
struct Downstream {
  seen: Arc<Mutex<Seen>>,
  take: usize,
}

impl Downstream {
  fn new(take: usize) -> Self {
    Self { seen: Arc::default(), take }
  }

  fn seen(&self) -> MutexGuard<'_, Seen> {
    self.seen.lock().expect("seen")
  }
}

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    let mut seen = self.seen();
    seen.got.push(element);
    if seen.got.len() == self.take {
      seen.end = Some(Ok(()));
      drop(seen);
      cx.cancel(IN, None);
      return Ok(());
    }
    drop(seen);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.seen().end = Some(Ok(()));
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.seen().end = Some(Err(error.to_string()));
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

fn materializer(system: &ActorSystem) -> StreamMaterializer {
  StreamMaterializer::defaults().with_supervisor(&StreamSupervisor::start(system).expect("supervisor"))
}

fn run(materializer: &StreamMaterializer, upstream: StageLogic, downstream: StageLogic) {
  let interpreter =
    GraphInterpreter::new(vec![upstream, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  materializer.materialize_interpreter(interpreter, None).expect("hosted");
}

fn run_hub<S>(materializer: &StreamMaterializer, numbers: Numbers, hub: &impl SinkStage<Mat = S>) -> S {
  let (env, attributes) = (MaterializationEnv::empty(), Attributes::none());
  let (logic, source) =
    hub.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a hub");
  let mut producer = StageLogic::new(vec![], vec![0]);
  if numbers.on_another_island {
    producer.set_input_abort(|cx, reason| {
      cx.fail(OUT, reason);
      Ok(())
    });
  }
  producer.set_out_handler(0, Box::new(numbers));
  run(materializer, producer, logic);
  source
}

fn run_consumer(materializer: &StreamMaterializer, source: &impl SourceStage, take: usize) -> Downstream {
  let (env, attributes) = (MaterializationEnv::empty(), Attributes::none());
  let (logic, _) =
    source.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a consumer");
  let downstream = Downstream::new(take);
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(downstream.clone()));
  sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  run(materializer, logic, sink);
  downstream
}

fn wait_until(system: &mut ActorSystem, what: &str, condition: impl Fn() -> bool) {
  let deadline = Instant::now() + TestTime::dilated(WAIT);
  while !condition() {
    assert!(Instant::now() < deadline, "timed out: {what}");
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(2)));
  }
}

/// `Hub.scala:813-852`: `postStop` of the hub runs when its actor stops, and tells the consumers of
/// another materializer, how it ends for them and for a later consumer.
fn ends_when_the_actor_stops(name: &str, on_another_island: bool) -> [Option<Result<(), String>>; 3] {
  let mut system = start_pooled(name);
  let (of_hub, of_consumers) = (materializer(&system), materializer(&system));
  let numbers = Numbers { next: 0, end: 3, completes: false, on_another_island };
  let source = run_hub(&of_hub, numbers, &BroadcastHub::<usize>::starting_after(2, 4).expect("a valid buffer size"));
  let consumers = [(); 2].map(|()| run_consumer(&of_consumers, &source, usize::MAX));
  wait_until(&mut system, "every consumer reads", || consumers.iter().all(|c| c.seen().got == [0, 1, 2]));
  assert!(consumers.iter().all(|c| c.seen().end.is_none()), "a consumer ended before its hub");

  of_hub.shutdown();
  wait_until(&mut system, "every consumer ends", || consumers.iter().all(|c| c.seen().end.is_some()));
  let late = run_consumer(&of_consumers, &source, usize::MAX);
  wait_until(&mut system, "a later consumer ends", || late.seen().end.is_some());
  assert_eq!(late.seen().got, []);
  of_consumers.shutdown();
  [&consumers[0], &consumers[1], &late].map(|consumer| consumer.seen().end.clone())
}

/// `HubSpec.scala:658-678`: the input of the island fails before the hub stops
/// (`ActorGraphInterpreter.scala:887-942`).
#[test]
fn consumers_fail_when_the_actor_of_a_hub_behind_another_island_stops() {
  for end in ends_when_the_actor_stops("HubBehindAnIslandStops", true) {
    let error = end.expect("ended").expect_err("a failure");
    assert!(error.contains("abruptly"), "{error}");
  }
}

/// No stage of this island fails, so only `postStop` tells the consumers.
#[test]
fn consumers_complete_when_the_actor_of_a_hub_and_its_producer_stops() {
  assert_eq!(ends_when_the_actor_stops("HubActorStops", false), [Some(Ok(())), Some(Ok(())), Some(Ok(()))]);
}

/// `HubSpec.scala:751-794`: messages of many consumers cross on the threads, and nobody misses one.
#[test]
fn many_consumers_on_threads_get_every_element_in_order() {
  const CONSUMERS: usize = 24;
  const ELEMENTS: usize = 400;
  let mut system = start_pooled("HubManyConsumers");
  let materializer = materializer(&system);
  let numbers = Numbers { next: 0, end: ELEMENTS, completes: true, on_another_island: false };
  let source =
    run_hub(&materializer, numbers, &BroadcastHub::<usize>::starting_after(CONSUMERS, 8).expect("a valid buffer size"));
  let takes = |who: usize| if who.is_multiple_of(3) { 10 + who } else { usize::MAX };
  let consumers: Vec<_> = (0..CONSUMERS).map(|who| run_consumer(&materializer, &source, takes(who))).collect();
  wait_until(&mut system, "every consumer ends", || consumers.iter().all(|c| c.seen().end.is_some()));
  for (who, consumer) in consumers.iter().enumerate() {
    let seen = consumer.seen();
    assert_eq!(seen.end, Some(Ok(())), "consumer {who}");
    assert!(seen.got.iter().copied().eq(0..takes(who).min(ELEMENTS)), "consumer {who} got {:?}", seen.got);
  }
  materializer.shutdown();
}

/// `Hub.scala:1391-1398, 1479-1487`: consumers take their elements on many threads while the hub hands out
/// more. Nobody misses a wakeup, and the hub always hears of room in its small buffer.
#[test]
fn many_consumers_on_threads_get_the_elements_that_are_sent_to_them() {
  const CONSUMERS: usize = 24;
  const ELEMENTS: usize = 2_400;
  let mut system = start_pooled("PartitionHubManyConsumers");
  let materializer = materializer(&system);
  let numbers = Numbers { next: 0, end: ELEMENTS, completes: true, on_another_island: false };
  let hub = PartitionHub::new(|size, element: &usize| Ok(Some(element % size)), CONSUMERS, 8);
  let source = run_hub(&materializer, numbers, &hub.expect("a valid buffer size"));
  let consumers: Vec<_> = (0..CONSUMERS).map(|_| run_consumer(&materializer, &source, usize::MAX)).collect();
  wait_until(&mut system, "every consumer ends", || consumers.iter().all(|c| c.seen().end.is_some()));
  for (who, consumer) in consumers.iter().enumerate() {
    let seen = consumer.seen();
    assert_eq!(seen.end, Some(Ok(())), "consumer {who}");
    assert!(seen.got.iter().copied().eq((who..ELEMENTS).step_by(CONSUMERS)), "consumer {who} got {:?}", seen.got);
  }
  materializer.shutdown();
}
