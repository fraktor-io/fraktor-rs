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

//! [`PrefixAndTailStage`] with each timeout mode, and the early cancellation of [`FlatMapPrefixStage`],
//! through the real [`GraphInterpreter`]. `tests/substream_prefix_tail_mbt_test.rs` replays the contract.
extern crate fraktor_actor;
use std::{
  boxed::Box,
  mem,
  string::String,
  sync::{Arc, Mutex},
  time::Duration,
  vec,
  vec::Vec,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LogEvent, Warning},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
};

use super::{
  prefix_and_tail::{FlatMapPrefixStage, PrefixAndTailStage},
  source::SubSource,
};
use crate::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry},
  kernel::{
    attributes::{Attributes, CancellationStrategyAttribute, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode},
    dsl::Flow,
    error::{NeverMaterializedError, NoMoreElementsNeededError, StreamError},
    interpreter::{Connection, GraphInterpreter},
    operators::{FlowStage, SourceStage},
    shape::{InletId, OutletId},
    stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    stage_actor::StreamSupervisor,
    tests::QueueBoundary,
  },
};
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const PREFIX_N: usize = 2;
struct Log<T> {
  pushed: Vec<T>,
  pulled: bool,
  completed: bool,
  failure: Option<StreamError>,
  cancelled: bool,
  cancel_cause: Option<StreamError>,
}
impl<T> Default for Log<T> {
  fn default() -> Self {
    Self { pushed: Vec::new(), pulled: false, completed: false, failure: None, cancelled: false, cancel_cause: None }
  }
}
type Shared<T> = Arc<Mutex<Log<T>>>;
struct Probe<T>(Shared<T>);
impl<T: Send + 'static> InHandler for Probe<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(IN)?;
    self.0.lock().unwrap().pushed.push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, err: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().failure = Some(err);
    Ok(())
  }
}
impl<T: Send + 'static> OutHandler for Probe<T> {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().pulled = true;
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    let mut log = self.0.lock().unwrap();
    log.cancelled = true;
    log.cancel_cause.clone_from(&cause);
    drop(log);
    cx.cancel_stage(cause);
    Ok(())
  }
}
fn sink_probe<T: Send + 'static>(log: &Shared<T>, conn: usize, pull: bool) -> StageLogic {
  let mut probe = StageLogic::new(vec![conn], vec![]);
  probe.set_in_handler(0, Box::new(Probe(log.clone())));
  if pull {
    probe.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
  }
  probe
}
struct Island {
  graph: GraphInterpreter,
  log: Shared<u8>,
}
impl Island {
  fn new(stages: Vec<StageLogic>, log: Shared<u8>) -> Self {
    let mut graph = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    graph.init();
    graph.execute(100);
    Self { graph, log }
  }

  fn source(source: &SubSource<u8>) -> Self {
    let (attrs, env) = (Attributes::none(), MaterializationEnv::empty());
    let logic = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap().0;
    let log = Shared::default();
    Self::new(vec![logic, sink_probe(&log, 0, false)], log)
  }

  fn act(&mut self, stage: usize, act: impl FnOnce(&mut StageContext<'_>)) {
    self.graph.with_stage_context(stage, act).unwrap();
    self.graph.execute(100);
  }

  fn pump(&mut self) {
    self.graph.run_async_inputs(8, 100);
    self.graph.execute(100);
  }
}
type Handed = Shared<(Vec<u8>, SubSource<u8>)>;

/// A running [`PrefixAndTailStage`] with demand, on a clock that the test moves.
struct Harness {
  graph: GraphInterpreter,
  registry: StageTimerRegistry,
  clock: Arc<ManualClock>,
  down: Handed,
  up: Shared<u8>,
  offered: u8,
  tail: Option<Island>,
}

/// Runs `stage` between two probes, the lower of which has pulled.
fn graph_of<T: Send + 'static>(stage: StageLogic, up: &Shared<u8>, down: &Shared<T>) -> GraphInterpreter {
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Probe(up.clone())));
  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))];
  GraphInterpreter::new(vec![upstream, stage, sink_probe(down, 1, true)], connections)
}

impl Harness {
  fn new(n: usize, attributes: &Attributes, supervisor: Option<StreamSupervisor>) -> Self {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let stage = PrefixAndTailStage::<u8>::new(n).build_stage_logic(1, 0, 1, &registry, attributes).expect("stage");
    let (up, down) = (Shared::default(), Handed::default());
    let mut graph = graph_of(stage, &up, &down);
    if let Some(supervisor) = supervisor {
      graph = graph.with_supervisor(supervisor);
    }
    graph.init();
    graph.execute(100);
    Self { graph, registry, clock, down, up, offered: 0, tail: None }
  }

  fn push(&mut self) {
    assert!(mem::take(&mut self.up.lock().unwrap().pulled), "upstream demand");
    self.offered += 1;
    let element = self.offered;
    self.graph.with_stage_context(0, |cx| cx.push(OUT, element).unwrap()).unwrap();
    self.settle();
  }

  fn hand_over(&mut self) {
    for _ in 0..PREFIX_N {
      self.push();
    }
  }

  fn finish_upstream(&mut self) {
    self.graph.with_stage_context(0, |cx| cx.complete(OUT)).unwrap();
    self.settle();
  }

  fn subscribe_and_pull(&mut self) {
    let mut tail = Island::source(&self.down.lock().unwrap().pushed[0].1);
    tail.act(1, |cx| cx.pull(IN).unwrap());
    self.tail = Some(tail);
    self.settle();
  }

  fn time_out(&mut self) {
    self.clock.advance(Duration::from_secs(5));
    self.registry.fire_due(&mut self.graph, 100);
    self.settle();
  }

  fn settle(&mut self) {
    for _ in 0..4 {
      self.graph.run_async_inputs(8, 100);
      self.graph.execute(100);
      self.tail.iter_mut().for_each(Island::pump);
    }
  }

  fn tail_elements(&self) -> Vec<u8> {
    self.tail.as_ref().expect("a subscriber").log.lock().unwrap().pushed.clone()
  }
}
#[test]
fn prefix_and_tail_hands_over_the_tail_and_empty_tails() {
  let defaults = Attributes::defaults();
  let mut running = Harness::new(PREFIX_N, &defaults, None);
  running.hand_over();
  running.subscribe_and_pull();
  running.push();
  assert_eq!(running.down.lock().unwrap().pushed[0].0, vec![1, 2]);
  assert_eq!(running.tail_elements(), vec![3]);
  let mut short = Harness::new(PREFIX_N, &defaults, None);
  short.push();
  short.finish_upstream();
  let down = short.down.lock().unwrap();
  assert!(down.completed && down.pushed[0].0 == vec![1]);
  assert!(Island::source(&down.pushed[0].1).log.lock().unwrap().completed);
  let empty = Harness::new(0, &defaults, None);
  assert!(empty.down.lock().unwrap().pushed[0].0.is_empty() && !empty.up.lock().unwrap().pulled);
}
/// The cause that upstream sees when downstream cancels while the prefix is incomplete.
fn upstream_cause<T: Send + 'static>(stage: StageLogic) -> Option<bool> {
  let (up, down) = (Shared::default(), Shared::<T>::default());
  let mut graph = graph_of(stage, &up, &down);
  graph.init();
  graph.execute(100);
  graph.with_stage_context(2, |cx| cx.cancel(IN, None)).unwrap();
  graph.execute(100);
  let log = up.lock().unwrap();
  assert!(log.cancelled && graph.stage(1).is_finalized());
  log.cancel_cause.as_ref().map(|cause| cause.downcast_ref::<NoMoreElementsNeededError>().is_some())
}
#[test]
fn early_downstream_cancel_follows_the_inherited_cancellation_strategy() {
  let prefix_and_tail = |attributes: &Attributes| {
    let registry = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
    let stage = PrefixAndTailStage::<u8>::new(PREFIX_N).build_stage_logic(1, 0, 1, &registry, attributes).unwrap();
    upstream_cause::<(Vec<u8>, SubSource<u8>)>(stage)
  };
  let flat_map_prefix = |attributes: &Attributes| {
    let env = MaterializationEnv::empty();
    let stage = FlatMapPrefixStage::new(PREFIX_N, |_| Ok(Flow::from_function(|element: u8| element)));
    let (stage, value) =
      stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(attributes, &env)).unwrap();
    let cause = upstream_cause::<u8>(stage);
    assert!(value.value().unwrap().unwrap_err().downcast_ref::<NeverMaterializedError>().is_some());
    cause
  };
  let defaults = Attributes::defaults();
  let fail_stage =
    Attributes::defaults().and_attribute(CancellationStrategyAttribute::new(CancellationStrategy::FailStage));
  assert_eq!((prefix_and_tail(&defaults), prefix_and_tail(&fail_stage)), (None, Some(true)));
  assert_eq!((flat_map_prefix(&defaults), flat_map_prefix(&fail_stage)), (None, Some(true)));
}

struct WarningCollector(Arc<Mutex<Vec<String>>>);

impl Actor for WarningCollector {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(warning) = message.downcast_ref::<Warning>() {
      if let Some(text) = warning.message() {
        self.0.lock().expect("warnings").push(String::from(text));
      }
    }
    Ok(())
  }
}

fn supervised_prefix_and_tail(
  name: &str,
  mode: SubscriptionTimeoutMode,
  timeout_ms: u64,
) -> (ActorSystem, Arc<Mutex<Vec<String>>>, Harness) {
  let mut system = ActorSystem::new(name, Arc::new(QueueBoundary::new()));
  let warnings: Arc<Mutex<Vec<String>>> = Arc::default();
  let sink = warnings.clone();
  let listener = system.actor_of(Props::new(move || WarningCollector(sink.clone())));
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>()));
  let supervisor = StreamSupervisor::start(&system).expect("supervisor");
  system.run_until_idle();

  let attributes = Attributes::defaults().and_attribute(SubscriptionTimeoutAttribute::new(mode, timeout_ms));
  let harness = Harness::new(PREFIX_N, &attributes, Some(supervisor));
  (system, warnings, harness)
}

#[test]
fn prefix_and_tail_warn_mode_logs_warning_and_leaves_tail_open() {
  let (mut system, warnings, mut harness) =
    supervised_prefix_and_tail("PrefixAndTailWarn", SubscriptionTimeoutMode::Warn, 300);

  harness.hand_over();
  harness.time_out();
  system.run_until_idle();

  let logged = warnings.lock().expect("warnings").clone();
  assert_eq!(
    logged,
    vec![String::from("Substream subscription timeout triggered after 300 milliseconds in prefixAndTail(2).")]
  );
  assert!(!harness.graph.stage(1).is_finalized(), "Warn mode must leave the stage open");

  // Tail remains open and can still be materialized and receive subsequent elements.
  harness.subscribe_and_pull();
  harness.push();
  assert_eq!(harness.tail_elements(), vec![3]);
}

#[test]
fn prefix_and_tail_noop_and_cancel_modes_emit_no_warning_log() {
  let (mut system_noop, warnings_noop, mut noop) =
    supervised_prefix_and_tail("PrefixAndTailNoop", SubscriptionTimeoutMode::Noop, 300);
  noop.hand_over();
  noop.time_out();
  system_noop.run_until_idle();
  assert!(warnings_noop.lock().expect("warnings").is_empty());
  assert!(!noop.graph.stage(1).is_finalized());

  let (mut system_cancel, warnings_cancel, mut cancel) =
    supervised_prefix_and_tail("PrefixAndTailCancel", SubscriptionTimeoutMode::Cancel, 300);
  cancel.hand_over();
  cancel.time_out();
  system_cancel.run_until_idle();
  assert!(warnings_cancel.lock().expect("warnings").is_empty());
  assert!(cancel.graph.stage(1).is_finalized());
}

#[test]
fn prefix_and_tail_warn_mode_emits_no_warning_when_tail_subscribes_before_timeout() {
  let (mut system, warnings, mut harness) =
    supervised_prefix_and_tail("PrefixAndTailWarnSubscribed", SubscriptionTimeoutMode::Warn, 300);

  harness.hand_over();
  harness.subscribe_and_pull();
  harness.time_out();
  system.run_until_idle();

  assert!(warnings.lock().expect("warnings").is_empty());
}
