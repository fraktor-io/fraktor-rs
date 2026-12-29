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

//! Replays `prefixAndTail` in an interpreter on a clock that the test moves, and `flatMapPrefix` in an
//! island of an actor system, where its nested flow is fused into the running island.

use std::{
  cell::RefCell,
  rc::Rc,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, actor_system::ActorSystem};
use fraktor_stream_kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry},
  kernel::{
    attributes::{Attributes, NestedMaterializationCancellationPolicy},
    dsl::Flow,
    error::{AbruptStageTerminationError, NeverMaterializedError, StreamError},
    graph_ops::GraphFlow,
    interpreter::{Connection, GraphInterpreter},
    materializer::StreamMaterializer,
    operators::{basic_sources_sinks::SinkValue, FlowStage, SourceStage, TypedFlowStage},
    shape::{InletId, OutletId},
    stage::{
      callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
    },
    stage_actor::StreamSupervisor,
    substream::{
      prefix_and_tail::{FlatMapPrefixStage, PrefixAndTailStage},
      source::SubSource,
    },
  },
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result as QuintResult, State, Step,
};
use serde::{Deserialize, Serialize};
use serde_json::to_value;

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const EVENTS: usize = 100;
const STAGE: usize = 1;
const SPEC: &str = "specs/interface/substream_prefix_tail_contract.qnt";

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Operator {
  PrefixAndTail,
  Propagating,
  Eager,
  Failing,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum TailState {
  #[default]
  NoTail,
  TailOffered,
  TailSubscribed,
  TailCompleted,
  TailFailed,
  TailTimedOut,
  TailCancelled,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Port {
  #[default]
  Absent,
  Open,
  Closed,
  Broken,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum MatValue {
  NoValue,
  Pending,
  Materialized,
  NeverMaterialized,
  AbruptlyStopped,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Downstream {
  #[default]
  Quiet,
  Asked,
  Ended,
  Broke,
  Cancelled,
}

#[derive(Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  operator: Operator,
  prefix_left: i64,
  handovers: usize,
  passed: usize,
  received: usize,
  tail: TailState,
  nested_input: Port,
  nested_output: Port,
  value: MatValue,
  cancel_deferred: bool,
  upstream_closed: bool,
  downstream: Downstream,
  stopped: bool,
}

/// What the stages around the operator saw.
#[derive(Default)]
struct Seen {
  demanded: bool,
  offered: usize,
  upstream_closed: bool,
  downstream: Downstream,
  /// Each prefix that the operator handed over.
  prefixes: Vec<Vec<u8>>,
  offered_tail: Option<SubSource<u8>>,
  subscriber: TailState,
  passed: Vec<u8>,
  received: Vec<u8>,
  nested_input: Port,
  nested_output: Port,
}

#[derive(Clone, Default)]
struct World(Arc<Mutex<Seen>>);

impl World {
  fn seen(&self) -> MutexGuard<'_, Seen> {
    self.0.lock().expect("seen")
  }
}

#[derive(Clone, Copy)]
enum Signal {
  Element(u8),
  Complete,
  Fail,
}

struct Upstream(World);

impl OutHandler for Upstream {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.seen().demanded = true;
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.seen().upstream_closed = true;
    cx.cancel_stage(cause);
    Ok(())
  }
}

fn upstream(world: &World) -> (StageLogic, AsyncCallback<Signal>) {
  let mut logic = StageLogic::new(vec![], vec![0]);
  logic.set_out_handler(0, Box::new(Upstream(world.clone())));
  let stopped = world.clone();
  logic.set_post_stop(move || stopped.seen().upstream_closed = true);
  let signals = logic.async_callback(|cx, signal| {
    match signal {
      | Signal::Element(element) => cx.push(OUT, element).map_err(StreamError::from_protocol)?,
      | Signal::Complete => cx.complete(OUT),
      | Signal::Fail => cx.fail(OUT, StreamError::from_message("upstream failed")),
    }
    Ok(())
  });
  (logic, signals)
}

#[derive(Clone, Copy)]
enum Demand {
  Pull,
  Cancel,
}

/// Records every element, and how the stream above ended.
struct Consumer<T> {
  world: World,
  record: fn(&mut Seen, T),
  end: fn(&mut Seen, failed: bool),
}

impl<T: Send + 'static> InHandler for Consumer<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    (self.record)(&mut self.world.seen(), element);
    if !cx.is_closed_in(IN) {
      cx.pull(IN).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    (self.end)(&mut self.world.seen(), false);
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    (self.end)(&mut self.world.seen(), true);
    cx.complete_stage();
    Ok(())
  }
}

fn consumer<T: Send + 'static>(connection: usize, handler: Consumer<T>) -> (StageLogic, AsyncCallback<Demand>) {
  let mut logic = StageLogic::new(vec![connection], vec![]);
  logic.set_in_handler(0, Box::new(handler));
  let demand = logic.async_callback(|cx, demand| {
    match demand {
      | Demand::Pull => cx.pull(IN).map_err(StreamError::from_protocol)?,
      | Demand::Cancel => cx.cancel(IN, None),
    }
    Ok(())
  });
  (logic, demand)
}

fn end_downstream(seen: &mut Seen, failed: bool) {
  seen.downstream = if failed { Downstream::Broke } else { Downstream::Ended };
}

type Orders = Arc<Mutex<Option<AsyncCallback<Order>>>>;

/// The nested flow. Its two sides end independently.
#[derive(Clone)]
struct NestedFlow {
  world: World,
  orders: Orders,
}

#[derive(Clone, Copy)]
enum Order {
  Emit,
  CompleteOutput,
  CancelInput,
}

impl InHandler for NestedFlow {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab(IN)?;
    self.world.seen().passed.push(element);
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.world.seen().nested_input = Port::Closed;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    self.world.seen().nested_input = Port::Broken;
    Ok(())
  }
}

impl OutHandler for NestedFlow {
  fn on_pull(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    self.world.seen().nested_output = Port::Closed;
    Ok(())
  }
}

impl FlowStage for NestedFlow {
  type Mat = ();

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, ()), StreamError> {
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_in_handler(0, Box::new(self.clone()));
    logic.set_out_handler(0, Box::new(self.clone()));
    let started = self.world.clone();
    logic.set_pre_start(move |cx| {
      let mut seen = started.seen();
      (seen.nested_input, seen.nested_output) = (Port::Open, Port::Open);
      cx.pull(IN).map_err(StreamError::from_protocol)
    });
    let stopped = self.world.clone();
    logic.set_post_stop(move || {
      let mut seen = stopped.seen();
      if seen.nested_input == Port::Open {
        seen.nested_input = Port::Closed;
      }
      if seen.nested_output == Port::Open {
        seen.nested_output = Port::Closed;
      }
    });
    let world = self.world.clone();
    let orders = logic.async_callback(move |cx, order| {
      match order {
        | Order::Emit => cx.push(OUT, 9_u8).map_err(StreamError::from_protocol)?,
        | Order::CompleteOutput => {
          world.seen().nested_output = Port::Closed;
          cx.complete(OUT);
        },
        | Order::CancelInput => {
          world.seen().nested_input = Port::Closed;
          cx.cancel(IN, None);
        },
      }
      Ok(())
    });
    *self.orders.lock().expect("orders") = Some(orders);
    Ok((logic, ()))
  }
}

impl TypedFlowStage for NestedFlow {
  type In = u8;
  type Out = u8;
}

/// A tail that its subscriber runs in an interpreter of its own.
struct Subscription {
  graph: GraphInterpreter,
  demand: AsyncCallback<Demand>,
}

impl Subscription {
  fn start(world: &World) -> Self {
    let tail = world.seen().offered_tail.take().expect("an offered tail");
    let (attributes, env) = (Attributes::none(), MaterializationEnv::empty());
    let (source, _) =
      tail.create_logic_and_materialized_value(0, &CreateContext::new(&attributes, &env)).expect("a source");
    let (sink, demand) = consumer(
      0,
      Consumer {
        world: world.clone(),
        record: |seen, element: u8| seen.passed.push(element),
        end: |seen, failed| seen.subscriber = if failed { TailState::TailFailed } else { TailState::TailCompleted },
      },
    );
    world.seen().subscriber = TailState::TailSubscribed;
    let mut graph = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    graph.init();
    demand.invoke(Demand::Pull);
    Self { graph, demand }
  }
}

fn pump(graph: &mut GraphInterpreter) -> bool {
  let inputs = graph.run_async_inputs(16, EVENTS);
  graph.execute(EVENTS) + inputs > 0
}

fn in_a_stream(stages: Vec<StageLogic>) -> GraphInterpreter {
  let link = |upper: usize| Connection::new(Some((upper, 0)), Some((upper + 1, 0)));
  GraphInterpreter::new(stages, vec![link(0), link(1)])
}

/// `prefixAndTail` in an interpreter that the test turns itself, to move the clock of its timer.
struct Turned {
  graph: GraphInterpreter,
  registry: StageTimerRegistry,
  clock: Arc<ManualClock>,
  subscription: Option<Subscription>,
}

/// `flatMapPrefix` in the island of an actor.
struct Hosted {
  system: ActorSystem,
  materializer: StreamMaterializer,
  island: ActorRef,
  value: SinkValue<()>,
  orders: Orders,
}

impl Drop for Hosted {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// What throws for the operator `Failing`. One `try` covers both, so the contract does not tell them
/// apart (`FlatMapPrefix.scala:168-179`).
#[derive(Clone, Copy, Debug, PartialEq)]
enum Thrower {
  Factory,
  /// The function that maps the value of the created flow while that flow is materialized.
  NestedMaterialization,
}

enum Host {
  Turned(Box<Turned>),
  Hosted(Box<Hosted>),
}

struct Harness {
  world: World,
  operator: Operator,
  prefix: usize,
  signals: AsyncCallback<Signal>,
  demand: AsyncCallback<Demand>,
  host: Host,
}

impl Harness {
  fn new(operator: Operator, prefix: usize, thrower: Thrower) -> Self {
    let mut harness =
      if operator == Operator::PrefixAndTail { Self::turned(prefix) } else { Self::hosted(operator, prefix, thrower) };
    harness.settle();
    harness
  }

  fn turned(prefix: usize) -> Self {
    let world = World::default();
    let (source, signals) = upstream(&world);
    let (sink, demand) = consumer(
      1,
      Consumer {
        world: world.clone(),
        record: |seen, (prefix, tail): (Vec<u8>, SubSource<u8>)| {
          seen.prefixes.push(prefix);
          seen.offered_tail = Some(tail);
        },
        end: end_downstream,
      },
    );
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let stage = PrefixAndTailStage::<u8>::new(prefix)
      .build_stage_logic(STAGE, 0, 1, &registry, &Attributes::defaults())
      .expect("stage");
    let mut graph = in_a_stream(vec![source, stage, sink]);
    graph.init();
    let host = Host::Turned(Box::new(Turned { graph, registry, clock, subscription: None }));
    Self { world, operator: Operator::PrefixAndTail, prefix, signals, demand, host }
  }

  fn hosted(operator: Operator, prefix: usize, thrower: Thrower) -> Self {
    let world = World::default();
    let (source, signals) = upstream(&world);
    let (sink, demand) = consumer(
      1,
      Consumer { world: world.clone(), record: |seen, element| seen.received.push(element), end: end_downstream },
    );
    let orders = Orders::default();
    let nested = NestedFlow { world: world.clone(), orders: orders.clone() };
    let calls = world.clone();
    let stage = FlatMapPrefixStage::new(prefix, move |elements| {
      calls.seen().prefixes.push(elements);
      let flow = Flow::from_graph(GraphFlow::from_flow_stage(nested.clone()));
      match (operator, thrower) {
        | (Operator::Failing, Thrower::Factory) => Err(StreamError::from_message("factory failed")),
        | (Operator::Failing, Thrower::NestedMaterialization) => {
          Ok(flow.map_materialized_value(|()| panic!("nested materialization failed")))
        },
        | _ => Ok(flow),
      }
    });
    let policy = if operator == Operator::Eager {
      NestedMaterializationCancellationPolicy::EAGER_CANCELLATION
    } else {
      NestedMaterializationCancellationPolicy::PROPAGATE_TO_NESTED
    };
    let (attributes, env) = (Attributes::defaults().and_attribute(policy), MaterializationEnv::empty());
    let (stage, value) =
      stage.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attributes, &env)).expect("stage");
    let mut system = ActorSystem::new("FlatMapPrefix", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    system.run_until_idle();
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let island = materializer.materialize_interpreter(in_a_stream(vec![source, stage, sink]), None).expect("an island");
    let host = Host::Hosted(Box::new(Hosted { system, materializer, island, value, orders }));
    Self { world, operator, prefix, signals, demand, host }
  }

  fn turned_host(&mut self) -> &mut Turned {
    match &mut self.host {
      | Host::Turned(host) => host,
      | Host::Hosted(_) => panic!("flatMapPrefix has no tail"),
    }
  }

  fn settle(&mut self) {
    match &mut self.host {
      | Host::Turned(host) => {
        while pump(&mut host.graph) | host.subscription.as_mut().is_some_and(|tail| pump(&mut tail.graph)) {}
      },
      | Host::Hosted(host) => {
        host.system.run_until_idle();
      },
    }
  }

  /// Emits the next element, which the operator must have asked for.
  fn push(&mut self) {
    let element = {
      let mut seen = self.world.seen();
      assert!(std::mem::take(&mut seen.demanded), "the operator asks for an element");
      seen.offered += 1;
      u8::try_from(seen.offered).expect("a few elements")
    };
    self.signals.invoke(Signal::Element(element));
  }

  fn cancel_downstream(&mut self) {
    self.world.seen().downstream = Downstream::Cancelled;
    self.demand.invoke(Demand::Cancel);
  }

  fn order(&self, order: Order) {
    let Host::Hosted(host) = &self.host else { panic!("prefixAndTail has no nested flow") };
    let orders = host.orders.lock().expect("orders").clone();
    orders.expect("a nested flow").invoke(order);
  }

  fn drive(&mut self, action: &str) {
    match action {
      | "DownstreamPull" => {
        self.world.seen().downstream = Downstream::Asked;
        self.demand.invoke(Demand::Pull);
      },
      | "PushPrefixElement" | "PassElement" => self.push(),
      | "NestedFlowEmits" => self.order(Order::Emit),
      | "NestedFlowCompletesOutput" => self.order(Order::CompleteOutput),
      | "NestedFlowCancelsInput" => self.order(Order::CancelInput),
      | "TailSubscribeAndPull" => {
        let subscription = Subscription::start(&self.world);
        self.turned_host().subscription = Some(subscription);
      },
      | "TailSubscriberCancel" => {
        self.world.seen().subscriber = TailState::TailCancelled;
        self.turned_host().subscription.as_ref().expect("a subscriber").demand.invoke(Demand::Cancel);
      },
      | "TailSubscriptionTimeoutCancel" => {
        let host = self.turned_host();
        host.clock.advance(Duration::from_secs(5));
        host.registry.fire_due(&mut host.graph, EVENTS);
      },
      | "EarlyDownstreamCancel" | "LateDownstreamCancel" => self.cancel_downstream(),
      | "OnUpstreamFinish" => {
        self.world.seen().upstream_closed = true;
        self.signals.invoke(Signal::Complete);
      },
      | "OnUpstreamFailure" => {
        self.world.seen().upstream_closed = true;
        self.signals.invoke(Signal::Fail);
      },
      | "AbruptTerminatePostStop" => match &mut self.host {
        | Host::Turned(host) => host.graph.try_abort(StreamError::from_message("abrupt")),
        | Host::Hosted(host) => host.materializer.shutdown(),
      },
      | other => panic!("unknown action {other}"),
    }
    self.settle();
  }

  fn value(&self) -> MatValue {
    let Host::Hosted(host) = &self.host else { return MatValue::NoValue };
    match host.value.value() {
      | None => MatValue::Pending,
      | Some(Ok(())) => MatValue::Materialized,
      | Some(Err(error)) if error.downcast_ref::<NeverMaterializedError>().is_some() => MatValue::NeverMaterialized,
      | Some(Err(error)) if error.downcast_ref::<AbruptStageTerminationError>().is_some() => MatValue::AbruptlyStopped,
      | Some(Err(error)) => panic!("unexpected materialized failure {error}"),
    }
  }

  fn observe(&self) -> Observation {
    let stopped = match &self.host {
      | Host::Turned(host) => host.graph.stage(STAGE).is_finalized(),
      | Host::Hosted(host) => host.island.is_terminated(),
    };
    let value = self.value();
    let seen = self.world.seen();
    let taken = seen.prefixes.first().map_or(seen.offered, Vec::len);
    let signed = |count: usize| i64::try_from(count).expect("a small count");
    Observation {
      operator: self.operator,
      prefix_left: signed(self.prefix) - signed(taken),
      handovers: seen.prefixes.len(),
      passed: seen.passed.len(),
      received: seen.received.len(),
      tail: seen.offered_tail.as_ref().map_or(seen.subscriber, unsubscribed),
      nested_input: seen.nested_input,
      nested_output: seen.nested_output,
      value,
      cancel_deferred: seen.downstream == Downstream::Cancelled && seen.prefixes.is_empty() && !stopped,
      upstream_closed: seen.upstream_closed,
      downstream: seen.downstream,
      stopped,
    }
  }
}

/// The state of a tail without a subscriber, which only its `Debug` text shows.
fn unsubscribed(tail: &SubSource<u8>) -> TailState {
  let text = format!("{tail:?}");
  [
    ("Uninitialized", TailState::TailOffered),
    ("Completed", TailState::TailCompleted),
    ("TimedOut", TailState::TailTimedOut),
  ]
  .into_iter()
  .find_map(|(phase, tail)| text.contains(phase).then_some(tail))
  .unwrap_or(TailState::TailFailed)
}

#[derive(Default, Debug)]
struct Progress {
  steps: usize,
  action: String,
  difference: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(transparent)]
struct Compared {
  state: Observation,
  #[serde(skip)]
  progress: Option<Rc<RefCell<Progress>>>,
}

impl PartialEq for Compared {
  fn eq(&self, actual: &Self) -> bool {
    if self.state == actual.state {
      return true;
    }
    let expected = to_value(&self.state).expect("the model's state");
    let observed = to_value(&actual.state).expect("the operator's state");
    let fields = expected.as_object().expect("a record");
    let differences: Vec<String> = fields
      .iter()
      .filter(|(field, want)| observed[*field] != **want)
      .map(|(field, want)| format!("{field}: expected {}, got {}", plain(want), plain(&observed[field])))
      .collect();
    let mut progress = actual.progress.as_ref().expect("implementation state").borrow_mut();
    let message = format!("step {} {}: {}", progress.steps - 1, progress.action, differences.join("; "));
    progress.difference.get_or_insert(message);
    false
  }
}

fn plain(value: &serde_json::Value) -> String {
  value.get("tag").and_then(serde_json::Value::as_str).map_or_else(|| value.to_string(), str::to_owned)
}

struct PrefixDriver {
  thrower: Thrower,
  harness: Option<Harness>,
  progress: Rc<RefCell<Progress>>,
}

impl ReplayDriver for PrefixDriver {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let mut progress = self.progress.borrow_mut();
    progress.steps += 1;
    progress.action = step.action_taken().to_owned();
    if step.action_taken() == "Init" {
      let operator = Operator::deserialize(step.nondet_pick("operator").expect("an operator").clone())?;
      let prefix = usize::deserialize(step.nondet_pick("prefix").expect("a prefix").clone())?;
      self.harness = Some(Harness::new(operator, prefix, self.thrower));
      return Ok(());
    }
    self.harness.as_mut().expect("a started operator").drive(step.action_taken());
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Compared> {
    let state = self.harness.as_ref().expect("a started operator").observe();
    Ok(Compared { state, progress: Some(self.progress.clone()) })
  }
}

impl State<PrefixDriver> for Compared {
  fn from_driver(driver: &PrefixDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for PrefixDriver {
  type State = Compared;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

fn replay(run: &str) -> Result<usize, String> {
  replay_with(run, Thrower::Factory)
}

fn replay_with(run: &str, thrower: Thrower) -> Result<usize, String> {
  let config = TestRunner {
    test_name: run.into(),
    gen_config: TestConfig {
      spec: SPEC.into(),
      main: None,
      test: run.into(),
      max_samples: Some(1),
      seed: "0x1132".into(),
    },
  };
  let progress = Rc::new(RefCell::new(Progress::default()));
  let driver = PrefixDriver { thrower, harness: None, progress: progress.clone() };
  let result = match ReplayMode::from_env().expect("a replay mode") {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver),
    | ReplayMode::Live => run_test(driver, config),
  };
  let mut report = progress.borrow_mut();
  match (result, report.difference.take()) {
    | (Ok(()), None) => Ok(report.steps),
    | (Err(_), Some(difference)) => Err(difference),
    | (status, difference) => panic!("{run}: replay status {status:?}, difference {difference:?}"),
  }
}

#[test]
#[ignore = "MBT replay: requires Quint or the trace cache"]
fn substream_prefix_tail_replays_all_runs() {
  for (run, states) in [
    ("prefixAndTailSubscribeAndCompleteTest", 7),
    ("prefixAndTailSubscriptionTimeoutTest", 5),
    ("prefixAndTailZeroTakeCountTest", 5),
    ("prefixAndTailShortInputWaitsForDemandTest", 3),
    ("prefixAndTailFailureBeforePrefixTest", 4),
    ("prefixAndTailFailureBehindPrefixTest", 6),
    ("prefixAndTailMasterCancelTest", 4),
    ("prefixAndTailTailCancelTest", 6),
    ("flatMapPrefixDeferredCancelTest", 7),
    ("flatMapPrefixCancelBeforePullRequestsPrefixTest", 5),
    ("flatMapPrefixCancelWithoutPrefixTest", 4),
    ("flatMapPrefixEmptyUpstreamEmitsTest", 5),
    ("flatMapPrefixNoPropagateAndUpstreamFailTest", 3),
    ("flatMapPrefixNestedFlowCancelsInputAndEmitsTest", 7),
    ("flatMapPrefixNestedFlowOutlivesDownstreamTest", 5),
    ("flatMapPrefixLateCancelTest", 5),
    ("flatMapPrefixUpstreamFailureBeforeMatTest", 3),
    ("flatMapPrefixUpstreamFailureAfterMatTest", 7),
    ("flatMapPrefixFactoryFailureTest", 4),
    ("flatMapPrefixFactoryFailureAfterCancelTest", 4),
    ("flatMapPrefixAbruptTerminationTest", 4),
    ("flatMapPrefixAbruptTerminationAfterMatTest", 6),
  ] {
    assert_eq!(replay(run), Ok(states), "{run}");
  }
  for run in ["flatMapPrefixFactoryFailureTest", "flatMapPrefixFactoryFailureAfterCancelTest"] {
    assert_eq!(replay_with(run, Thrower::NestedMaterialization), Ok(4), "{run} with a failing nested materialization");
  }
}

#[test]
#[ignore = "MBT negative controls: requires Quint or the trace cache"]
fn substream_prefix_tail_rejects_mutants() {
  for (run, difference) in [
    ("bugDropDeferredCancelOnMaterializeTest", "step 4 PushPrefixElement: nestedOutput: expected Open, got Closed"),
    (
      "bugStopLeavesMatPromisePendingTest",
      "step 1 AbruptTerminatePostStop: value: expected Pending, got AbruptlyStopped",
    ),
    ("bugReentrantDoubleMaterializeTest", "step 4 PassElement: handovers: expected 2, got 1"),
    (
      "bugTimeoutLeavesTailOpenTest",
      "step 4 TailSubscriptionTimeoutCancel: tail: expected TailOffered, got TailTimedOut",
    ),
    ("bugPrefixLeftUnderflowTest", "step 5 PassElement: prefixLeft: expected -1, got 0"),
    (
      "bugEagerCancelIgnoresPropagateTest",
      "step 2 EarlyDownstreamCancel: cancelDeferred: expected false, got true; stopped: expected true, got false; \
       upstreamClosed: expected true, got false; value: expected NeverMaterialized, got Pending",
    ),
    ("bugCancelStopsNestedInputTest", "step 2 LateDownstreamCancel: nestedInput: expected Closed, got Open"),
  ] {
    assert_eq!(replay(run), Err(difference.to_owned()), "{run}");
  }
  assert_eq!(
    replay_with("bugNestedFailureEndsAbruptlyTest", Thrower::NestedMaterialization),
    Err("step 3 PushPrefixElement: value: expected AbruptlyStopped, got NeverMaterialized".to_owned()),
  );
}
