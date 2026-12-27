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

//! Real-path `quint-connect` replay of `specs/interface/dsl_materialization_contract.qnt`: `Source`,
//! `Flow`, `Sink` and `RunnableGraph` on `ActorGraphInterpreter` actors, whose dispatchers the test steps.

use std::{
  cell::RefCell,
  collections::BTreeSet,
  future::Future,
  mem,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
  dsl::{Flow, RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::GraphFlow,
  materializer::{MaterializerState, StreamMaterializer},
  operators::MapStage,
  stage_actor::StreamSupervisor,
  traversal::{Keep, NotUsed},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  drive::drive_until,
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant},
  step_executor::StepExecutor,
};

const SPEC: &str = "specs/interface/dsl_materialization_contract.qnt";
const ELEMENTS: i32 = 100;
const CALLER: &str = "caller";
/// The dispatcher of the materializer (`AttributesSpec.scala:721-735`). The one of the system runs its loggers too.
const DEFAULT: &str = "default";

const RUNS: &[(&str, usize)] = &[
  ("fusedStreamTest", 7),
  ("asyncStreamTest", 8),
  ("dispatcherOnTheBoundaryTest", 9),
  ("surroundingDispatcherTest", 9),
  ("lastDispatcherOnAPartTest", 8),
  ("dispatcherOfTheGraphTest", 9),
  ("modulesOnlyTest", 6),
  ("deferredFlowTest", 7),
  ("runsTwiceTest", 8),
  ("refusedAfterShutdownTest", 6),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "ModuleRunsOnAnActorMutant",
    run: "modulesOnlyTest",
    edits: &[("staged: island.staged or staged", "staged: true")],
    violates: ("inv_an_actor_per_part_with_a_stage", "runStream"),
    diverges: "modulesOnlyTest step 4 Run.actors: expected 2, got 0",
  },
  Mutant {
    name: "AsyncIsFusedMutant",
    run: "asyncStreamTest",
    edits: &[(
      "open' = if (islands.get(open).staged and open < 4) open + 1 else open,",
      "open' = if (dispatcher != \"\" and islands.get(open).staged and open < 4) open + 1 else open,",
    )],
    violates: ("inv_an_actor_per_part_with_a_stage", "runStream"),
    diverges: "asyncStreamTest step 6 Run.actors: expected 1, got 2",
  },
  Mutant {
    name: "DispatcherIsIgnoredMutant",
    run: "deferredFlowTest",
    edits: &[("{ ...island, dispatcher: dispatcher, part: part }", "{ ...island, part: part }")],
    violates: ("inv_the_inner_dispatcher_runs_a_flow", "deliver"),
    diverges: "deferredFlowTest step 6 Deliver.ran: expected [\"default\"], got [\"two\"]",
  },
  Mutant {
    name: "OuterDispatcherWinsMutant",
    run: "surroundingDispatcherTest",
    edits: &[("(island.dispatcher == \"\" or island.part == part)", "true")],
    violates: ("inv_the_inner_dispatcher_runs_a_flow", "deliver"),
    diverges: "surroundingDispatcherTest step 8 Deliver.ran: expected [\"two\",\"two\"], got [\"one\",\"two\"]",
  },
  Mutant {
    name: "CallerRunsTheStreamMutant",
    run: "fusedStreamTest",
    edits: &[("      ran' = [],\n      runs' = runs + 1,", "      ran' = [\"caller\"],\n      runs' = runs + 1,")],
    violates: ("inv_the_caller_runs_nothing", "runStream"),
    diverges: "fusedStreamTest step 5 Run.ran: expected [\"caller\"], got []",
  },
  Mutant {
    name: "RunsAfterShutdownMutant",
    run: "refusedAfterShutdownTest",
    edits: &[("val accepted = not(shut)", "val accepted = true")],
    violates: ("inv_no_run_after_shutdown", "runStream"),
    diverges: "refusedAfterShutdownTest step 5 Run.actors: expected 1, got 0",
  },
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Observation {
  outcome: String,
  actors: i64,
  received: i64,
  ran: Vec<String>,
  shut: bool,
}

/// Who runs right now, and who ran each flow since the last `run`.
struct Trail {
  now: &'static str,
  flows: Vec<BTreeSet<&'static str>>,
}

impl Trail {
  fn enter(trail: &Mutex<Self>, flow: usize) {
    let mut trail = trail.lock().unwrap();
    let now = trail.now;
    trail.flows[flow].insert(now);
  }
}

/// The subscriber at the end of one run, which asks for nothing until the test does.
#[derive(Default)]
struct Output {
  subscription: Mutex<Option<Arc<dyn Subscription>>>,
  items: Mutex<Vec<i32>>,
  ended: Mutex<Option<Result<(), String>>>,
}

impl Subscriber<i32> for Output {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.subscription.lock().unwrap() = Some(subscription);
    Ok(())
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.items.lock().unwrap().push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    *self.ended.lock().unwrap() = Some(Err(error.to_string()));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    *self.ended.lock().unwrap() = Some(Ok(()));
    Ok(())
  }
}

/// Gives all elements to each subscriber, on whatever thread asks for them.
struct Elements;

impl Publisher<i32> for Elements {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    let elements = ActorOutputBoundary::new();
    (0..ELEMENTS).for_each(|element| elements.offer_upstream(element));
    elements.complete_upstream();
    elements.subscribe(Arc::new(Owning { subscriber, elements: elements.clone() }))
  }
}

/// Keeps `elements` alive as long as its subscriber, since a subscription refers to it weakly.
struct Owning {
  subscriber: Arc<dyn Subscriber<i32>>,
  elements: Arc<ActorOutputBoundary<i32>>,
}

impl Subscriber<i32> for Owning {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.subscriber.on_subscribe(Arc::new(Handle(self.elements.clone())))
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.subscriber.on_next(element)
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.subscriber.on_error(error)
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.subscriber.on_complete()
  }
}

struct Handle(Arc<ActorOutputBoundary<i32>>);

impl Subscription for Handle {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    self.0.request_more(n);
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.0.cancel_downstream();
    Ok(())
  }
}

enum Blueprint {
  Empty,
  Open(Source<i32>),
  Closed(RunnableGraph<NotUsed>),
}

struct World {
  system: ActorSystem,
  materializer: StreamMaterializer,
  dispatchers: Vec<(&'static str, StepExecutor)>,
  blueprint: Blueprint,
  trail: Arc<Mutex<Trail>>,
  output: Arc<Mutex<Arc<Output>>>,
  outcome: &'static str,
  actors: usize,
  /// Builds the same streams with the operators that name the kept value: `viaMat`, `toMat`, `mapMaterializedValue`.
  explicit: bool,
}

impl World {
  fn new(explicit: bool) -> Self {
    let dispatchers: Vec<_> = [DEFAULT, "one", "two"].map(|name| (name, StepExecutor::default())).into();
    let ids: Vec<_> = dispatchers.iter().map(|(name, executor)| (*name, executor)).collect();
    let system = StepExecutor::system("DslMaterializationMbt", &ids);
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let materializer =
      StreamMaterializer::from_attributes(Attributes::dispatcher(DEFAULT)).with_supervisor(&supervisor);
    Self {
      system,
      materializer,
      dispatchers,
      blueprint: Blueprint::Empty,
      trail: Arc::new(Mutex::new(Trail { now: CALLER, flows: Vec::new() })),
      output: Arc::default(),
      outcome: "None",
      actors: 0,
      explicit,
    }
  }

  /// A flow that adds 1000 to an element and says who runs it.
  fn flow(&self, deferred: bool) -> Flow<i32, i32, NotUsed> {
    let number = self.trail.lock().unwrap().flows.len();
    self.trail.lock().unwrap().flows.push(BTreeSet::new());
    let trail = self.trail.clone();
    let record = move |element| {
      Trail::enter(&trail, number);
      element + 1000
    };
    let recorded = if self.explicit {
      Flow::from_graph(GraphFlow::from_fn(record))
        .with_attributes(Attributes::name("record"))
        .via_mat(Flow::from_function(|element| element).via_stage(MapStage::new(|element: i32| element)), Keep::right)
        .add_attributes(Attributes::name("recorded"))
    } else {
      Flow::from_function(record)
    };
    if !deferred {
      return recorded;
    }
    let trail = self.trail.clone();
    Flow::from_materializer(move |_, _| {
      Trail::enter(&trail, number);
      Ok(recorded.clone())
    })
    .map_materialized_value(|_| NotUsed)
  }

  fn sink(&self) -> Sink<i32, NotUsed> {
    let latest = self.output.clone();
    Sink::from_subscriber_factory(move || {
      let output = Arc::new(Output::default());
      *latest.lock().unwrap() = output.clone();
      (output, NotUsed)
    })
  }

  fn via(&self, source: Source<i32>, flow: Flow<i32, i32, NotUsed>) -> Blueprint {
    Blueprint::Open(if self.explicit {
      source.map_materialized_value(|NotUsed| 7).via_mat(flow, Keep::right)
    } else {
      source.via(flow)
    })
  }

  fn close(&self, source: Source<i32>, sink: Sink<i32, NotUsed>) -> Blueprint {
    Blueprint::Closed(if self.explicit {
      let sink = sink.with_attributes(Attributes::name("end")).map_materialized_value(|NotUsed| 7);
      let kept = source.to_mat(sink.add_attributes(Attributes::name("output")), Keep::right);
      kept
        .map_materialized_value(|kept| assert_eq!(kept, 7, "the value of the sink"))
        .map_materialized_value(|()| NotUsed)
    } else {
      source.to(sink)
    })
  }

  /// Runs the actors on this thread, each under the name of its dispatcher, until `done` has a value.
  fn drive<T>(&mut self, what: &str, done: impl FnMut() -> Option<T>) -> T {
    let Self { system, dispatchers, trail, .. } = self;
    let (found, done) = (RefCell::new(None), RefCell::new(done));
    drive_until(system, |_| {
      for (name, executor) in &*dispatchers {
        trail.lock().unwrap().now = name;
        while executor.step() {}
      }
      trail.lock().unwrap().now = CALLER;
      *found.borrow_mut() = (done.borrow_mut())();
      found.borrow().is_some()
    });
    found.into_inner().unwrap_or_else(|| panic!("{what}"))
  }

  /// The stream actors that run now, as `MaterializerState.streamSnapshots` counts them.
  fn running(&mut self) -> usize {
    let mut answer = MaterializerState::stream_snapshots(&self.materializer).expect("a supervisor");
    self.drive("all stream actors answer", || {
      match Pin::new(&mut answer).poll(&mut Context::from_waker(Waker::noop())) {
        | Poll::Ready(streams) => Some(streams.expect("the snapshots").len()),
        | Poll::Pending => None,
      }
    })
  }

  fn edit(&mut self, open: impl FnOnce(&Self, Source<i32>) -> Blueprint) {
    let Blueprint::Open(source) = mem::replace(&mut self.blueprint, Blueprint::Empty) else {
      panic!("the stream has no open end");
    };
    self.blueprint = open(self, source);
  }

  fn attribute(&mut self, attributes: Attributes) {
    self.blueprint = match mem::replace(&mut self.blueprint, Blueprint::Empty) {
      | Blueprint::Empty => panic!("attributes need a stream"),
      | Blueprint::Open(source) => Blueprint::Open(source.add_attributes(attributes)),
      | Blueprint::Closed(graph) => Blueprint::Closed(graph.add_attributes(attributes)),
    };
  }

  fn run(&mut self) {
    self.trail.lock().unwrap().flows.iter_mut().for_each(BTreeSet::clear);
    *self.output.lock().unwrap() = Arc::default();
    let Blueprint::Closed(graph) = &self.blueprint else { panic!("the stream has an open end") };
    match graph.run(&self.materializer) {
      | Ok(NotUsed) => {
        self.outcome = "Running";
        self.actors = self.running();
      },
      | Err(error) => {
        assert!(error.to_string().contains("shut down"), "{error}");
        self.outcome = "Refused";
        self.actors = 0;
      },
    }
  }

  fn deliver(&mut self) {
    let output = self.output.clone();
    let subscription = self.drive("the subscriber is subscribed", || {
      let output = output.lock().unwrap().clone();
      let subscription = output.subscription.lock().unwrap().clone();
      subscription
    });
    subscription.request(i64::from(ELEMENTS)).expect("request");
    let ended = self.drive("the stream ends", || {
      let output = output.lock().unwrap().clone();
      let ended = output.ended.lock().unwrap().clone();
      ended
    });
    ended.expect("the stream completes");
    while self.running() > 0 {}
    self.outcome = "Completed";
    self.actors = 0;
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "FromElements" => self.blueprint = Blueprint::Open(Source::from_vec((0..ELEMENTS).collect())),
      | "FromPublisher" => self.blueprint = Blueprint::Open(Source::from_publisher(Arc::new(Elements))),
      | "ViaFlow" => self.edit(|world, source| world.via(source, world.flow(false))),
      | "ViaDeferredFlow" => self.edit(|world, source| world.via(source, world.flow(true))),
      | "Async" => self.attribute(Attributes::async_boundary()),
      | "DispatcherOne" => self.attribute(Attributes::dispatcher("one")),
      | "DispatcherTwo" => self.attribute(Attributes::dispatcher("two")),
      | "ToSubscriber" => self.edit(|world, source| world.close(source, world.sink())),
      | "ToDeferredSink" => self.edit(|world, source| {
        let sink = world.sink();
        world.close(source, Sink::from_materializer(move |_, _| Ok(sink.clone())).map_materialized_value(|_| NotUsed))
      }),
      | "Run" => self.run(),
      | "Deliver" => self.deliver(),
      | "Shutdown" => self.materializer.shutdown(),
      | other => panic!("unexpected action {other}"),
    }
  }

  fn observe(&self) -> Observation {
    let trail = self.trail.lock().unwrap();
    let everywhere = |hosts: &BTreeSet<&str>| hosts.iter().copied().collect::<Vec<_>>().join("+");
    // Until the stream ends only the calling thread is of interest: how far the islands run ahead is not.
    let ran = if self.outcome == "Completed" {
      trail.flows.iter().map(everywhere).collect()
    } else {
      trail.flows.iter().filter(|hosts| hosts.contains(CALLER)).map(everywhere).collect()
    };
    let output = self.output.lock().unwrap().clone();
    let items = output.items.lock().unwrap();
    let shift = 1000 * i32::try_from(trail.flows.len()).expect("few flows");
    assert!(items.iter().copied().eq(shift..shift + i32::try_from(items.len()).expect("few elements")), "{items:?}");
    Observation {
      outcome: self.outcome.into(),
      actors: i64::try_from(self.actors).expect("few actors"),
      received: i64::try_from(items.len()).expect("few elements"),
      ran,
      shut: self.materializer.is_shutdown(),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    let executors: Vec<_> = self.dispatchers.iter().map(|(_, executor)| executor).collect();
    StepExecutor::end(&mut self.system, &executors);
  }
}

#[derive(Default)]
struct DslDriver {
  world: Option<World>,
  explicit: bool,
}

impl DslDriver {
  fn explicit() -> Self {
    Self { world: None, explicit: true }
  }
}

impl ReplayDriver for DslDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(World::new(self.explicit)),
      | action => self.world.as_mut().expect("initialized").apply(action),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().expect("initialized").observe())
  }
}

impl State<DslDriver> for Observation {
  fn from_driver(driver: &DslDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for DslDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn dsl_materialization_replays_all_runs() {
  replay_mbt(SPEC, RUNS, DslDriver::default);
  replay_mbt(SPEC, RUNS, DslDriver::explicit);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn dsl_materialization_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, DslDriver::default);
}
