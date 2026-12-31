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

//! An operator that runs inner sources, in a running stream, for the specs that state what the streams around
//! it see. The main stream, the receiver and the inner sources do only what a spec says, and what they see is
//! read at their own ports.

use std::{
  panic,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, MutexGuard,
  },
};

use fraktor_stream_kernel::kernel::{
  dsl::{RunnableGraph, Sink, Source},
  error::StreamError,
  graph_ops::{GraphFragment, GraphStage},
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Phase {
  Running,
  Completed,
  Failed,
  Left,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Main {
  Open,
  Ended,
  Cancelled,
}

/// Where the error that the receiver got was raised.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
pub(crate) enum Reason {
  NoFailure,
  OfMain,
  OfFunction,
  OfSource,
  OfMaterialization,
  Substituted,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Seen {
  pub(crate) got: usize,
  pub(crate) last: u32,
  pub(crate) phase: Phase,
  pub(crate) main: Main,
  pub(crate) main_asked: bool,
  pub(crate) open: usize,
  pub(crate) asked: bool,
  pub(crate) at_once: bool,
  /// A spec that says nothing about the error leaves it out, and the replay does not compare it.
  #[serde(default, skip_serializing_if = "Option::is_none")]
  pub(crate) reason: Option<Reason>,
}

/// The errors of one test. They read the same, so only the instance tells where one was raised.
#[derive(Clone)]
struct Errors {
  main: StreamError,
  function: StreamError,
  source: StreamError,
  materialization: StreamError,
}

impl Errors {
  fn new() -> Self {
    let error = || StreamError::from_message("a failure");
    Self { main: error(), function: error(), source: error(), materialization: error() }
  }

  fn reason_of(&self, received: Option<&StreamError>) -> Reason {
    let Some(received) = received else {
      return Reason::NoFailure;
    };
    let raised = [
      (&self.main, Reason::OfMain),
      (&self.function, Reason::OfFunction),
      (&self.source, Reason::OfSource),
      (&self.materialization, Reason::OfMaterialization),
    ];
    raised.iter().find(|(error, _)| error.same_instance(received)).map_or(Reason::Substituted, |(_, reason)| *reason)
  }
}

/// What the function of the user makes of an element of the main stream. The next source of the test has
/// the number of the element.
const EMPTY: u32 = 100;
const BROKEN: u32 = 101;
pub(crate) const PANICKING: u32 = 102;
const FAILING_FUNCTION: u32 = 103;
const MADE_OF_EMPTY: u32 = 104;

pub(crate) type Sources = Arc<Mutex<Vec<PortUser>>>;

/// The function of the user.
pub(crate) type Create = Box<dyn Fn(u32) -> Result<Source<u32>, StreamError> + Send + Sync>;

/// Appends the operator of the spec, with a function of the user, to the main stream.
pub(crate) type Operator = fn(Source<u32>, Create) -> Source<u32>;

/// Wires the operator of the spec between the main stream and the receiver.
pub(crate) type Wire = fn(Source<u32>, Sink<u32, NotUsed>, Create) -> RunnableGraph<NotUsed>;

fn lock(sources: &Sources) -> MutexGuard<'_, Vec<PortUser>> {
  sources.lock().expect("sources")
}

fn source_of(user: &PortUser) -> Source<u32> {
  Source::from_graph(GraphFragment::from_stage(user.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0))))
}

fn create(sources: &Sources, errors: &Errors, element: u32) -> Result<Source<u32>, StreamError> {
  match element {
    | EMPTY => Ok(Source::empty()),
    | MADE_OF_EMPTY => Ok(Source::empty().named("made")),
    | BROKEN => Ok(Source::from_graph(GraphFragment::from_stage(BrokenStage(Some(errors.materialization.clone()))))),
    | PANICKING => Ok(Source::from_graph(GraphFragment::from_stage(BrokenStage(None)))),
    | FAILING_FUNCTION => Err(errors.function.clone()),
    | _ => {
      let user = PortUser::default();
      lock(sources).push(user.clone());
      Ok(source_of(&user))
    },
  }
}

/// A source whose logic cannot be created (`FailingInnerMat`, `FlowSwitchSpec.scala:122-131`): it fails with the
/// error, or it panics without one.
struct BrokenStage(Option<StreamError>);

impl GraphStage for BrokenStage {
  type Mat = NotUsed;
  type Shape = Outlet<u32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    _: Vec<usize>,
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    Err(self.0.clone().unwrap_or_else(|| panic::resume_unwind(Box::new("a panic"))))
  }
}

pub(crate) struct Bench {
  pub(crate) system: RestingSystem,
  pub(crate) main: PortUser,
  receiver: PortUser,
  pub(crate) sources: Sources,
  errors: Errors,
  /// How many elements the receiver has asked for.
  requests: usize,
  /// The receiver saw the completion in the step in which the main stream ended.
  at_once: Arc<AtomicBool>,
}

impl Bench {
  /// Starts a stream whose only operator is the one that `operator` appends. Its function makes the next
  /// source of the test of a number.
  pub(crate) fn start(system: RestingSystem, operator: Operator) -> Self {
    Self::start_with(system, move |main, sink, create| operator(main, create).to(sink))
  }

  /// Starts a stream whose wiring between main stream and receiver is built by `wire`.
  pub(crate) fn start_wired(system: RestingSystem, wire: Wire) -> Self {
    Self::start_with(system, wire)
  }

  fn start_with(
    system: RestingSystem,
    wire: impl FnOnce(Source<u32>, Sink<u32, NotUsed>, Create) -> RunnableGraph<NotUsed>,
  ) -> Self {
    let (main, receiver, sources) = (PortUser::default(), PortUser::default(), Sources::default());
    let sink =
      Sink::from_graph(GraphFragment::from_stage(receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0))));
    let errors = Errors::new();
    let (created, raised) = (sources.clone(), errors.clone());
    wire(source_of(&main), sink, Box::new(move |element| create(&created, &raised, element)))
      .run(&system.materializer)
      .expect("a running stream");
    let mut bench = Self { system, main, receiver, sources, errors, requests: 0, at_once: Arc::default() };
    bench.system.rest();
    bench
  }

  fn current(&self) -> PortUser {
    lock(&self.sources).last().expect("an inner source").clone()
  }

  fn push(&self) {
    let next = lock(&self.sources).len() + 1;
    self.main.act(Act::Give(u32::try_from(next).expect("a small number")));
  }

  /// The main stream does `acts` and then completes. The look at the receiver waits in the island from before
  /// that step on, so it comes behind the step and in front of any source that the step has started. The main
  /// stage stays for it.
  fn end_main(&self, acts: Vec<Act>) {
    let (main, receiver, at_once) = (self.main.clone(), self.receiver.clone(), self.at_once.clone());
    let look = move || at_once.store(receiver.sight().input_end == Some("completed"), Ordering::SeqCst);
    let queue_look = move || main.act(Act::All(vec![Act::Call(Box::new(look)), Act::KeepGoing(false)]));
    let step = [Act::KeepGoing(true), Act::Call(Box::new(queue_look))].into_iter().chain(acts).chain([Act::Complete]);
    self.main.act(Act::All(step.collect()));
  }

  /// Plays one step of a spec.
  pub(crate) fn act(&mut self, action: &str) {
    match action {
      | "MainPush" => self.push(),
      | "MainPushEmpty" => self.main.act(Act::Give(EMPTY)),
      | "MainPushEmptyLast" => self.end_main(vec![Act::Give(EMPTY)]),
      | "MainPushMadeOfEmptyLast" => self.end_main(vec![Act::Give(MADE_OF_EMPTY)]),
      | "MainPushBroken" => self.main.act(Act::Give(BROKEN)),
      | "MapFails" => self.main.act(Act::Give(FAILING_FUNCTION)),
      // The system does not rest in between, so on one thread the element or the completion is under way
      // when the stage switches.
      | "OvertakenElement" => {
        self.current().act(Act::Give(self.number()));
        self.push();
      },
      | "OvertakenFinish" => {
        self.current().act(Act::Complete);
        self.push();
      },
      | "SubPush" => self.current().act(Act::Give(self.number())),
      | "SubFinish" => self.current().act(Act::Complete),
      | "SubFail" => self.current().act(Act::Fail(self.errors.source.clone())),
      | "MainFinish" => self.end_main(Vec::new()),
      | "MainFail" => self.main.act(Act::Fail(self.errors.main.clone())),
      | "DownstreamPull" => {
        self.requests += 1;
        self.receiver.act(Act::Ask);
      },
      | "DownstreamCancel" => self.receiver.act(Act::CancelWithoutCause),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  /// The number of the current source, which it gives as its element.
  fn number(&self) -> u32 {
    u32::try_from(lock(&self.sources).len()).expect("a small number")
  }

  pub(crate) fn seen(&self) -> Seen {
    let sources = lock(&self.sources);
    let open: Vec<bool> =
      sources.iter().map(PortUser::sight).filter(|source| source.output_end.is_none()).map(|s| s.asked).collect();
    let (main, receiver) = (self.main.sight(), self.receiver.sight());
    assert!(receiver.got <= self.requests, "the receiver got an element that it has not asked for");
    Seen {
      got: receiver.got,
      last: receiver.last,
      phase: match receiver.input_end {
        | None => Phase::Running,
        | Some("completed") => Phase::Completed,
        | Some("failed") => Phase::Failed,
        | Some(_) => Phase::Left,
      },
      main: match main.output_end {
        | None => Main::Open,
        | Some("ended") => Main::Ended,
        | Some(_) => Main::Cancelled,
      },
      main_asked: main.output_end.is_none() && main.asked,
      open: open.len(),
      asked: open.contains(&true),
      at_once: self.at_once.load(Ordering::SeqCst),
      reason: Some(self.errors.reason_of(receiver.failure.as_ref())),
    }
  }
}

#[derive(Clone, Copy)]
enum Target {
  Operator(Operator),
  Wire(Wire),
}

/// Replays a spec whose state holds [`Seen`].
pub(crate) struct InnerSources {
  threads: bool,
  target: Target,
  bench: Option<Bench>,
}

impl InnerSources {
  pub(crate) const fn on_this_thread(operator: Operator) -> Self {
    Self { threads: false, target: Target::Operator(operator), bench: None }
  }

  pub(crate) const fn on_threads(operator: Operator) -> Self {
    Self { threads: true, target: Target::Operator(operator), bench: None }
  }

  pub(crate) const fn wired_on_this_thread(wire: Wire) -> Self {
    Self { threads: false, target: Target::Wire(wire), bench: None }
  }

  pub(crate) const fn wired_on_threads(wire: Wire) -> Self {
    Self { threads: true, target: Target::Wire(wire), bench: None }
  }
}

impl ReplayDriver for InnerSources {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(match self.target {
        | Target::Operator(operator) => Bench::start(system, operator),
        | Target::Wire(wire) => Bench::start_wired(system, wire),
      });
    } else {
      self.bench.as_mut().expect("a run starts with `Init`").act(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Init`").seen())
  }
}

impl Driver for InnerSources {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<InnerSources> for Seen {
  fn from_driver(driver: &InnerSources) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for InnerSources {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = &self.bench {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}
