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

//! Replays `specs/interface/lazy_source_contract.qnt` on `LazySource` between a receiver and a created
//! source that do only what the spec says.

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::{NeverMaterializedError, StreamError},
  graph_ops::{GraphFragment, GraphStage},
  operators::{basic_sources_sinks::SinkValue, lazy_future_unfold::LazySource, SourceStage},
  shape::{Inlet, Outlet},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/lazy_source_contract.qnt";
const CAUSE: &str = "the user's code failed";

const RUNS: &[(&str, usize)] = &[
  ("completesWithTheLastElementTest", 6),
  ("completesWithoutADemandTest", 4),
  ("emptyInnerSourceTest", 3),
  ("failsWithTheInnerSourceTest", 4),
  ("failedInnerSourceTest", 3),
  ("leavingBeforeADemandTest", 2),
  ("leavingAfterAnElementTest", 4),
  ("leavingWithADemandTest", 3),
  ("factoryFailsTest", 2),
  ("materializationFailsTest", 2),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugCompletesAtTheNextPull",
    run: "completesWithTheLastElementTest",
    edits: &[
      ("{ ...s, phase: Completed, inner: Ended }", "{ ...s, inner: Ended }"),
      // The stream still runs then, so the model does not rest.
      ("\n    .then(idle)", ""),
    ],
    violates: ("endsWithTheInnerSource", "innerGivesTheLast"),
    diverges: r#"completesWithTheLastElementTest step 4 InnerGivesTheLast.phase: expected {"tag":"Running"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugEndWaitsForADemand",
    run: "completesWithoutADemandTest",
    edits: &[("{ ...s, phase: Completed, inner: Ended }", "{ ...s, inner: Ended }")],
    violates: ("endsWithTheInnerSource", "innerGivesTheLast"),
    diverges: r#"completesWithoutADemandTest step 3 InnerCompletes.phase: expected {"tag":"Running"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugReadsAheadOfTheDemand",
    run: "leavingAfterAnElementTest",
    edits: &[("got: s.got + 1, inner: Unasked", "got: s.got + 1, inner: Asked")],
    violates: ("asksOnlyForADemand", "innerGives"),
    diverges: r#"leavingAfterAnElementTest step 2 InnerGives.inner: expected {"tag":"Asked"}, got {"tag":"Unasked"}"#,
  },
  Mutant {
    name: "BugForgetsTheFailureOfTheFactory",
    run: "factoryFailsTest",
    edits: &[("value: FailedWithCause, phase: Failed", "phase: Failed")],
    violates: ("theValueFollowsTheCreation", "request"),
    diverges: r#"factoryFailsTest step 1 Request.value: expected {"tag":"Pending"}, got {"tag":"FailedWithCause"}"#,
  },
  Mutant {
    name: "BugKeepsTheInnerSourceOfALeaver",
    run: "leavingAfterAnElementTest",
    edits: &[("{ ...s, phase: Left, inner: Cancelled }", "{ ...s, phase: Left }")],
    violates: ("leavingCancelsTheInnerSource", "downstreamLeaves"),
    diverges: r#"leavingAfterAnElementTest step 3 DownstreamLeaves.inner: expected {"tag":"Unasked"}, got {"tag":"Cancelled"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Creation {
  Created,
  FactoryFails,
  MaterializationFails,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Phase {
  Running,
  Completed,
  Failed,
  Left,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum MatValue {
  Pending,
  Materialized,
  FailedWithCause,
  NeverMaterialized,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Inner {
  Absent,
  Unasked,
  Asked,
  Ended,
  Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  creation: Creation,
  calls: usize,
  requested: usize,
  got: usize,
  phase: Phase,
  value: MatValue,
  inner: Inner,
}

fn cause() -> StreamError {
  StreamError::from_message(CAUSE)
}

type CreateLogic<M> = dyn Fn(usize, &CreateContext<'_>) -> Result<(StageLogic, M), StreamError> + Send + Sync;

/// A stage with one outlet.
struct Producer<M>(Box<CreateLogic<M>>);

impl<M: Send + 'static> GraphStage for Producer<M> {
  type Mat = M;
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
    outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, M), StreamError> {
    (self.0)(outlets[0], cx)
  }
}

struct Bench {
  system: RestingSystem,
  creation: Creation,
  calls: Arc<AtomicUsize>,
  requested: usize,
  inner: PortUser,
  receiver: PortUser,
  value: SinkValue<NotUsed>,
}

impl Bench {
  fn start(system: RestingSystem, creation: Creation) -> Self {
    let (inner, receiver, calls) = (PortUser::default(), PortUser::default(), Arc::new(AtomicUsize::new(0)));
    let (created, counted) = (inner.clone(), calls.clone());
    let lazy = LazySource::new(move || {
      counted.fetch_add(1, Ordering::SeqCst);
      let graph = match creation {
        | Creation::Created => GraphFragment::from_stage(created.clone().stage((0, 1), |stage| Outlet::new(stage, 0))),
        | Creation::FactoryFails => return Err(cause()),
        | Creation::MaterializationFails => GraphFragment::from_stage(Producer(Box::new(|_, _| Err(cause())))),
      };
      Ok(Source::<u32>::from_graph(graph))
    });
    let source = Producer(Box::new(move |outlet, cx| lazy.create_logic_and_materialized_value(outlet, cx)));
    let sink = receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0));
    let graph =
      Source::from_graph(GraphFragment::from_stage(source)).to(Sink::from_graph(GraphFragment::from_stage(sink)));
    let value = graph.run(&system.materializer).expect("a running stream");
    let mut bench = Self { system, creation, calls, requested: 0, inner, receiver, value };
    bench.system.rest();
    bench
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "Request" => {
        self.requested += 1;
        self.receiver.act(Act::Ask);
      },
      | "InnerGives" => self.inner.act(Act::Give(1)),
      | "InnerGivesTheLast" => {
        self.inner.act(Act::Give(1));
        self.inner.act(Act::Complete);
      },
      | "InnerCompletes" => self.inner.act(Act::Complete),
      | "InnerFails" => self.inner.act(Act::Fail(cause())),
      | "DownstreamLeaves" => self.receiver.act(Act::CancelWithoutCause),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn value(&self) -> MatValue {
    match self.value.value() {
      | None => MatValue::Pending,
      | Some(Ok(NotUsed)) => MatValue::Materialized,
      | Some(Err(error)) if error.to_string() == CAUSE => MatValue::FailedWithCause,
      | Some(Err(error)) if error.downcast_ref::<NeverMaterializedError>().is_some() => MatValue::NeverMaterialized,
      | Some(Err(error)) => panic!("unexpected failure of the value: {error}"),
    }
  }

  fn seen(&self) -> Seen {
    let (receiver, inner, value) = (self.receiver.sight(), self.inner.sight(), self.value());
    Seen {
      creation: self.creation,
      calls: self.calls.load(Ordering::SeqCst),
      requested: self.requested,
      got: receiver.got,
      phase: match receiver.input_end {
        | None => Phase::Running,
        | Some("completed") => Phase::Completed,
        | Some("failed") => Phase::Failed,
        | Some(_) => Phase::Left,
      },
      value,
      inner: match inner.output_end {
        | _ if value != MatValue::Materialized => Inner::Absent,
        | None if inner.asked => Inner::Asked,
        | None => Inner::Unasked,
        | Some("cancelled") => Inner::Cancelled,
        | Some(_) => Inner::Ended,
      },
    }
  }
}

struct Lazy {
  threads: bool,
  bench: Option<Bench>,
}

impl Lazy {
  fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Lazy {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "creation")));
    } else {
      self.bench.as_mut().expect("a run starts with `Begin`").apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Begin`").seen())
  }
}

impl Driver for Lazy {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Lazy> for Seen {
  fn from_driver(driver: &Lazy) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Lazy {
  /// A run on threads says nothing about threads if they have done nothing. A stream that is gone does
  /// not hold the factory: the inlet behind the created source and the stage do not keep each other alive.
  fn drop(&mut self) {
    if let Some(bench) = self.bench.take() {
      let calls = bench.calls.clone();
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
      drop(bench);
      assert_eq!(Arc::strong_count(&calls), 1, "the stream has let go of the factory");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lazy_source_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Lazy::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lazy_source_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Lazy::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn lazy_source_follows_the_cached_runs() {
  replay_cached_runs("lazy_source_contract", RUNS, Lazy::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lazy_source_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Lazy::on_this_thread);
}
