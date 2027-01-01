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

//! Replays `specs/interface/foreach_sink_contract.qnt` on `ForeachSink` behind an upstream that does only what
//! the spec says. The strategy reaches the sink through `ForeachSink::with_attributes`.

use std::{
  error::Error,
  fmt,
  panic::panic_any,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
  },
};

use fraktor_stream_domain::supervision::SupervisionDirective;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::Source,
  error::{AbruptStageTerminationError, StreamError},
  graph_ops::GraphFragment,
  operators::sink::{ForeachSink, SinkCompletion},
  shape::Outlet,
  supervision::SupervisionDecider,
  traversal::Keep,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  buffer_owner::sink_of,
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/foreach_sink_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("eachElementTest", 6),
  ("theLastElementComesFirstTest", 3),
  ("emptyStreamTest", 2),
  ("firstErrorTest", 2),
  ("anErrorOfTheUpstreamIsNotResumedTest", 3),
  ("theProcedureThrowsForTheLastElementTest", 3),
  ("theProcedureThrowsTest", 3),
  ("resumeDropsTheElementTest", 4),
  ("restartDropsTheElementTest", 4),
  ("restartDropsTheLastElementTest", 2),
  ("abruptTerminationTest", 4),
  ("aShutdownAfterTheEndChangesNothingTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugCompletesBeforeTheLastCall",
    run: "theLastElementComesFirstTest",
    edits: &[("completed(gave(s, element, answer))", "gave(completed(s), element, answer)")],
    violates: ("noCallAfterTheEnd", "giveTheLast"),
    diverges: "theLastElementComesFirstTest step 2 GiveTheLast.late: expected true, got false",
  },
  Mutant {
    name: "BugCompletesWithAnElement",
    run: "abruptTerminationTest",
    edits: &[("failed(called, element) else called", "failed(called, element) else { ...called, value: Done }")],
    violates: ("doneIsTheEndOfTheUpstream", "give"),
    diverges: r#"abruptTerminationTest step 1 Give.value: expected {"tag":"Done"}, got {"tag":"Pending"}"#,
  },
  Mutant {
    name: "BugTheFailureOfTheProcedureIsDropped",
    run: "theProcedureThrowsTest",
    edits: &[("if (s.strategy == Stop)", "if (false)")],
    violates: ("stopFailsTheStream", "giveTheLast"),
    diverges: "theProcedureThrowsTest step 2 Give.asked: expected true, got false",
  },
  Mutant {
    name: "BugTheFailureOfTheProcedureCompletes",
    run: "theProcedureThrowsTest",
    edits: &[("value: FailedWithTheProcedure(element)", "value: Done")],
    violates: ("stopFailsTheStream", "giveTheLast"),
    diverges: r#"theProcedureThrowsTest step 2 Give.value: expected {"tag":"Done"}, got {"tag":"FailedWithTheProcedure","value":2}"#,
  },
  Mutant {
    name: "BugRestartFailsTheStream",
    run: "restartDropsTheLastElementTest",
    edits: &[("if (s.strategy == Stop)", "if (s.strategy != Resume)")],
    violates: ("onlyStopFailsTheStream", "give"),
    diverges: r#"restartDropsTheLastElementTest step 1 GiveTheLast.value: expected {"tag":"FailedWithTheProcedure","value":1}, got {"tag":"Done"}"#,
  },
  Mutant {
    name: "BugAnErrorOfTheUpstreamCompletes",
    run: "firstErrorTest",
    edits: &[("upstream: Broken, value: FailedWithTheUpstream }", "upstream: Broken, value: Done }")],
    violates: ("theErrorOfTheUpstreamPasses", "upstreamBreaks"),
    diverges: r#"firstErrorTest step 1 UpstreamBreaks.value: expected {"tag":"Done"}, got {"tag":"FailedWithTheUpstream"}"#,
  },
  Mutant {
    name: "BugAShutdownCompletes",
    run: "abruptTerminationTest",
    edits: &[("upstream: Aborted, value: FailedAbruptly }", "upstream: Aborted, value: Done }")],
    violates: ("aShutdownFailsTheValue", "materializerShutsDown"),
    diverges: r#"abruptTerminationTest step 2 MaterializerShutsDown.value: expected {"tag":"Done"}, got {"tag":"FailedAbruptly"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  Resume,
  Restart,
}

impl Strategy {
  const fn directive(self) -> SupervisionDirective {
    match self {
      | Self::Stop => SupervisionDirective::Stop,
      | Self::Resume => SupervisionDirective::Resume,
      | Self::Restart => SupervisionDirective::Restart,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Answer {
  Returns,
  Throws,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Upstream {
  Running,
  Completed,
  Broken,
  Cancelled,
  Aborted,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Value {
  Pending,
  Done,
  FailedWithTheUpstream,
  FailedWithTheProcedure(u32),
  FailedAbruptly,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  strategy: Strategy,
  called: Vec<u32>,
  late: bool,
  decided: usize,
  asked: bool,
  upstream: Upstream,
  value: Value,
}

/// The failure of the procedure for one element.
#[derive(Debug)]
struct Failed(u32);

impl fmt::Display for Failed {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "the procedure fails for {}", self.0)
  }
}

impl Error for Failed {}

/// The procedure that the user gives to the sink.
#[derive(Default)]
struct Procedure {
  called: Vec<u32>,
  /// A call found the value completed.
  late: bool,
  /// What it does with the next element.
  answer: Option<Answer>,
}

struct Bench {
  system: RestingSystem,
  strategy: Strategy,
  procedure: Arc<Mutex<Procedure>>,
  decided: Arc<AtomicUsize>,
  upstream: PortUser,
  upstream_end: Option<Upstream>,
  cause: StreamError,
  completion: SinkCompletion,
}

impl Bench {
  fn start(system: RestingSystem, strategy: Strategy) -> Self {
    let (procedure, decided) = (Arc::new(Mutex::new(Procedure::default())), Arc::new(AtomicUsize::new(0)));
    let (called, asked) = (procedure.clone(), decided.clone());
    let value: Arc<OnceLock<SinkCompletion>> = Arc::default();
    let seen_value = value.clone();
    let sink = ForeachSink::new(move |element: u32| {
      let late = seen_value.get().expect("the stream gives its value before an element").is_completed();
      let answer = {
        let mut procedure = called.lock().expect("procedure");
        procedure.called.push(element);
        procedure.late |= late;
        procedure.answer.take().expect("the upstream gives one element at a time")
      };
      if matches!(answer, Answer::Throws) {
        panic_any(StreamError::from_error(Failed(element)));
      }
    })
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::new(move |_error| {
      asked.fetch_add(1, Ordering::SeqCst);
      strategy.directive()
    })));
    let upstream = PortUser::default();
    let stage = upstream.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
    let source = Source::from_graph(GraphFragment::from_stage(stage));
    let completion = source.to_mat(sink_of(sink), Keep::right).run(&system.materializer).expect("a running stream");
    assert!(value.set(completion.clone()).is_ok(), "one materialization");
    let cause = StreamError::from_message("the upstream broke");
    let mut bench = Self { system, strategy, procedure, decided, upstream, upstream_end: None, cause, completion };
    bench.system.rest();
    bench
  }

  fn answer(&self, step: &dyn StepView) -> u32 {
    self.procedure.lock().expect("procedure").answer = Some(pick(step, "answer"));
    pick(step, "element")
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Give" => self.upstream.act(Act::Give(self.answer(step))),
      | "GiveTheLast" => {
        self.upstream_end = Some(Upstream::Completed);
        self.upstream.act(Act::GiveTheLast(self.answer(step)));
      },
      | "UpstreamCompletes" => {
        self.upstream_end = Some(Upstream::Completed);
        self.upstream.act(Act::Complete);
      },
      | "UpstreamBreaks" => {
        self.upstream_end = Some(Upstream::Broken);
        self.upstream.act(Act::Fail(self.cause.clone()));
      },
      | "MaterializerShutsDown" => {
        if !self.completion.is_completed() {
          self.upstream_end = Some(Upstream::Aborted);
        }
        self.system.materializer.shutdown();
      },
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn value(&self) -> Value {
    match self.completion.value() {
      | None => Value::Pending,
      | Some(Ok(())) => Value::Done,
      | Some(Err(error)) if error.same_instance(&self.cause) => Value::FailedWithTheUpstream,
      | Some(Err(error)) if error.downcast_ref::<AbruptStageTerminationError>().is_some() => Value::FailedAbruptly,
      | Some(Err(error)) => {
        Value::FailedWithTheProcedure(error.downcast_ref::<Failed>().expect("the spec has no other failure").0)
      },
    }
  }

  fn seen(&self) -> Seen {
    let sight = self.upstream.sight();
    let upstream = match (sight.output_end, self.upstream_end) {
      | (Some("cancelled"), _) => Upstream::Cancelled,
      | (_, Some(end)) => end,
      | _ => Upstream::Running,
    };
    let procedure = self.procedure.lock().expect("procedure");
    Seen {
      strategy: self.strategy,
      called: procedure.called.clone(),
      late: procedure.late,
      decided: self.decided.load(Ordering::SeqCst),
      asked: sight.asked && upstream == Upstream::Running,
      upstream,
      value: self.value(),
    }
  }
}

struct Foreach {
  threads: bool,
  bench: Option<Bench>,
}

impl Foreach {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Foreach {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Begin" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "strategy")));
    } else {
      self.bench.as_mut().expect("a run starts with `Begin`").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Begin`").seen())
  }
}

impl Driver for Foreach {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Foreach> for Seen {
  fn from_driver(driver: &Foreach) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Foreach {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = self.bench.take() {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn foreach_sink_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Foreach::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn foreach_sink_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Foreach::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn foreach_sink_follows_the_cached_runs() {
  replay_cached_runs("foreach_sink_contract", RUNS, Foreach::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn foreach_sink_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Foreach::on_this_thread);
}
