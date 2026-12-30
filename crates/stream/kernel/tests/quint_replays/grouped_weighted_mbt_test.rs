// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `specs/interface/grouped_weighted_contract.qnt` on `GroupedWeightedStage` between an upstream and a
//! downstream that do only what the spec says.
//!
//! The supervision strategy always resumes. The spec has none, so a stage that asked it would leave the spec.

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::{GraphFlow, GraphFragment},
  io::IllegalArgumentError,
  operators::windowing::GroupedWeightedStage,
  shape::{Inlet, Outlet},
  supervision::SupervisionDecider,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/grouped_weighted_contract.qnt";

const RUNS: &[(&str, usize)] = &[
  ("emptySourceTest", 4),
  ("weightlessElementsTest", 5),
  ("minimumIsTheWholeWeightTest", 6),
  ("groupAfterGroupTest", 8),
  ("lightGroupBehindAFullOneTest", 6),
  ("negativeMinimumTest", 2),
  ("zeroMinimumTest", 1),
  ("negativeWeightTest", 3),
  ("negativeWeightBehindALightGroupTest", 6),
  ("upstreamBreaksTest", 4),
  ("downstreamCancelsTest", 4),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugZeroIsAMinimum",
    run: "zeroMinimumTest",
    edits: &[("if (minWeight > 0) Open", "if (minWeight >= 0) Open")],
    violates: ("onlyAPositiveMinimumIsTaken", "init"),
    diverges: r#"zeroMinimumTest step 0 Build.end: expected {"tag":"Open"}, got {"tag":"Refused","value":"requirement failed: minWeight must be greater than 0"}"#,
  },
  // `GroupedWeightedStage` before this contract: it panicked without the prefix of `require`.
  Mutant {
    name: "BugTheRefusalNamesNoRequirement",
    run: "negativeMinimumTest",
    edits: &[(
      r#"MINIMUM_REFUSED = "requirement failed: minWeight must be greater than 0""#,
      r#"MINIMUM_REFUSED = "minWeight must be greater than 0""#,
    )],
    violates: ("onlyAPositiveMinimumIsTaken", "init"),
    diverges: r#"negativeMinimumTest step 0 Build.end: expected {"tag":"Refused","value":"minWeight must be greater than 0"}, got {"tag":"Refused","value":"requirement failed: minWeight must be greater than 0"}"#,
  },
  Mutant {
    name: "BugANegativeWeightIsTaken",
    run: "negativeWeightTest",
    edits: &[("if (weight < 0)", "if (weight < -1)")],
    violates: ("aNegativeWeightFailsTheStage", "give"),
    diverges: r#"negativeWeightTest step 2 Give.end: expected {"tag":"Open"}, got {"tag":"NegativeWeight","value":{"element":1,"weight":-1}}"#,
  },
  Mutant {
    name: "BugTheErrorSwapsWeightAndElement",
    run: "negativeWeightTest",
    edits: &[(
      "end: NegativeWeight({ weight: weight, element: element }) }",
      "end: NegativeWeight({ weight: element, element: weight }) }",
    )],
    violates: ("aNegativeWeightFailsTheStage", "give"),
    diverges: r#"negativeWeightTest step 2 Give.end: expected {"tag":"NegativeWeight","value":{"element":-1,"weight":1}}, got {"tag":"NegativeWeight","value":{"element":1,"weight":-1}}"#,
  },
  Mutant {
    name: "BugANegativeWeightLetsTheGroupOut",
    run: "negativeWeightBehindALightGroupTest",
    edits: &[(
      "{ ...taken, upstream: Cancelled, end: NegativeWeight",
      "{ ...taken, groups: s.groups.append(openGroup(s)), upstream: Cancelled, end: NegativeWeight",
    )],
    violates: ("everyGroupIsFull", "give"),
    diverges: r#"negativeWeightBehindALightGroupTest step 5 Give.groups: expected [[4],[3]], got [[4]]"#,
  },
  Mutant {
    name: "BugTheMinimumMustBePassed",
    run: "minimumIsTheWholeWeightTest",
    edits: &[("else if (weightOf(group) >= s.minWeight)", "else if (weightOf(group) > s.minWeight)")],
    violates: ("theOpenGroupIsLight", "give"),
    diverges: r#"minimumIsTheWholeWeightTest step 4 Give.groups: expected [], got [[3,3,3]]"#,
  },
  Mutant {
    name: "BugTheNextGroupInheritsTheWeight",
    run: "lightGroupBehindAFullOneTest",
    edits: &[(
      "else if (weightOf(group) >= s.minWeight)",
      "else if (weightOf(s.given.append(element)) >= s.minWeight)",
    )],
    violates: ("everyGroupIsFull", "give"),
    diverges: r#"lightGroupBehindAFullOneTest step 4 Give.groups: expected [[4],[3]], got [[4]]"#,
  },
  Mutant {
    name: "BugTheCompletionDropsTheLightGroup",
    run: "weightlessElementsTest",
    edits: &[("if (rest.length() > 0) s.groups.append(rest) else s.groups", "s.groups")],
    violates: ("aCompletionGivesEveryElement", "upstreamCompletes"),
    diverges: r#"weightlessElementsTest step 4 UpstreamCompletes.groups: expected [], got [[2,2]]"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Upstream {
  Waits,
  Asked,
  Completed,
  Broken,
  Cancelled,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum End {
  Open,
  Refused(String),
  Done,
  NegativeWeight { weight: i64, element: i64 },
  FailedWithTheUpstream,
  Left,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  min_weight: i64,
  given: Vec<u32>,
  groups: Vec<Vec<u32>>,
  upstream: Upstream,
  end: End,
}

/// `costOf` of the spec.
fn cost_of(element: u32) -> i64 {
  i64::from(element) - 2
}

/// The numbers in `Negative weight [$cost] for element [$elem] is not allowed` (`Ops.scala:817`).
fn blamed(message: &str) -> Option<End> {
  let numbers = message.strip_prefix("Negative weight [")?.strip_suffix("] is not allowed")?;
  let (weight, element) = numbers.split_once("] for element [")?;
  Some(End::NegativeWeight { weight: weight.parse().ok()?, element: element.parse().ok()? })
}

struct Bench {
  system: RestingSystem,
  min_weight: i64,
  refusal: Option<IllegalArgumentError>,
  given: Vec<u32>,
  groups: Arc<Mutex<Vec<Vec<u32>>>>,
  upstream_end: Option<Upstream>,
  upstream: PortUser,
  downstream: PortUser,
  cause: StreamError,
}

impl Bench {
  fn start(mut system: RestingSystem, min_weight: i64) -> Self {
    let (upstream, downstream) = (PortUser::default(), PortUser::default());
    let groups = Arc::new(Mutex::new(Vec::new()));
    let refusal = match GroupedWeightedStage::try_new(min_weight, |element| cost_of(*element)) {
      | Err(error) => Some(error),
      | Ok(stage) => {
        let source = upstream.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0));
        let sink = downstream.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0));
        let got = groups.clone();
        let count = Flow::from_function(move |group: Vec<u32>| {
          let mut got = got.lock().expect("groups");
          got.push(group);
          got.len() as u32
        });
        Source::from_graph(GraphFragment::from_stage(source))
          .via(Flow::from_graph(GraphFlow::from_flow_stage(stage)))
          .via(count)
          .to(Sink::from_graph(GraphFragment::from_stage(sink)))
          .add_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()))
          .run(&system.materializer)
          .expect("a running stream");
        None
      },
    };
    system.rest();
    let cause = StreamError::from_message("the upstream broke");
    Self { system, min_weight, refusal, given: vec![], groups, upstream_end: None, upstream, downstream, cause }
  }

  fn play(&mut self, step: &dyn StepView) {
    match step.action_taken() {
      | "Ask" => self.downstream.act(Act::Ask),
      | "Give" => {
        let element = pick(step, "element");
        self.given.push(element);
        self.upstream.act(Act::Give(element));
      },
      | "UpstreamCompletes" => {
        self.upstream_end = Some(Upstream::Completed);
        self.upstream.act(Act::Complete);
      },
      | "UpstreamBreaks" => {
        self.upstream_end = Some(Upstream::Broken);
        self.upstream.act(Act::Fail(self.cause.clone()));
      },
      | "DownstreamCancels" => self.downstream.act(Act::CancelWithoutCause),
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
  }

  fn upstream(&self) -> Upstream {
    let sight = self.upstream.sight();
    match (sight.output_end, self.upstream_end) {
      | (Some("cancelled"), _) => Upstream::Cancelled,
      | (_, Some(end)) => end,
      | _ if sight.asked => Upstream::Asked,
      | _ => Upstream::Waits,
    }
  }

  fn end(&self) -> End {
    if let Some(refusal) = &self.refusal {
      return End::Refused(refusal.to_string());
    }
    let sight = self.downstream.sight();
    match (sight.input_end, &sight.failure) {
      | (None, _) => End::Open,
      | (Some("completed"), _) => End::Done,
      | (Some("left"), _) => End::Left,
      | (_, Some(error)) if error.same_instance(&self.cause) => End::FailedWithTheUpstream,
      | (_, Some(error)) => error
        .downcast_ref::<IllegalArgumentError>()
        .and_then(|error| blamed(&error.to_string()))
        .unwrap_or_else(|| panic!("the spec has no such failure: {error}")),
      | (end, None) => panic!("the spec has no such end: {end:?}"),
    }
  }

  fn seen(&self) -> Seen {
    Seen {
      min_weight: self.min_weight,
      given: self.given.clone(),
      groups: self.groups.lock().expect("groups").clone(),
      upstream: self.upstream(),
      end: self.end(),
    }
  }
}

struct Grouping {
  threads: bool,
  bench: Option<Bench>,
}

impl Grouping {
  const fn on_this_thread() -> Self {
    Self { threads: false, bench: None }
  }

  const fn on_threads() -> Self {
    Self { threads: true, bench: None }
  }
}

impl ReplayDriver for Grouping {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Build" {
      let system = if self.threads { RestingSystem::on_threads() } else { RestingSystem::on_this_thread() };
      self.bench = Some(Bench::start(system, pick(step, "minWeight")));
    } else {
      self.bench.as_mut().expect("a run starts with `Build`").play(step);
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.bench.as_ref().expect("a run starts with `Build`").seen())
  }
}

impl Driver for Grouping {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Grouping> for Seen {
  fn from_driver(driver: &Grouping) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Grouping {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    if let Some(bench) = self.bench.take() {
      assert_eq!(bench.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
    }
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn grouped_weighted_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Grouping::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn grouped_weighted_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Grouping::on_threads);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn grouped_weighted_follows_the_cached_runs() {
  replay_cached_runs("grouped_weighted_contract", RUNS, Grouping::on_this_thread);
}

/// The cached traces on the thread pools.
#[test]
fn grouped_weighted_follows_the_cached_runs_on_threads() {
  replay_cached_runs("grouped_weighted_contract", RUNS, Grouping::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn grouped_weighted_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Grouping::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn grouped_weighted_rejects_the_mutants_on_threads() {
  assert_rejects_mutants(SPEC, MUTANTS, Grouping::on_threads);
}
