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

//! Replays `specs/interface/source_finders_contract.qnt` on real sources: the finders of `TraversalBuilder` read
//! the source, and the island of its stage comes from the traversal of a closed graph.

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphDsl,
  operators::{value_presented::ValuePresentedSource, MapStage},
  traversal::{IslandTag, TraversalBuilder, TraversalStep},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/source_finders_contract.qnt";
const FIRST: IslandTag = IslandTag::new("First");
const SECOND: IslandTag = IslandTag::new("Second");
const ELEMENT: i32 = 7;
const FAILURE: &str = "failure";

const RUNS: &[(&str, usize)] = &[
  ("theFirstIslandStaysTest", 4),
  ("anIslandOutlivesItsAttributesTest", 3),
  ("anAsyncBoundaryKeepsTheTagTest", 3),
  ("anIslandStaysWithItsStageTest", 4),
  ("anIslandHoldsEveryStageTest", 3),
  ("anIslandOutlivesAnotherValueTest", 5),
  ("sourceEmptyIsFoundTest", 3),
  ("sourceEmptyWithAnotherValueIsNotFoundTest", 2),
  ("sourceSingleIsFoundTest", 3),
  ("anIterableIsFoundTest", 2),
  ("sourceFailedIsFoundTest", 2),
  ("aStageBehindTheSourceHidesItTest", 3),
  ("anotherSourceIsNotFoundTest", 1),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugASourceMadeOfEmptyIsEmpty",
    run: "sourceEmptyIsFoundTest",
    edits: &[("bool = s.stage == Empty and s.form == Untouched", "bool = s.stage == Empty")],
    violates: ("onlySourceEmptyIsEmpty", "mapValue"),
    diverges: "sourceEmptyIsFoundTest step 1 AddName.empty: expected true, got false",
  },
  Mutant {
    name: "BugAnAsyncSourceIsFound",
    run: "sourceFailedIsFoundTest",
    edits: &[("bool = s.form != Rebuilt and not(s.isAsync)", "bool = s.form != Rebuilt")],
    violates: ("aFoundStageStandsAlone", "addAsync"),
    diverges: r#"sourceFailedIsFoundTest step 1 AddAsync.presented: expected {"tag":"Shows","value":{"tag":"Failed"}}, got {"tag":"Nothing"}"#,
  },
  Mutant {
    name: "BugASourceWithAnotherValueIsFound",
    run: "sourceSingleIsFoundTest",
    edits: &[("bool = s.form != Rebuilt and not(s.isAsync)", "bool = not(s.isAsync)")],
    violates: ("aFoundStageStandsAlone", "replaceAttributes"),
    diverges: r#"sourceSingleIsFoundTest step 2 MapValue.presented: expected {"tag":"Shows","value":{"tag":"Single"}}, got {"tag":"Nothing"}"#,
  },
  Mutant {
    name: "BugANameHidesTheStage",
    run: "sourceSingleIsFoundTest",
    edits: &[("bool = s.form != Rebuilt and not(s.isAsync)", "bool = s.form == Untouched and not(s.isAsync)")],
    violates: ("aBareStageIsFound", "makeSecondIsland"),
    diverges: r#"sourceSingleIsFoundTest step 1 AddName.presented: expected {"tag":"Nothing"}, got {"tag":"Shows","value":{"tag":"Single"}}"#,
  },
  Mutant {
    name: "BugAnyStageIsPresented",
    run: "anotherSourceIsNotFoundTest",
    edits: &[("if (s.stage != Other and isBare(s)) Shows", "if (isBare(s)) Shows")],
    violates: ("onlyAValueIsPresented", "startOther"),
    diverges: r#"anotherSourceIsNotFoundTest step 0 StartOther.presented: expected {"tag":"Shows","value":{"tag":"Other"}}, got {"tag":"Nothing"}"#,
  },
  Mutant {
    name: "BugTheLastTagWins",
    run: "theFirstIslandStaysTest",
    edits: &[("tag else s.first } else s", "tag else s.first } else { ...s, tag: tag }")],
    violates: ("theFirstTagStays", "addAsync"),
    diverges: r#"theFirstIslandStaysTest step 2 MakeSecondIsland.island: expected {"tag":"Second"}, got {"tag":"First"}"#,
  },
  Mutant {
    name: "BugAnAsyncSourceHasNoIsland",
    run: "anIslandOutlivesItsAttributesTest",
    edits: &[("if (isAsync) inIsland(s, GraphStage) else s", "s")],
    violates: ("anAsyncSourceHasAnIsland", "addAsync"),
    diverges: r#"anIslandOutlivesItsAttributesTest step 1 AddAsync.island: expected {"tag":"NoTag"}, got {"tag":"GraphStage"}"#,
  },
  Mutant {
    name: "BugTheIslandLeavesWithItsAttributes",
    run: "anIslandOutlivesItsAttributesTest",
    edits: &[("inIsland(s, GraphStage) else s", "inIsland(s, GraphStage) else { ...s, tag: NoTag }")],
    violates: ("theFirstTagStays", "replaceAttributes"),
    diverges: r#"anIslandOutlivesItsAttributesTest step 2 ReplaceAttributes.island: expected {"tag":"NoTag"}, got {"tag":"GraphStage"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Stage {
  Empty,
  Single,
  Iterable,
  Failed,
  Other,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag", content = "value")]
enum Found {
  Nothing,
  Shows(Stage),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Island {
  NoTag,
  GraphStage,
  First,
  Second,
}

impl From<IslandTag> for Island {
  fn from(tag: IslandTag) -> Self {
    match tag {
      | IslandTag::GRAPH_STAGE => Self::GraphStage,
      | FIRST => Self::First,
      | SECOND => Self::Second,
      | other => panic!("no step makes the island {}", other.name()),
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  empty: bool,
  single: bool,
  presented: Found,
  island: Island,
}

/// The stage that is found, which has to show the elements that the source was made of.
fn presented(source: &Source<i32>) -> Found {
  match TraversalBuilder::get_value_presented_source(source.graph()) {
    | None => Found::Nothing,
    | Some(ValuePresentedSource::Empty(_)) => Found::Shows(Stage::Empty),
    | Some(ValuePresentedSource::Single(stage)) => {
      assert_eq!(*stage.elem(), ELEMENT);
      Found::Shows(Stage::Single)
    },
    | Some(ValuePresentedSource::Iterable(stage)) => {
      assert_eq!(stage.elements(), [ELEMENT, ELEMENT]);
      Found::Shows(Stage::Iterable)
    },
    | Some(ValuePresentedSource::Failed(stage)) => {
      assert_eq!(stage.failure().to_string(), FAILURE);
      Found::Shows(Stage::Failed)
    },
  }
}

/// The tag of the innermost island around the first stage of a graph that ends `source` with a sink.
fn island(source: &Source<i32>) -> Island {
  let mut dsl = GraphDsl::new();
  let (outlet, value) = source.graph().add_to(&mut dsl).expect("the source");
  let (inlet, _) = Sink::<i32, _>::ignore().graph().add_to(&mut dsl).expect("the sink");
  dsl.connect(outlet, inlet).expect("two open ports");
  let graph = dsl.build(value).expect("a closed graph");
  let mut islands = Vec::new();
  for instruction in graph.traversal().steps() {
    match instruction {
      | TraversalStep::EnterIsland(tag) => islands.push(*tag),
      | TraversalStep::ExitIsland => drop(islands.pop()),
      | TraversalStep::MaterializeAtomic { .. } => break,
      | _ => {},
    }
  }
  islands.last().map_or(Island::NoTag, |tag| Island::from(*tag))
}

#[derive(Default)]
struct Builder(Option<Source<i32>>);

impl Builder {
  fn change(&mut self, change: impl FnOnce(Source<i32>) -> Source<i32>) {
    self.0 = Some(change(self.0.take().expect("a run starts with a source")));
  }
}

fn in_island(source: &Source<i32>, tag: IslandTag) -> Source<i32> {
  Source::from_graph(source.graph().clone().make_island(tag))
}

impl ReplayDriver for Builder {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "StartEmpty" => self.0 = Some(Source::empty()),
      | "StartSingle" => self.0 = Some(Source::single(ELEMENT)),
      | "StartIterable" => self.0 = Some(Source::from_vec(vec![ELEMENT, ELEMENT])),
      | "StartFailed" => self.0 = Some(Source::failed(StreamError::from_message(FAILURE))),
      | "StartOther" => self.0 = Some(Source::never()),
      | "MakeFirstIsland" => self.change(|source| in_island(&source, FIRST)),
      | "MakeSecondIsland" => self.change(|source| in_island(&source, SECOND)),
      | "AddName" => self.change(|source| source.named("name")),
      | "ReplaceAttributes" => self.change(|source| source.with_attributes(Attributes::name("other"))),
      | "AddAsync" => self.change(Source::async_boundary),
      | "MapValue" => self.change(|source| source.map_materialized_value(|value| value)),
      | "AppendFlow" => self.change(|source| source.via_stage(MapStage::new(|element: i32| element))),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let source = self.0.as_ref().expect("a run starts with a source");
    Ok(Seen {
      empty: TraversalBuilder::is_empty_source(source.graph()),
      single: TraversalBuilder::get_single_source(source.graph()).is_some_and(|stage| *stage.elem() == ELEMENT),
      presented: presented(source),
      island: island(source),
    })
  }
}

impl Driver for Builder {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Builder> for Seen {
  fn from_driver(driver: &Builder) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_finders_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Builder::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn source_finders_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Builder::default);
}
