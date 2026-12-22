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

//! Replays source_stage_attributes.qnt through the materialized actor and its outlet.

mod support {
  mod owned_source_element;
  mod stream_mbt;
  mod test_system;

  pub(super) use owned_source_element::OwnedSourceElement;
  pub(super) use stream_mbt::{load, mismatch, Mismatch};
  pub(super) use test_system::TestSystem;
}

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, FailureMatcher},
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{OverflowStrategy, SourceStage},
  shape::InletId,
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};
use serde::Deserialize;
use support::{load, mismatch, Mismatch, OwnedSourceElement, TestSystem};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  Inherited,
  NamedStage,
  OverrideGraph,
  StageOnly,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct State {
  strategy: String,
  suffix: String,
  output: Vec<i64>,
}

#[derive(Clone, Default)]
struct Sink(Arc<Mutex<Vec<i64>>>);

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let value = OwnedSourceElement::grab(cx, InletId::new(0))?;
    self.0.lock().unwrap().push(value);
    Ok(())
  }
}

fn inputs(action: Action) -> (Attributes, Attributes, i64) {
  let graph = Attributes::name("graph").and(&Attributes::cancellation_strategy(CancellationStrategy::CompleteStage));
  let named = Attributes::name("stage");
  let stage = named.and(&Attributes::cancellation_strategy(CancellationStrategy::FailStage));
  match action {
    | Action::Init => (Attributes::none(), Attributes::none(), 10),
    | Action::Inherited => (graph, Attributes::none(), 20),
    | Action::NamedStage => (graph, named, 30),
    | Action::OverrideGraph => (graph, stage, 40),
    | Action::StageOnly => (Attributes::none(), stage, 50),
  }
}

fn replay(fixture: &str) -> Option<Mismatch<Action, State>> {
  let (mut system, supervisor) = TestSystem::start("SourceStageAttributes");
  let env = MaterializationEnv::empty().with_supervisor(supervisor.clone());
  let traces = load(fixture);
  mismatch(&traces["precedenceTest"], |action| {
    let (graph, local, element) = inputs(action);
    let stage =
      ActorRefSource::<i64>::new(CompletionMatcher::empty(), FailureMatcher::empty(), 1, OverflowStrategy::Fail)
        .with_attributes(local);
    let (logic, actor) = stage.create_logic_and_materialized_value(0, &CreateContext::new(&graph, &env)).unwrap();
    let strategy = match logic.cancellation_strategy() {
      | CancellationStrategy::CompleteStage => "complete",
      | CancellationStrategy::FailStage => "fail",
      | CancellationStrategy::PropagateFailure => "propagate",
      | CancellationStrategy::AfterDelay { .. } => "delayed",
    };
    let suffix = actor.path().name().split_once('-').map_or("", |(_, name)| name).to_owned();
    let sink = Sink::default();
    let mut downstream = StageLogic::new(vec![0], vec![]);
    downstream.set_in_handler(0, Box::new(sink.clone()));
    let mut interpreter =
      GraphInterpreter::new(vec![logic, downstream], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
        .with_supervisor(supervisor.clone());
    interpreter.init();
    interpreter.with_stage_context(1, |cx| cx.pull(InletId::new(0)).unwrap()).unwrap();
    interpreter.execute(100);
    actor.tell(element, actor.no_sender());
    system.run_until_idle();
    interpreter.run_async_inputs(100, 100);
    interpreter.execute(100);
    interpreter.finish();
    let output = sink.0.lock().unwrap().clone();
    State { strategy: strategy.to_owned(), suffix, output }
  })
}

#[test]
fn source_stage_replays_attribute_precedence() {
  assert_eq!(replay(include_str!("source_stage_attributes_traces.json")), None);
}

#[test]
fn source_stage_rejects_attribute_mutants() {
  let dropped = replay(include_str!("source_stage_attributes_drop_graph_traces.json")).expect("missing inheritance");
  assert_eq!((dropped.step, dropped.action), (1, Action::Inherited));
  assert_eq!((dropped.actual.strategy.as_str(), dropped.expected.strategy.as_str()), ("complete", "propagate"));
  let prefix = replay(include_str!("source_stage_attributes_drop_prefix_traces.json")).expect("missing graph name");
  assert_eq!((prefix.step, prefix.action), (2, Action::NamedStage));
  assert_eq!((prefix.actual.suffix.as_str(), prefix.expected.suffix.as_str()), ("graph-stage", "stage"));
  let reversed = replay(include_str!("source_stage_attributes_graph_wins_traces.json")).expect("reversed precedence");
  assert_eq!((reversed.step, reversed.action), (3, Action::OverrideGraph));
  assert_eq!((reversed.actual.strategy.as_str(), reversed.expected.strategy.as_str()), ("fail", "complete"));
}
