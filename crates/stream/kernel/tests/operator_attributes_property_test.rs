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

//! Generated attribute sets on the `with_attributes` builders of `ExpandStage`, `RecoverStage`,
//! `RecoverWithStage`, and `ForeachSink`, read from the stage logic that each of them materializes.
//!
//! The attributes of an operator are more specific than those of the graph around it, and the last one of a
//! kind wins within a set (`Attributes.scala:179-192`, `Attributes.scala:142-145`). One call of the builder is
//! covered. A second call is not: Pekko's `withAttributes` replaces the first set (`Graph.scala:47-52`).

extern crate fraktor_actor;

use std::time::Duration;

use fraktor_stream_domain::supervision::SupervisionDirective;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  operators::{
    expand::ExpandStage,
    recover::{RecoverStage, RecoverWithStage},
    sink::ForeachSink,
    FlowStage, SinkStage,
  },
  stage::{CancellationStrategy, CreateContext, MaterializationEnv, StageLogic},
  supervision::SupervisionDecider,
};

const CASES: usize = 2_000;
const OPERATORS: [Operator; 4] = [Operator::Expand, Operator::Recover, Operator::RecoverWith, Operator::Foreach];

struct SplitMix64(u64);

impl SplitMix64 {
  fn next_u64(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn below(&mut self, bound: u64) -> u64 {
    self.next_u64() % bound
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operator {
  Expand,
  Recover,
  RecoverWith,
  Foreach,
}

impl Operator {
  /// Pekko's `Recover` and `RecoverWith` ask no decider (`Ops.scala:279-318`, `Ops.scala:2355-2441`).
  const fn is_supervised(self) -> bool {
    matches!(self, Self::Expand | Self::Foreach)
  }

  /// The logic of the operator within a graph with the attributes `graph`.
  fn materialize(self, own: Attributes, graph: &Attributes) -> StageLogic {
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(graph, &env);
    let logic = match self {
      | Self::Expand => {
        let stage = ExpandStage::new(|element: u32| [element]).with_attributes(own);
        stage.create_logic_and_materialized_value(0, 1, &cx).map(|(logic, _)| logic)
      },
      | Self::Recover => {
        let stage = RecoverStage::<u32>::new(|_| None).with_attributes(own);
        stage.create_logic_and_materialized_value(0, 1, &cx).map(|(logic, _)| logic)
      },
      | Self::RecoverWith => {
        let stage = RecoverWithStage::<u32>::new(|_| None).with_attributes(own);
        stage.create_logic_and_materialized_value(0, 1, &cx).map(|(logic, _)| logic)
      },
      | Self::Foreach => {
        let stage = ForeachSink::new(|_: u32| {}).with_attributes(own);
        stage.create_logic_and_materialized_value(0, &cx).map(|(logic, _)| logic)
      },
    };
    logic.expect("the operator materializes")
  }
}

#[derive(Clone, Copy, Debug)]
enum Entry {
  Cancellation(CancellationStrategy),
  Supervision(SupervisionDirective),
  Name(u64),
  Dispatcher(u64),
}

impl Entry {
  fn random(rng: &mut SplitMix64) -> Self {
    match rng.below(4) {
      | 0 => Self::Cancellation(match rng.below(4) {
        | 0 => CancellationStrategy::CompleteStage,
        | 1 => CancellationStrategy::FailStage,
        | 2 => CancellationStrategy::PropagateFailure,
        | _ => CancellationStrategy::after_delay(
          Duration::from_millis(rng.below(1_000)),
          CancellationStrategy::CompleteStage,
        ),
      }),
      | 1 => Self::Supervision(match rng.below(3) {
        | 0 => SupervisionDirective::Stop,
        | 1 => SupervisionDirective::Resume,
        | _ => SupervisionDirective::Restart,
      }),
      | 2 => Self::Name(rng.below(1_000)),
      | _ => Self::Dispatcher(rng.below(1_000)),
    }
  }

  fn attributes(self) -> Attributes {
    match self {
      | Self::Cancellation(strategy) => Attributes::cancellation_strategy(strategy),
      | Self::Supervision(directive) => Attributes::supervision_strategy(SupervisionDecider::new(move |_| directive)),
      | Self::Name(tag) => Attributes::name(format!("name-{tag}")),
      | Self::Dispatcher(tag) => Attributes::dispatcher(format!("dispatcher-{tag}")),
    }
  }
}

fn random_entries(rng: &mut SplitMix64) -> Vec<Entry> {
  (0..rng.below(6)).map(|_| Entry::random(rng)).collect()
}

fn attributes(entries: &[Entry]) -> Attributes {
  entries.iter().fold(Attributes::none(), |all, entry| all.and(&entry.attributes()))
}

/// What the stage logic does with the attributes that reach it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Effect {
  cancellation: CancellationStrategy,
  supervision: SupervisionDirective,
}

impl Effect {
  fn of(logic: &StageLogic) -> Self {
    Self {
      cancellation: logic.cancellation_strategy(),
      supervision: logic.supervision_decider().decide(&StreamError::from_message("a failure")),
    }
  }

  /// The effect that Pekko gives the two sets, from the entries and without `Attributes`. An operator that
  /// asks no decider keeps the default one.
  fn expected(operator: Operator, graph: &[Entry], own: &[Entry]) -> Self {
    let mut effect =
      Self { cancellation: CancellationStrategy::PropagateFailure, supervision: SupervisionDirective::Stop };
    for entry in graph.iter().chain(own) {
      match entry {
        | Entry::Cancellation(strategy) => effect.cancellation = *strategy,
        | Entry::Supervision(directive) if operator.is_supervised() => effect.supervision = *directive,
        | Entry::Supervision(_) | Entry::Name(_) | Entry::Dispatcher(_) => {},
      }
    }
    effect
  }
}

/// How a builder hands the two sets to the materialization.
type Wiring = fn(Operator, &[Entry], &[Entry]) -> StageLogic;

fn wired(operator: Operator, graph: &[Entry], own: &[Entry]) -> StageLogic {
  operator.materialize(attributes(own), &attributes(graph))
}

/// A mutant of the builder that drops the attributes of the operator.
fn own_dropped(operator: Operator, graph: &[Entry], _own: &[Entry]) -> StageLogic {
  operator.materialize(Attributes::none(), &attributes(graph))
}

/// A mutant in which the graph around the operator wins.
fn graph_wins(operator: Operator, graph: &[Entry], own: &[Entry]) -> StageLogic {
  operator.materialize(attributes(graph), &attributes(own))
}

/// A mutant that forgets the graph around the operator.
fn graph_dropped(operator: Operator, _graph: &[Entry], own: &[Entry]) -> StageLogic {
  operator.materialize(attributes(own), &Attributes::none())
}

/// The effect of `wiring` when it is not the one that Pekko gives.
fn divergence(wiring: Wiring, operator: Operator, graph: &[Entry], own: &[Entry]) -> Option<Effect> {
  let actual = Effect::of(&wiring(operator, graph, own));
  (actual != Effect::expected(operator, graph, own)).then_some(actual)
}

#[test]
fn the_attributes_of_the_builders_reach_the_stage_logic_before_those_of_the_graph() {
  let mut rng = SplitMix64(0x1296_A77B);
  for case in 0..CASES {
    let (graph, own) = (random_entries(&mut rng), random_entries(&mut rng));
    for operator in OPERATORS {
      let expected = Effect::expected(operator, &graph, &own);
      let found = divergence(wired, operator, &graph, &own);
      assert_eq!(found, None, "case {case}, {operator:?}: expected {expected:?} for {graph:?} and {own:?}");
    }
  }
}

/// Each mutant leaves the expected effect at the field that the sets of the case decide.
#[test]
fn a_builder_that_drops_or_reorders_attributes_is_rejected() {
  let graph = [Entry::Cancellation(CancellationStrategy::CompleteStage)];
  let own = [Entry::Cancellation(CancellationStrategy::FailStage)];
  let cancels = |cancellation| Some(Effect { cancellation, supervision: SupervisionDirective::Stop });
  for operator in OPERATORS {
    assert_eq!(divergence(wired, operator, &graph, &own), None, "{operator:?}");
    assert_eq!(
      divergence(own_dropped, operator, &graph, &own),
      cancels(CancellationStrategy::CompleteStage),
      "{operator:?} without its own attributes"
    );
    assert_eq!(
      divergence(graph_wins, operator, &graph, &own),
      cancels(CancellationStrategy::CompleteStage),
      "{operator:?} behind the attributes of the graph"
    );
    assert_eq!(
      divergence(graph_dropped, operator, &graph, &[]),
      cancels(CancellationStrategy::PropagateFailure),
      "{operator:?} without the attributes of the graph"
    );
  }
}

/// The generated sets tell the mutants apart as well, for each operator.
#[test]
fn the_generated_sets_reject_each_mutant() {
  let mutants: [(&str, Wiring); 3] =
    [("own dropped", own_dropped), ("graph wins", graph_wins), ("graph dropped", graph_dropped)];
  for (name, mutant) in mutants {
    for operator in OPERATORS {
      let mut rng = SplitMix64(0x1296_A77B);
      let rejected = (0..CASES)
        .filter(|_| {
          let (graph, own) = (random_entries(&mut rng), random_entries(&mut rng));
          divergence(mutant, operator, &graph, &own).is_some()
        })
        .count();
      assert!(rejected > CASES / 10, "{name}: {operator:?} is rejected by {rejected} of {CASES} cases only");
    }
  }
}
