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

//! Replays the named runs of `../kernel/specs/interface/actor_system_name_contract.qnt` (GAP-LC-003, #132)
//! against real `ActorSystem::try_new` calls.

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelNameCase {
  Empty,
  LeadingHyphen,
  LeadingUnderscore,
  InvalidInner,
  ValidSingle,
  ValidWithSymbols,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  last_case: ModelNameCase,
  checked: bool,
  accepted: bool,
  system_created: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  state: ModelState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct PositiveTraces {
  reject_empty_name_test: Vec<Step>,
  reject_leading_symbol_names_test: Vec<Step>,
  reject_invalid_inner_name_test: Vec<Step>,
  accept_valid_names_test: Vec<Step>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct NegativeTraces {
  allows_empty_breaks_invariant_test: Vec<Step>,
  allows_leading_symbol_breaks_invariant_test: Vec<Step>,
  allows_invalid_inner_breaks_invariant_test: Vec<Step>,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: ModelState,
  actual: ModelState,
}

fn concrete_name(name_case: ModelNameCase) -> &'static str {
  match name_case {
    | ModelNameCase::Empty => "",
    | ModelNameCase::LeadingHyphen => "-hallowelt",
    | ModelNameCase::LeadingUnderscore => "_hallowelt",
    | ModelNameCase::InvalidInner => "hallo welt",
    | ModelNameCase::ValidSingle => "a",
    | ModelNameCase::ValidWithSymbols => "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_",
  }
}

fn case_for_action(action: &str) -> Option<ModelNameCase> {
  match action {
    | "checkEmpty" => Some(ModelNameCase::Empty),
    | "checkLeadingHyphen" => Some(ModelNameCase::LeadingHyphen),
    | "checkLeadingUnderscore" => Some(ModelNameCase::LeadingUnderscore),
    | "checkInvalidInner" => Some(ModelNameCase::InvalidInner),
    | "checkValidSingle" => Some(ModelNameCase::ValidSingle),
    | "checkValidWithSymbols" => Some(ModelNameCase::ValidWithSymbols),
    | _ => None,
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  for step in steps {
    let actual = if step.action.starts_with("init") {
      ModelState { last_case: ModelNameCase::Empty, checked: false, accepted: false, system_created: false }
    } else if let Some(name_case) = case_for_action(&step.action) {
      let candidate = concrete_name(name_case);
      let result = ActorSystem::try_new(candidate, Arc::new(ChannelBoundary::new()));
      let accepted = result.is_ok();
      if let Ok(system) = result {
        assert_eq!(system.name(), candidate);
        drop(system);
      }
      ModelState { last_case: name_case, checked: true, accepted, system_created: accepted }
    } else {
      panic!("unexpected action in actor_system_name trace: {}", step.action);
    };

    if actual != step.state {
      return Err(Difference { action: step.action.clone(), model: step.state, actual });
    }
  }
  Ok(())
}

#[test]
fn actor_system_name_replays_positive_runs() {
  let traces: PositiveTraces =
    itf::from_str(include_str!("actor_system_name_traces.json")).expect("decode positive actor_system_name traces");

  for (name, steps) in [
    ("rejectEmptyNameTest", &traces.reject_empty_name_test),
    ("rejectLeadingSymbolNamesTest", &traces.reject_leading_symbol_names_test),
    ("rejectInvalidInnerNameTest", &traces.reject_invalid_inner_name_test),
    ("acceptValidNamesTest", &traces.accept_valid_names_test),
  ] {
    assert!(!steps.is_empty(), "{name} must have steps");
    if let Err(diff) = replay(steps) {
      panic!("{name} diverged at {}: model={:?}, actual={:?}", diff.action, diff.model, diff.actual);
    }
  }
}

#[test]
fn actor_system_name_rejects_negative_controls() {
  let traces: NegativeTraces = itf::from_str(include_str!("actor_system_name_negative_traces.json"))
    .expect("decode negative actor_system_name traces");

  for (name, steps, expected_action) in [
    ("allowsEmptyBreaksInvariantTest", &traces.allows_empty_breaks_invariant_test, "checkEmpty"),
    (
      "allowsLeadingSymbolBreaksInvariantTest",
      &traces.allows_leading_symbol_breaks_invariant_test,
      "checkLeadingHyphen",
    ),
    ("allowsInvalidInnerBreaksInvariantTest", &traces.allows_invalid_inner_breaks_invariant_test, "checkInvalidInner"),
  ] {
    assert!(!steps.is_empty(), "{name} must have steps");
    let diff = replay(steps).expect_err(&format!("{name} must diverge from ActorSystem::try_new"));
    assert_eq!(diff.action, expected_action, "{name} diverged at unexpected action");
    assert!(diff.model.accepted && !diff.actual.accepted, "{name}: expected model=accepted, actual=rejected");
  }
}
