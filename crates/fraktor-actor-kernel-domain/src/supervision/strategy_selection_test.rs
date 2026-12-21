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

use super::{StrategySelection, StrategySelectionInput};
use crate::supervision::SupervisionFailureKind;

fn base_input(failure_kind: SupervisionFailureKind) -> StrategySelectionInput {
  StrategySelectionInput {
    failure_kind,
    parent_not_top: false,
    escalation: false,
    has_governing: false,
    governing_is_all_for_one: false,
    governing_has_custom_decider: false,
    has_spawn: false,
    spawn_is_all_for_one: false,
    spawn_has_custom_decider: false,
  }
}

#[test]
fn post_restart_never_selects_spawn_strategy() {
  let input = StrategySelectionInput {
    parent_not_top: true,
    has_spawn: true,
    spawn_is_all_for_one: true,
    spawn_has_custom_decider: true,
    has_governing: true,
    ..base_input(SupervisionFailureKind::PostRestart)
  };
  let selected = StrategySelection::select(input);
  assert!(!selected.uses_spawn_strategy());
  assert_eq!(selected, StrategySelection::GoverningPolicy);
}

#[test]
fn non_top_parent_selects_spawn_strategy_first() {
  let input = StrategySelectionInput {
    parent_not_top: true,
    has_spawn: true,
    has_governing: true,
    governing_is_all_for_one: true,
    ..base_input(SupervisionFailureKind::Killed)
  };
  assert_eq!(StrategySelection::select(input), StrategySelection::SpawnDeciderOneForOne);
}

#[test]
fn falls_back_to_default_policy_when_neither_strategy_is_present() {
  assert_eq!(
    StrategySelection::select(base_input(SupervisionFailureKind::DeathPact)),
    StrategySelection::DefaultPolicy
  );
}
