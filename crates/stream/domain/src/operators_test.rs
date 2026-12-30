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

use super::{LimitBudget, MapConcatStep};
use crate::supervision::SupervisionOutcome;

const OUTCOMES: [SupervisionOutcome; 3] =
  [SupervisionOutcome::FailStage, SupervisionOutcome::DropAndPull, SupervisionOutcome::ResetAndPull];

#[test]
fn a_budget_pays_until_a_cost_overdraws_it() {
  let mut budget = LimitBudget::new(3);
  assert!(budget.spend(2));
  assert!(budget.spend(1));
  assert!(budget.spend(0));
  assert!(!budget.spend(1));
  assert_eq!(budget.max(), 3);
}

#[test]
fn a_negative_limit_refuses_even_a_free_element() {
  assert!(!LimitBudget::new(-1).spend(0));
}

#[test]
fn a_negative_cost_gives_back() {
  let mut budget = LimitBudget::new(0);
  assert!(budget.spend(-1));
  assert!(budget.spend(1));
  assert!(!budget.spend(1));
}

#[test]
fn the_budget_wraps_around_at_both_ends() {
  assert!(LimitBudget::new(i64::MIN).spend(1));
  assert!(!LimitBudget::new(i64::MAX).spend(-1));
  assert!(!LimitBudget::new(0).spend(i64::MIN));
}

#[test]
fn only_a_restart_gives_the_budget_back() {
  for outcome in OUTCOMES {
    let mut budget = LimitBudget::new(1);
    assert!(budget.spend(1));
    budget.after_failure(outcome);
    assert_eq!(budget.spend(1), outcome == SupervisionOutcome::ResetAndPull, "{outcome:?}");
  }
}

#[test]
fn a_demand_goes_to_the_iterator_before_upstream() {
  assert_eq!(MapConcatStep::on_demand(true, false), MapConcatStep::PushNext);
  assert_eq!(MapConcatStep::on_demand(true, true), MapConcatStep::PushNext);
  assert_eq!(MapConcatStep::on_demand(false, false), MapConcatStep::Pull);
  assert_eq!(MapConcatStep::on_demand(false, true), MapConcatStep::Complete);
}

#[test]
fn the_rest_of_the_iterator_holds_back_the_completion() {
  assert_eq!(MapConcatStep::behind_closed_upstream(true), MapConcatStep::Wait);
  assert_eq!(MapConcatStep::behind_closed_upstream(false), MapConcatStep::Complete);
}

#[test]
fn a_failure_that_does_not_stop_the_stage_asks_for_the_next_element() {
  for (closed, pulled) in [(false, false), (false, true), (true, false), (true, true)] {
    let going_on = match (closed, pulled) {
      | (true, _) => MapConcatStep::Complete,
      | (false, true) => MapConcatStep::Wait,
      | (false, false) => MapConcatStep::Pull,
    };
    assert_eq!(MapConcatStep::after_failure(SupervisionOutcome::FailStage, closed, pulled), MapConcatStep::Fail);
    assert_eq!(MapConcatStep::after_failure(SupervisionOutcome::DropAndPull, closed, pulled), going_on);
    assert_eq!(MapConcatStep::after_failure(SupervisionOutcome::ResetAndPull, closed, pulled), going_on);
  }
}
