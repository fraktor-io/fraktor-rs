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

use super::{ZipDemand, ZipFollowUp};
use crate::supervision::SupervisionOutcome;

#[test]
fn a_row_waits_for_every_input_and_for_the_demand() {
  let pushed = ZipDemand::new(2).on_push();
  assert!(!pushed.is_row_due());
  assert!(!pushed.on_pull().is_row_due());
  assert!(pushed.on_pull().on_push().is_row_due());
  assert!(pushed.on_push().on_pull().is_row_due());
}

#[test]
fn without_an_input_every_pull_gets_a_row() {
  assert!(ZipDemand::new(0).on_pull().is_row_due());
  assert!(ZipDemand::new(0).on_pull().on_pull().is_row_due());
}

#[test]
fn the_largest_number_of_inputs_fits_the_counter() {
  let demand = ZipDemand::new(u32::MAX).on_pull();
  assert!(!demand.is_row_due());
  assert!(!demand.on_push().is_row_due());
}

#[test]
fn an_input_that_completes_ends_the_stage_behind_its_last_row() {
  let demand = ZipDemand::new(1).on_push();
  assert_eq!(demand.on_upstream_finish(false), None);
  assert_eq!(demand.after_row(), ZipFollowUp::PullAll);
  let closing = demand.on_upstream_finish(true).expect("the element still waits");
  assert!(closing.on_pull().is_row_due());
  assert_eq!(closing.after_row(), ZipFollowUp::CompleteStage);
}

#[test]
fn a_dropped_row_keeps_the_demand_and_only_stop_fails() {
  let due = ZipDemand::new(2).on_pull().on_push().on_push();
  let closing = due.on_upstream_finish(true).expect("the element still waits");
  assert_eq!(due.after_failure(SupervisionOutcome::FailStage).1, ZipFollowUp::FailStage);
  assert_eq!(closing.after_failure(SupervisionOutcome::FailStage).1, ZipFollowUp::FailStage);
  for outcome in [SupervisionOutcome::DropAndPull, SupervisionOutcome::ResetAndPull] {
    let (next, follow_up) = due.after_failure(outcome);
    assert_eq!(follow_up, ZipFollowUp::PullAll);
    assert!(!next.is_row_due());
    assert!(next.on_push().on_push().is_row_due());
    assert_eq!(closing.after_failure(outcome).1, ZipFollowUp::CompleteStage);
  }
}
