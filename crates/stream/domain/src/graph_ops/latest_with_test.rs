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

use super::{LatestInputs, LatestRow};

#[test]
fn a_row_needs_every_input_a_new_element_and_a_demand() {
  let (one, row) = LatestInputs::new(2).on_push(true);
  assert_eq!(row, LatestRow::Waits);
  let (both, row) = one.on_push(true);
  assert_eq!(row, LatestRow::Waits);
  let (seen, row) = both.on_pull();
  assert_eq!(row, LatestRow::Leaves);
  let (asked, row) = seen.on_pull();
  assert_eq!(row, LatestRow::Waits, "downstream has seen the latest elements");
  assert_eq!(asked.on_push(false), (seen, LatestRow::Leaves));
}

#[test]
fn an_element_that_replaces_another_fills_no_other_input() {
  let (asked, row) = LatestInputs::new(2).on_pull();
  assert_eq!(row, LatestRow::Waits);
  let (replaced, row) = asked.on_push(true).0.on_push(false);
  assert_eq!(row, LatestRow::Waits);
  assert_eq!(replaced.on_push(true).1, LatestRow::Leaves);
}

#[test]
fn an_input_without_a_value_completes_the_stage() {
  let (one, _) = LatestInputs::new(2).on_push(true);
  for eager_complete in [true, false] {
    assert_eq!(one.on_upstream_finish(false, eager_complete), None);
  }
}

#[test]
fn an_eager_stage_completes_behind_the_row_that_waits() {
  let (both, _) = LatestInputs::new(2).on_push(true).0.on_push(true);
  let closing = both.on_upstream_finish(true, true).expect("a row waits");
  assert_eq!(closing.on_pull().1, LatestRow::LeavesLast);
  let (seen, _) = both.on_pull();
  assert_eq!(seen.on_upstream_finish(true, true), None, "downstream has seen the latest elements");
}

#[test]
fn a_patient_stage_waits_for_its_last_input() {
  let (seen, _) = LatestInputs::new(2).on_push(true).0.on_push(true).0.on_pull();
  let one_left = seen.on_upstream_finish(true, false).expect("the other input goes on");
  assert_eq!(one_left.on_push(false).0.on_pull().1, LatestRow::Leaves);
  assert_eq!(one_left.on_upstream_finish(true, false), None);
  let closing = one_left.on_push(false).0.on_upstream_finish(true, false).expect("a row waits");
  assert_eq!(closing.on_pull().1, LatestRow::LeavesLast);
}

#[test]
fn the_largest_number_of_inputs_fits_the_counters() {
  let filled = (0..u8::MAX).fold(LatestInputs::new(u8::MAX), |inputs, _| inputs.on_push(true).0);
  let ended = (1..u8::MAX).fold(filled, |inputs, _| inputs.on_upstream_finish(true, false).expect("an input is left"));
  assert_eq!(ended.on_pull().1, LatestRow::Leaves);
  assert_eq!(ended.on_upstream_finish(true, false).expect("a row waits").on_pull().1, LatestRow::LeavesLast);
}
