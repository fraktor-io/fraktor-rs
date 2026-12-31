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

use super::CellPlace;

const PLACES: [CellPlace; 5] =
  [CellPlace::Parked, CellPlace::Borrowed, CellPlace::Out, CellPlace::CutOff, CellPlace::Ended];

#[test]
fn an_end_that_is_told_ends_the_actor_also_in_a_run() {
  assert_eq!(PLACES.map(CellPlace::close), [CellPlace::Ended; 5]);
}

#[test]
fn a_forced_close_leaves_the_cell_with_the_run_that_has_it() {
  let expected = [CellPlace::Ended, CellPlace::Ended, CellPlace::CutOff, CellPlace::CutOff, CellPlace::Ended];
  assert_eq!(PLACES.map(CellPlace::cut_off), expected);
}

#[test]
fn the_end_of_a_run_ends_only_a_cell_that_is_out() {
  let expected = [CellPlace::Parked, CellPlace::Borrowed, CellPlace::Ended, CellPlace::Ended, CellPlace::Ended];
  assert_eq!(PLACES.map(CellPlace::end_run), expected);
}

#[test]
fn only_the_last_place_is_an_end() {
  assert_eq!(PLACES.map(CellPlace::has_ended), [false, false, false, false, true]);
}
