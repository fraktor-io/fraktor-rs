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

use super::WheelTurn;

#[test]
fn everybody_may_take_a_free_turn() {
  let free = WheelTurn::free();
  assert!(free.is_free());
  assert!(free.admits(0) && free.admits(usize::MAX));
  assert!(!free.goes_on());
}

#[test]
fn a_turn_that_is_taken_admits_its_holder_alone() {
  let taken = WheelTurn::free().taken_by(1);
  assert!(!taken.is_free());
  assert!(taken.admits(1));
  assert!(!taken.admits(0) && !taken.admits(usize::MAX));
  assert_eq!(taken.taken_by(1), taken);
}

#[test]
fn the_holder_goes_on_for_a_context_that_was_turned_away() {
  let taken = WheelTurn::free().taken_by(1);
  assert!(!taken.goes_on());
  assert!(taken.after_turning_away().goes_on());
  assert!(taken.after_turning_away().taken_by(1).goes_on(), "a step inside the turn keeps the promise");
  assert_eq!(WheelTurn::free().after_turning_away(), WheelTurn::free(), "a free turn turns nobody away");
}
