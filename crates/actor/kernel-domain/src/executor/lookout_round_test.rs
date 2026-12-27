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

//! Unit tests for [`LookoutRound`](super::LookoutRound).

use crate::executor::LookoutRound;

#[test]
fn a_round_lasts_the_base_time_for_each_holder() {
  let round = LookoutRound::new(10);
  assert_eq!([0, 1, 2, 7].map(|holders| round.millis(holders)), [0, 10, 20, 70]);
}

#[test]
fn a_count_beyond_32_bits_is_not_cut_off() {
  let Ok(holders) = usize::try_from(u64::from(u32::MAX) + 1) else {
    return;
  };
  assert_eq!(LookoutRound::new(10).millis(holders), 42_949_672_960);
}

#[test]
fn a_round_stops_growing_at_the_largest_time() {
  assert_eq!(LookoutRound::new(u64::MAX).millis(1), u64::MAX);
  assert_eq!(LookoutRound::new(u64::MAX).millis(2), u64::MAX);
  assert_eq!(LookoutRound::new(u64::MAX).millis(usize::MAX), u64::MAX);
  assert_eq!(LookoutRound::new(0).millis(usize::MAX), 0);
}
