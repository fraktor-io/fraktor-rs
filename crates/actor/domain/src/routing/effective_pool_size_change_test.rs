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

use super::effective_pool_size_change;

#[test]
fn an_empty_pool_gains_one_routee_for_a_zero_or_negative_change() {
  assert_eq!(effective_pool_size_change(0, 0), 1);
  assert_eq!(effective_pool_size_change(0, -1), 1);
  assert_eq!(effective_pool_size_change(0, i32::MIN), 1);
}

#[test]
fn a_growth_is_taken_as_requested() {
  assert_eq!(effective_pool_size_change(0, 2), 2);
  assert_eq!(effective_pool_size_change(3, 4), 4);
}

#[test]
fn a_shrink_stops_at_one_routee() {
  assert_eq!(effective_pool_size_change(5, -2), -2);
  assert_eq!(effective_pool_size_change(3, -10), -2);
  assert_eq!(effective_pool_size_change(1, -1), 0);
  assert_eq!(effective_pool_size_change(1, i32::MIN), 0);
}

#[test]
fn a_sum_past_the_int_range_wraps_as_pekko_int_does() {
  assert_eq!(effective_pool_size_change(1, i32::MAX), 0);
  assert_eq!(effective_pool_size_change(3, i32::MAX), -2);
}
