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

use super::ResizerBounds;

#[test]
fn a_resize_is_due_initially_and_at_message_count_multiples() {
  let bounds = ResizerBounds::new(2, 8, 3);
  assert!(bounds.is_time_for_resize(0));
  assert!(!bounds.is_time_for_resize(2));
  assert!(bounds.is_time_for_resize(3));
  assert!(!bounds.is_time_for_resize(4));
  assert!(bounds.is_time_for_resize(6));
  assert!(!bounds.is_time_for_resize(u64::from(u32::MAX) + 1));
}

#[test]
fn a_zero_interval_disables_even_the_initial_resize() {
  let bounds = ResizerBounds::new(2, 8, 0);
  assert!(!bounds.is_time_for_resize(0));
  assert!(!bounds.is_time_for_resize(1));
}

#[test]
fn a_proposed_pool_size_is_clamped_to_the_configured_range() {
  let bounds = ResizerBounds::new(2, 8, 3);
  assert_eq!(bounds.clamp_size(1), 2);
  assert_eq!(bounds.clamp_size(5), 5);
  assert_eq!(bounds.clamp_size(9), 8);
}

#[test]
fn a_delta_can_correct_a_pool_below_its_minimum_or_cap_growth() {
  let bounds = ResizerBounds::new(2, 8, 3);
  assert_eq!(bounds.clamp_delta(1, 0), 1);
  assert_eq!(bounds.clamp_delta(3, -2), -1);
  assert_eq!(bounds.clamp_delta(4, -1), -1);
  assert_eq!(bounds.clamp_delta(7, 3), 1);
}

#[test]
fn bounds_above_the_signed_range_saturate_at_the_maximum_pool_size() {
  let bounds = ResizerBounds::new(u32::MAX - 1, u32::MAX, 3);
  assert_eq!(bounds.clamp_size(0), i32::MAX);
  assert_eq!(bounds.clamp_delta(i32::MAX - 1, 0), 1);
}
