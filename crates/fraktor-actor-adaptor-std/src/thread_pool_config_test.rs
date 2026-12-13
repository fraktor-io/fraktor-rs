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

//! Unit tests for the scaled size of a thread pool.

use super::{scaled, scaled_pool_size};

use std::num;
use std::thread;
#[test]
fn the_processors_times_the_multiplier_round_up() {
  assert_eq!(scaled(4, 1, 1.5, 2000), 6);
  assert_eq!(scaled(3, 1, 1.5, 2000), 5);
}

#[test]
fn the_floor_and_the_ceiling_bound_the_size() {
  assert_eq!(scaled(4, 8, 1.0, 64), 8);
  assert_eq!(scaled(4, 1, 100.0, 64), 64);
}

#[test]
fn a_size_too_large_saturates_before_the_ceiling() {
  assert_eq!(scaled(4, 1, f64::MAX, 2000), 2000);
}

#[test]
fn the_size_reads_the_processors_of_this_machine() {
  let processors = thread::available_parallelism().map_or(1, num::NonZeroUsize::get);

  assert_eq!(scaled_pool_size(1, 1.5, 2000), scaled(processors, 1, 1.5, 2000));
  assert!(scaled_pool_size(1, 1.5, 2000) > processors, "ConsistencySpec relies on more threads than cores");
}
