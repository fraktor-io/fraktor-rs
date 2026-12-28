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

//! Unit tests for [`RunsBeforeYield`](super::RunsBeforeYield).

use core::array;

use crate::executor::RunsBeforeYield;

fn yields_of(runs_per_yield: u32) -> [bool; 7] {
  let mut worker = RunsBeforeYield::new(runs_per_yield);
  array::from_fn(|_| worker.end_run())
}

#[test]
fn a_worker_yields_after_each_full_number_of_runs() {
  assert_eq!(yields_of(3), [false, false, true, false, false, true, false]);
  assert_eq!(yields_of(2), [false, true, false, true, false, true, false]);
}

#[test]
fn a_setting_of_one_or_zero_yields_after_each_run() {
  assert_eq!(yields_of(1), [true; 7]);
  assert_eq!(yields_of(0), [true; 7]);
}

#[test]
fn the_largest_setting_goes_on_without_an_overflow() {
  assert_eq!(yields_of(u32::MAX), [false; 7]);
}
