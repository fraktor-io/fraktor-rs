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

//! Unit tests for [`WorkerCountDecision`](super::WorkerCountDecision).

use crate::executor::{WorkerCountDecision, WorkerCountInput};

const NOTHING: WorkerCountInput =
  WorkerCountInput { limit: 3, parallelism: None, core_pool_size: None, max_pool_size: None };

fn pool(core: usize, max: usize) -> WorkerCountInput {
  WorkerCountInput { core_pool_size: Some(core), max_pool_size: Some(max), ..NOTHING }
}

fn started(input: WorkerCountInput) -> Option<usize> {
  match WorkerCountDecision::decide(input) {
    | WorkerCountDecision::Start(workers) => Some(workers),
    | WorkerCountDecision::Refuse => None,
  }
}

#[test]
fn settings_without_a_size_get_the_limit() {
  assert_eq!(started(NOTHING), Some(3));
  assert_eq!(started(WorkerCountInput { max_pool_size: Some(0), ..NOTHING }), Some(3));
}

#[test]
fn settings_get_fewer_workers_and_never_more() {
  for (asked, expected) in [(0, 1), (1, 1), (2, 2), (3, 3), (4, 3), (usize::MAX, 3)] {
    assert_eq!(started(WorkerCountInput { parallelism: Some(asked), ..NOTHING }), Some(expected), "{asked}");
    assert_eq!(started(pool(asked, usize::MAX)), Some(expected), "{asked}");
  }
}

#[test]
fn only_a_pool_that_never_has_a_thread_is_refused() {
  assert_eq!(started(pool(0, 0)), None);
  assert_eq!(started(pool(0, 1)), Some(1));
  assert_eq!(started(pool(2, 0)), Some(2));
  assert_eq!(started(WorkerCountInput { core_pool_size: Some(0), ..NOTHING }), Some(1));
}

#[test]
fn a_parallelism_goes_before_the_sizes_of_a_pool() {
  assert_eq!(started(WorkerCountInput { parallelism: Some(2), ..pool(0, 0) }), Some(2));
}

#[test]
fn a_limit_of_zero_starts_nothing() {
  assert_eq!(started(WorkerCountInput { limit: 0, ..pool(2, 2) }), Some(0));
}
