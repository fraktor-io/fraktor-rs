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

//! Unit tests for [`BufferPoolState`](super::BufferPoolState).

use crate::io::{BufferPoolState, BufferReturn, BufferSource};

fn counts(state: &BufferPoolState) -> (usize, u64) {
  (state.idle(), state.checked_out())
}

#[test]
fn a_released_buffer_is_reused_before_a_new_one_is_allocated() {
  let mut state = BufferPoolState::new(2);
  assert_eq!(state.acquire(), BufferSource::Allocate);
  assert_eq!(counts(&state), (0, 1));
  assert_eq!(state.release(), BufferReturn::Cache);
  assert_eq!(counts(&state), (1, 0));
  assert_eq!(state.acquire(), BufferSource::Reuse);
  assert_eq!(counts(&state), (0, 1));
}

#[test]
fn the_limit_bounds_the_idle_buffers_and_not_the_leases() {
  let mut state = BufferPoolState::new(2);
  assert_eq!([(); 4].map(|()| state.acquire()), [BufferSource::Allocate; 4]);
  assert_eq!(counts(&state), (0, 4));
  let returned = [(); 4].map(|()| state.release());
  assert_eq!(returned, [BufferReturn::Cache, BufferReturn::Cache, BufferReturn::Drop, BufferReturn::Drop]);
  assert_eq!(counts(&state), (2, 0));
}

#[test]
fn a_pool_with_the_limit_zero_keeps_nothing() {
  let mut state = BufferPoolState::new(0);
  assert_eq!(state.acquire(), BufferSource::Allocate);
  assert_eq!(state.release(), BufferReturn::Drop);
  assert_eq!(state.acquire(), BufferSource::Allocate);
}

#[test]
fn a_failed_allocation_leaves_no_lease() {
  let mut state = BufferPoolState::new(2);
  assert_eq!(state.acquire(), BufferSource::Allocate);
  state.allocation_failed();
  assert_eq!(state, BufferPoolState::new(2));
}

#[test]
fn a_pool_that_has_ended_frees_every_buffer() {
  let mut state = BufferPoolState::new(2);
  assert_eq!([(); 2].map(|()| state.acquire()), [BufferSource::Allocate; 2]);
  assert_eq!(state.release(), BufferReturn::Cache);
  assert_eq!(state.shutdown(), 1);
  assert_eq!(counts(&state), (0, 1));
  assert_eq!(state.release(), BufferReturn::Drop);
  assert_eq!(state.shutdown(), 0);
  assert_eq!(state.acquire(), BufferSource::Allocate);
}
