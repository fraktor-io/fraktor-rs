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

//! Unit tests for [`ExecutorSettings::resolve_threads`](super::ExecutorSettings::resolve_threads).

use core::num::NonZeroUsize;

use super::{ExecutorKind, ExecutorSettings};

#[test]
fn a_positive_fixed_thread_pool_size_is_returned_without_scaling() {
  let settings = ExecutorSettings::empty()
    .with_executor(ExecutorKind::ThreadPool)
    .with_fixed_pool_size(5)
    .with_core_pool_size_min(2)
    .with_core_pool_size_factor(1.5)
    .with_core_pool_size_max(16);

  let threads = settings.resolve_threads(|_, _, _| panic!("scaling must not run with a fixed pool size"));

  assert_eq!(threads, NonZeroUsize::new(5));
}

#[test]
fn a_thread_pool_without_a_fixed_size_scales_from_its_configured_core_bounds() {
  let settings = ExecutorSettings::empty()
    .with_executor(ExecutorKind::ThreadPool)
    .with_core_pool_size_min(2)
    .with_core_pool_size_factor(1.5)
    .with_core_pool_size_max(16);

  let mut received = None;
  let threads = settings.resolve_threads(|min, factor, max| {
    received = Some((min, factor, max));
    6
  });

  assert_eq!(received, Some((2, 1.5, 16)));
  assert_eq!(threads, NonZeroUsize::new(6));
}

#[test]
fn a_thread_pool_without_sizing_overrides_scales_from_default_core_bounds() {
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool);

  let mut received = None;
  let threads = settings.resolve_threads(|min, factor, max| {
    received = Some((min, factor, max));
    8
  });

  assert_eq!(received, Some((8, 3.0, 64)));
  assert_eq!(threads, NonZeroUsize::new(8));
}

#[test]
fn a_zero_fixed_thread_pool_size_scales_from_its_core_bounds() {
  let settings = ExecutorSettings::empty()
    .with_executor(ExecutorKind::ThreadPool)
    .with_fixed_pool_size(0)
    .with_core_pool_size_min(3)
    .with_core_pool_size_factor(2.0)
    .with_core_pool_size_max(12);

  let mut received = None;
  let threads = settings.resolve_threads(|min, factor, max| {
    received = Some((min, factor, max));
    5
  });

  assert_eq!(received, Some((3, 2.0, 12)));
  assert_eq!(threads, NonZeroUsize::new(5));
}

#[test]
fn fork_join_overrides_pass_parallelism_values_to_scaling() {
  for executor in [ExecutorKind::ForkJoin, ExecutorKind::Default] {
    let settings = ExecutorSettings::empty()
      .with_executor(executor)
      .with_parallelism_min(2)
      .with_parallelism_factor(0.5)
      .with_parallelism_max(32);

    let mut received = None;
    let threads = settings.resolve_threads(|min, factor, max| {
      received = Some((min, factor, max));
      7
    });

    assert_eq!(received, Some((2, 0.5, 32)), "executor {executor:?}");
    assert_eq!(threads, NonZeroUsize::new(7), "executor {executor:?}");
  }
}

#[test]
fn fork_join_without_parallelism_overrides_scales_from_default_bounds() {
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::ForkJoin);

  let mut received = None;
  let threads = settings.resolve_threads(|min, factor, max| {
    received = Some((min, factor, max));
    9
  });

  assert_eq!(received, Some((8, 1.0, 64)));
  assert_eq!(threads, NonZeroUsize::new(9));
}

#[test]
fn a_zero_scaled_thread_count_yields_one_thread() {
  let thread_pool = ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool);
  let fork_join = ExecutorSettings::empty().with_executor(ExecutorKind::ForkJoin);

  assert_eq!(thread_pool.resolve_threads(|_, _, _| 0), Some(NonZeroUsize::MIN));
  assert_eq!(fork_join.resolve_threads(|_, _, _| 0), Some(NonZeroUsize::MIN));
  assert_eq!(NonZeroUsize::MIN.get(), 1);
}

#[test]
fn absent_executor_overrides_yield_none_without_scaling() {
  let no_executor_settings = ExecutorSettings::empty();
  let throughput_only = ExecutorSettings::empty().with_throughput(19);

  for settings in [no_executor_settings, throughput_only] {
    let threads = settings.resolve_threads(|_, _, _| panic!("scaling must not run without executor overrides"));
    assert_eq!(threads, None);
  }
}

#[test]
fn attempt_teamwork_falls_back_and_is_no_executor_override() {
  let off = ExecutorSettings::empty().with_attempt_teamwork(false);
  let on = ExecutorSettings::empty().with_attempt_teamwork(true);

  assert_eq!(off.with_fallback(on).attempt_teamwork, Some(false));
  assert_eq!(ExecutorSettings::empty().with_fallback(off).attempt_teamwork, Some(false));
  assert_ne!(off, on);
  assert!(!off.has_executor_overrides());
}
