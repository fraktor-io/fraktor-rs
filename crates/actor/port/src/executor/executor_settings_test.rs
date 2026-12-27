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

//! Unit tests for the merge of executor settings and for the sizes they give.

use core::{num::NonZeroUsize, time::Duration};

use super::{ExecutorKind, ExecutorSettings, FixedPoolSize, TaskPeekingMode, TaskQueueType};

const LIFE: ExecutorSettings =
  ExecutorSettings::empty().with_keep_alive_time(Duration::from_secs(5)).with_allow_core_timeout(false);

/// The bounds that a size function hands to the scaling, and what it returns
/// when the scaling answers `scaled`.
fn scaling<T>(
  scaled: usize,
  size: impl FnOnce(&mut dyn FnMut(usize, f64, usize) -> usize) -> T,
) -> (Option<(usize, f64, usize)>, T) {
  let mut bounds = None;
  let result = size(&mut |min, factor, max| {
    bounds = Some((min, factor, max));
    scaled
  });
  (bounds, result)
}

#[test]
fn a_fixed_thread_pool_size_leaves_the_core_bounds_out() {
  for size in [5, 0] {
    let settings = ExecutorSettings::empty()
      .with_executor(ExecutorKind::ThreadPool)
      .with_fixed_pool_size(FixedPoolSize::Threads(size))
      .with_core_pool_size_min(2)
      .with_core_pool_size_factor(1.5)
      .with_core_pool_size_max(16);

    assert_eq!(scaling(6, |scaled| settings.resolve_core_pool_size(scaled)), (None, Some(size)));
  }
}

#[test]
fn a_thread_pool_whose_fixed_size_is_off_scales_from_its_core_bounds() {
  let bounds = ExecutorSettings::empty()
    .with_executor(ExecutorKind::ThreadPool)
    .with_core_pool_size_min(2)
    .with_core_pool_size_factor(1.5)
    .with_core_pool_size_max(16);

  for settings in [bounds, bounds.with_fixed_pool_size(FixedPoolSize::Off)] {
    assert_eq!(scaling(6, |scaled| settings.resolve_core_pool_size(scaled)), (Some((2, 1.5, 16)), Some(6)));
  }
}

#[test]
fn a_thread_pool_without_size_keys_scales_from_the_default_core_bounds() {
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool);

  assert_eq!(scaling(8, |scaled| settings.resolve_core_pool_size(scaled)), (Some((8, 3.0, 64)), Some(8)));
}

#[test]
fn fork_join_overrides_pass_parallelism_values_to_scaling() {
  for executor in [ExecutorKind::ForkJoin, ExecutorKind::Default] {
    let settings = ExecutorSettings::empty()
      .with_executor(executor)
      .with_parallelism_min(2)
      .with_parallelism_factor(0.5)
      .with_parallelism_max(32);

    let expected = (Some((2, 0.5, 32)), NonZeroUsize::new(7));
    assert_eq!(scaling(7, |scaled| settings.resolve_parallelism(scaled)), expected, "executor {executor:?}");
  }
}

#[test]
fn fork_join_without_parallelism_overrides_scales_from_default_bounds() {
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::ForkJoin);

  let expected = (Some((8, 1.0, 64)), NonZeroUsize::new(9));
  assert_eq!(scaling(9, |scaled| settings.resolve_parallelism(scaled)), expected);
}

#[test]
fn only_a_thread_pool_may_scale_to_a_core_of_zero() {
  let thread_pool = ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool);
  let fork_join = ExecutorSettings::empty().with_executor(ExecutorKind::ForkJoin);

  assert_eq!(thread_pool.resolve_core_pool_size(|_, _, _| 0), Some(0));
  assert_eq!(fork_join.resolve_parallelism(|_, _, _| 0), Some(NonZeroUsize::MIN));
}

#[test]
fn a_named_executor_leaves_the_keys_of_the_other_one_out() {
  let keys = ExecutorSettings::empty().with_parallelism_min(3).with_fixed_pool_size(FixedPoolSize::Threads(5));

  for executor in [ExecutorKind::ForkJoin, ExecutorKind::Default] {
    assert_eq!(keys.with_executor(executor).resolve_core_pool_size(|_, _, _| 1), None, "executor {executor:?}");
  }
  assert_eq!(keys.with_executor(ExecutorKind::ThreadPool).resolve_parallelism(|_, _, _| 1), None);
}

#[test]
fn settings_without_an_executor_give_the_size_whose_keys_they_have() {
  let scaled = |_, _, _| 2;
  let core = ExecutorSettings::empty().with_core_pool_size_max(2);
  let off = ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Off);
  let parallelism = ExecutorSettings::empty().with_parallelism_max(2);

  for (settings, sizes) in [
    (core, (None, Some(2))),
    (off, (None, Some(2))),
    (parallelism, (NonZeroUsize::new(2), None)),
    (LIFE, (None, None)),
    (ExecutorSettings::empty().with_throughput(19), (None, None)),
    (ExecutorSettings::empty(), (None, None)),
  ] {
    let found = (settings.resolve_parallelism(scaled), settings.resolve_core_pool_size(scaled));
    assert_eq!(found, sizes, "{settings:?}");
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

#[test]
fn the_throughput_deadline_falls_back_and_is_no_executor_override() {
  let deadline = |millis| ExecutorSettings::empty().with_throughput_deadline_time(Duration::from_millis(millis));

  assert_eq!(deadline(0).with_fallback(deadline(100)), deadline(0), "0ms turns the deadline of the fallback off");
  assert_eq!(ExecutorSettings::empty().with_fallback(deadline(100)), deadline(100));
  assert_ne!(deadline(100), deadline(0));
  assert_ne!(deadline(0), ExecutorSettings::empty());
  assert!(!deadline(100).has_executor_overrides());
}

#[test]
fn the_life_settings_of_a_thread_pool_are_executor_settings() {
  let keep_alive = ExecutorSettings::empty().with_keep_alive_time(Duration::from_secs(5));
  let core_timeout = ExecutorSettings::empty().with_allow_core_timeout(false);

  for settings in [keep_alive, core_timeout] {
    assert!(settings.has_executor_overrides(), "{settings:?}");
    assert_ne!(settings, ExecutorSettings::empty());
  }
  assert!(!ExecutorSettings::empty().with_throughput(19).has_executor_overrides());
}

#[test]
fn each_setting_of_a_section_goes_ahead_of_the_fallback() {
  let fallback = LIFE.with_fixed_pool_size(FixedPoolSize::Threads(3)).with_core_pool_size_max(4);
  let own = ExecutorSettings::empty().with_keep_alive_time(Duration::ZERO).with_fixed_pool_size(FixedPoolSize::Off);

  let expected = own.with_allow_core_timeout(false).with_core_pool_size_max(4);
  assert_eq!(own.with_fallback(fallback), expected);
  assert_eq!(ExecutorSettings::empty().with_fallback(fallback), fallback);
}

#[test]
fn bounded_queue_and_max_pool_size_settings_resolve_and_merge() {
  let settings = ExecutorSettings::empty()
    .with_executor(ExecutorKind::ThreadPool)
    .with_max_pool_size_min(2)
    .with_max_pool_size_max(4)
    .with_task_queue_size(10)
    .with_task_queue_type(TaskQueueType::Array)
    .with_task_peeking_mode(TaskPeekingMode::Lifo);
  assert!(settings.has_executor_overrides());
  assert_eq!(settings.resolve_max_pool_size(|min, _, _| min), Some(2));
  assert_eq!(settings.resolve_task_queue_size(), Some(NonZeroUsize::new(10)));

  let unbounded = ExecutorSettings::empty().with_task_queue_size(-1);
  assert_eq!(unbounded.resolve_task_queue_size(), Some(None));
  assert_eq!(unbounded.with_fallback(settings).task_queue_size, Some(-1));
  assert_eq!(unbounded.with_fallback(settings).task_queue_type, Some(TaskQueueType::Array));
}

#[test]
fn core_bounds_without_max_bounds_scale_default_max_pool_size() {
  let core_only = ExecutorSettings::empty().with_core_pool_size_min(2).with_core_pool_size_max(4);
  assert_eq!(scaling(12, |scaled| core_only.resolve_max_pool_size(scaled)), (Some((8, 3.0, 64)), Some(12)));

  let with_off = core_only.with_fixed_pool_size(FixedPoolSize::Off);
  assert_eq!(scaling(12, |scaled| with_off.resolve_max_pool_size(scaled)), (Some((8, 3.0, 64)), Some(12)));
}

#[test]
fn affinity_pool_settings_use_pekko_defaults_and_merge() {
  let affinity = ExecutorSettings::empty().with_executor(ExecutorKind::AffinityPool);
  assert_eq!(scaling(6, |scaled| affinity.resolve_parallelism(scaled)), (Some((4, 0.8, 64)), NonZeroUsize::new(6)));
  assert_eq!(affinity.resolve_core_pool_size(|_, _, _| 1), None);
  assert_eq!(affinity.resolve_task_queue_size(), None);

  let configured = affinity.with_task_queue_size(256).with_idle_cpu_level(7).with_fair_work_distribution_threshold(64);
  assert!(configured.has_executor_overrides());
  assert_eq!(configured.resolve_affinity_task_queue_size(), NonZeroUsize::new(256));
  assert_eq!(ExecutorSettings::empty().with_fallback(configured), configured);
}
