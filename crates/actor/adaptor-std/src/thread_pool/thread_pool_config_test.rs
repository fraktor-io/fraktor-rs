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

//! Unit tests for the settings of a thread pool.

use std::time::Duration;

use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings, FixedPoolSize};

use super::ThreadPoolConfig;
use crate::thread_pool::scaled_pool_size;

#[test]
fn a_thread_ends_after_sixty_idle_seconds_by_default() {
  let config = ThreadPoolConfig::new(3);

  assert_eq!((config.core(), config.keep_alive_time()), (3, Duration::from_secs(60)));
  assert!(config.allows_core_timeout());
}

#[test]
fn the_one_thread_of_a_pinned_dispatcher_does_not_time_out() {
  let config = ThreadPoolConfig::pinned();

  assert_eq!(config.core(), 1);
  assert!(!config.allows_core_timeout());
}

#[test]
fn settings_change_only_what_they_have() {
  let config = ThreadPoolConfig::new(3).with_keep_alive_time(Duration::from_secs(5)).with_allow_core_timeout(false);
  let size = ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Threads(7));
  let time = ExecutorSettings::empty().with_keep_alive_time(Duration::from_secs(9));
  let timeout = ExecutorSettings::empty().with_allow_core_timeout(true);

  assert_eq!(config.with_settings(&ExecutorSettings::empty()), config);
  assert_eq!(config.with_settings(&size), config.with_core(7));
  assert_eq!(config.with_settings(&time), config.with_keep_alive_time(Duration::from_secs(9)));
  assert_eq!(config.with_settings(&timeout), config.with_allow_core_timeout(true));
}

#[test]
fn settings_that_name_another_executor_change_nothing() {
  let config = ThreadPoolConfig::new(3).with_keep_alive_time(Duration::from_secs(5));
  let keys = ExecutorSettings::empty()
    .with_fixed_pool_size(FixedPoolSize::Threads(0))
    .with_keep_alive_time(Duration::ZERO)
    .with_allow_core_timeout(false);

  for executor in [ExecutorKind::Default, ExecutorKind::ForkJoin] {
    assert_eq!(config.with_settings(&keys.with_executor(executor)), config, "{executor:?}");
  }
}

#[test]
fn a_fixed_size_of_off_scales_with_the_processors() {
  let off = ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Off);

  assert_eq!(ThreadPoolConfig::new(3).with_settings(&off).core(), scaled_pool_size(8, 3.0, 64));
}

#[test]
fn a_keep_alive_time_counts_in_whole_milliseconds() {
  for (time, whole) in [
    (Duration::from_micros(300), Duration::ZERO),
    (Duration::from_nanos(1_999_999), Duration::from_millis(1)),
    (Duration::MAX, Duration::new(u64::MAX, 999_000_000)),
  ] {
    let settings = ExecutorSettings::empty().with_keep_alive_time(time);
    assert_eq!(ThreadPoolConfig::new(3).with_settings(&settings).keep_alive_time(), whole);
  }
}

#[test]
#[should_panic(expected = "a thread pool cannot have a fixed-pool-size of 0")]
fn a_fixed_size_of_zero_is_refused() {
  let zero = ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Threads(0));

  ThreadPoolConfig::new(3).with_settings(&zero);
}

#[test]
#[should_panic(expected = "a thread pool needs a maximum pool size above zero")]
fn a_maximum_pool_size_of_zero_is_refused_on_check() {
  ThreadPoolConfig::new(0).with_max_pool_size(0).check();
}

#[test]
#[should_panic(expected = "a thread pool needs a maximum pool size above zero")]
fn zero_core_and_zero_max_bounds_are_refused_on_check() {
  let zero_bounds = ExecutorSettings::empty().with_core_pool_size_max(0).with_max_pool_size_max(0);
  ThreadPoolConfig::new(3).with_settings(&zero_bounds).check();
}

#[test]
fn core_bounds_without_max_bounds_scale_reference_defaults() {
  let core_only = ExecutorSettings::empty().with_core_pool_size_min(0).with_core_pool_size_max(0);
  let config = ThreadPoolConfig::new(3).with_settings(&core_only);
  assert_eq!(config.core(), 0);
  assert_eq!(config.effective_max_pool_size(), scaled_pool_size(8, 3.0, 64));
  config.check();
}
