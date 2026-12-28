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

use alloc::string::ToString;
use core::num::{NonZeroU64, NonZeroUsize};

use fraktor_persistence_kernel_domain::journal::ReplayFilterConfigError;
use fraktor_persistence_typed_domain::effector::StashOverflowStrategy;

use super::PersistenceConfig;

/// `EventSourcedSettings.scala:64-65`, `Stash.scala:148-186` and `reference.conf:20-23` of `persistence`.
#[test]
fn persistence_config_has_the_stash_defaults_of_pekko() {
  let typed = Some(PersistenceConfig::TYPED_DEFAULT_STASH_CAPACITY);
  for (config, capacity, strategy) in [
    (PersistenceConfig::new("p1".into()), None, StashOverflowStrategy::Fail),
    (PersistenceConfig::typed("p1".into()), typed, StashOverflowStrategy::Discard),
  ] {
    assert_eq!(config.persistence_id, "p1");
    assert_eq!((config.stash_capacity, config.stash_overflow_strategy), (capacity, strategy));
  }
  assert_eq!(PersistenceConfig::TYPED_DEFAULT_STASH_CAPACITY.get(), 4096);
  for (limit, capacity) in [(i64::MIN, None), (-1, None), (0, None), (1, Some(1)), (i64::MAX, Some(i64::MAX as u64))] {
    assert_eq!(PersistenceConfig::classic_stash_capacity(limit).map(NonZeroU64::get), capacity, "{limit}");
  }
}

/// `ReplayFilter.scala:40`.
#[test]
fn a_replay_window_of_zero_is_refused_and_one_is_accepted() {
  let cfg_err = PersistenceConfig::new("p1".into()).with_replay_window_size(0).unwrap_err();
  assert_eq!(cfg_err, ReplayFilterConfigError::ZeroWindowSize);
  assert!(cfg_err.to_string().contains("windowSize"));

  let unit_cfg = PersistenceConfig::new("p1".into()).with_replay_window_size(1).expect("1 is accepted");
  assert_eq!(unit_cfg.replay_window_size, NonZeroUsize::new(1).expect("non-zero"));
}
