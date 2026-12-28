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

//! Configuration of a persistent actor.

use alloc::string::String;
use core::num::{NonZeroU64, NonZeroUsize};

use fraktor_persistence_kernel::replay::ReplayFilterMode;
use fraktor_persistence_kernel_domain::{
  effector::EffectorPhase,
  event_sourcing::Recovery,
  journal::{ReplayFilterBounds, ReplayFilterConfigError},
};
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_domain::{
  effector::StashOverflowStrategy, event_sourcing::RetentionCriteria, journal_failure::JournalFailurePolicy,
};

#[cfg(test)]
#[path = "persistence_config_test.rs"]
mod tests;

/// Configuration governing recovery, replay filtering, stashing, retention, and write failures.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistenceConfig {
  /// Stable persistence identifier of this actor.
  pub persistence_id: String,
  /// Snapshot and event replay bounds.
  pub recovery: Recovery,
  /// Automatic snapshot and deletion retention policy.
  pub retention: RetentionCriteria,
  /// Maximum number of commands stashed during recovery or persistence.
  ///
  /// `None` means unbounded, which is the default for classic persistent actors
  /// (`actor/src/main/resources/reference.conf:696-700`, `Stash.scala:148-186`).
  /// Typed persistence sets `Some(Self::TYPED_DEFAULT_STASH_CAPACITY)` (`4096`,
  /// `persistence-typed/src/main/resources/reference.conf:29`, `EventSourcedSettings.scala:64-65`).
  pub stash_capacity: Option<NonZeroU64>,
  /// What happens when a bounded stash is full (`Eventsourced.scala:222-235`,
  /// `persistence/src/main/resources/reference.conf:20-23`).
  pub stash_overflow_strategy: StashOverflowStrategy,
  /// Policy for overlapping writers detected during replay.
  pub replay_filter_mode: ReplayFilterMode,
  /// Sliding window size for [`ReplayFilter`](fraktor_persistence_kernel::replay::ReplayFilter) (`ReplayFilter.scala:40`).
  pub replay_window_size: NonZeroUsize,
  /// Number of sequence numbers that one request of a replay covers.
  pub replay_page_size: u64,
  /// Optional explicit journal plugin identifier; falls back to registry default when `None`.
  pub journal_plugin_id: Option<PersistencePluginId>,
  /// Optional explicit snapshot store plugin identifier; falls back to registry default when `None`.
  pub snapshot_plugin_id: Option<PersistencePluginId>,
  /// What to do when it is uncertain whether the journal stored a write.
  pub journal_failure_policy: JournalFailurePolicy,
  /// Whether a snapshot load failure is ignored and recovery falls back to replaying all events
  /// (`reference.conf:202`, `Eventsourced.scala:698-715`).
  pub snapshot_is_optional: bool,
}

impl PersistenceConfig {
  /// `stash-capacity` in `reference.conf:29` of Pekko's `persistence-typed`.
  pub const TYPED_DEFAULT_STASH_CAPACITY: NonZeroU64 = NonZeroU64::new(4096).expect("not zero");
  /// `replay-filter.window-size` in `reference.conf:252`.
  pub const DEFAULT_REPLAY_WINDOW_SIZE: NonZeroUsize = NonZeroUsize::new(100).expect("not zero");

  /// Constructs a classic configuration with Pekko-aligned defaults for `persistence_id`
  /// (unbounded stash, failing on bounded overflow).
  #[must_use]
  pub fn new(persistence_id: String) -> Self {
    Self {
      persistence_id,
      recovery: Recovery::Default,
      retention: RetentionCriteria::Disabled,
      stash_capacity: None,
      stash_overflow_strategy: StashOverflowStrategy::Fail,
      replay_filter_mode: ReplayFilterMode::RepairByDiscardOld,
      replay_window_size: Self::DEFAULT_REPLAY_WINDOW_SIZE,
      replay_page_size: 128,
      journal_plugin_id: None,
      snapshot_plugin_id: None,
      journal_failure_policy: JournalFailurePolicy::Stop,
      snapshot_is_optional: false,
    }
  }

  /// Constructs a typed-persistence configuration (`stash_capacity = Some(4096)`,
  /// `stash_overflow_strategy = StashOverflowStrategy::Discard`).
  #[must_use]
  pub fn typed(persistence_id: String) -> Self {
    let mut config = Self::new(persistence_id);
    config.stash_capacity = Some(Self::TYPED_DEFAULT_STASH_CAPACITY);
    config.stash_overflow_strategy = StashOverflowStrategy::Discard;
    config
  }

  /// Interprets a classic `stash-capacity` integer setting (`<= 0` means unbounded,
  /// `actor/src/main/scala/org/apache/pekko/actor/Stash.scala:148-186`).
  #[must_use]
  pub const fn classic_stash_capacity(limit: i64) -> Option<NonZeroU64> {
    match EffectorPhase::classic_stash_capacity(limit) {
      | Some(value) => NonZeroU64::new(value),
      | None => None,
    }
  }

  /// Validates and sets `replay_window_size` (`ReplayFilter.scala:40`).
  ///
  /// # Errors
  ///
  /// Returns [`ReplayFilterConfigError::ZeroWindowSize`] when `window_size == 0`.
  pub fn with_replay_window_size(mut self, window_size: usize) -> Result<Self, ReplayFilterConfigError> {
    let bounds = ReplayFilterBounds::new(
      u64::try_from(window_size).unwrap_or(u64::MAX),
      ReplayFilterBounds::DEFAULT.max_old_writers(),
    )?;
    let validated = usize::try_from(bounds.window_size()).unwrap_or(window_size);
    self.replay_window_size = NonZeroUsize::new(validated).ok_or(ReplayFilterConfigError::ZeroWindowSize)?;
    Ok(self)
  }
}
