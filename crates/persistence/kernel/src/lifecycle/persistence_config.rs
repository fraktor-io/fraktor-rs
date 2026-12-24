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

//! Configuration for a [`crate::lifecycle::PersistentActor`].

use alloc::string::String;
use core::num::NonZeroU64;

use fraktor_persistence_domain::{
  event_sourcing::{Recovery, RetentionCriteria},
  journal_failure::JournalFailurePolicy,
};
use fraktor_persistence_port::PersistencePluginId;

use crate::replay::ReplayFilterMode;

/// `stash-capacity` in the `reference.conf:29` of Pekko's `persistence-typed`.
const DEFAULT_STASH_CAPACITY: NonZeroU64 = NonZeroU64::new(4096).expect("not zero");

/// Configuration governing recovery, replay filtering, stashing, retention, and write failures.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistenceConfig {
  /// Stable persistence identifier of this actor.
  pub persistence_id: String,
  /// Snapshot and event replay bounds.
  pub recovery: Recovery,
  /// Automatic snapshot and deletion retention policy.
  pub retention: RetentionCriteria,
  /// Maximum number of commands stashed during recovery or persistence, `4096` by default.
  ///
  /// Never zero, which would refuse each of these commands (`EventSourcedSettings.scala:64-65`).
  pub stash_capacity: NonZeroU64,
  /// Policy for overlapping writers detected during replay.
  pub replay_filter_mode: ReplayFilterMode,
  /// Sliding window size for [`crate::replay::ReplayFilter`].
  pub replay_window_size: usize,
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
  /// Constructs a configuration with Pekko-aligned defaults for `persistence_id`.
  #[must_use]
  pub fn new(persistence_id: String) -> Self {
    Self {
      persistence_id,
      recovery: Recovery::Default,
      retention: RetentionCriteria::Disabled,
      stash_capacity: DEFAULT_STASH_CAPACITY,
      replay_filter_mode: ReplayFilterMode::RepairByDiscardOld,
      replay_window_size: 100,
      replay_page_size: 128,
      journal_plugin_id: None,
      snapshot_plugin_id: None,
      journal_failure_policy: JournalFailurePolicy::Stop,
      snapshot_is_optional: false,
    }
  }
}
