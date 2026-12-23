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

use fraktor_persistence_domain::event_sourcing::{Recovery, RetentionCriteria};
use fraktor_persistence_port::PersistencePluginId;

use crate::replay::ReplayFilterMode;

/// `stash-capacity` in the `reference.conf:29` of Pekko's `persistence-typed`.
const DEFAULT_STASH_CAPACITY: NonZeroU64 = NonZeroU64::new(4096).expect("not zero");

/// Configuration governing recovery, replay filtering, stashing, retention, and write backoff.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PersistenceConfig {
  /// Stable persistence identifier of this actor.
  pub persistence_id: String,
  /// Writer UUID for this actor incarnation.
  pub writer_uuid: String,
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
  /// Maximum number of raw rows requested per [`fraktor_persistence_port::journal::ReplayRead`] page.
  pub replay_page_size: u64,
  /// Optional explicit journal plugin identifier; falls back to registry default when `None`.
  pub journal_plugin_id: Option<PersistencePluginId>,
  /// Optional explicit snapshot store plugin identifier; falls back to registry default when `None`.
  pub snapshot_plugin_id: Option<PersistencePluginId>,
  /// Base delay in milliseconds for exponential write failure backoff.
  pub backoff_base_millis: u64,
  /// Maximum delay in milliseconds for exponential write failure backoff.
  pub backoff_max_millis: u64,
  /// Maximum number of consecutive write failures before stopping the actor.
  pub max_write_retries: u32,
}

impl PersistenceConfig {
  /// Constructs a configuration with Pekko-aligned defaults for `persistence_id` and `writer_uuid`.
  #[must_use]
  pub fn new(persistence_id: String, writer_uuid: String) -> Self {
    Self {
      persistence_id,
      writer_uuid,
      recovery: Recovery::Default,
      retention: RetentionCriteria::Disabled,
      stash_capacity: DEFAULT_STASH_CAPACITY,
      replay_filter_mode: ReplayFilterMode::RepairByDiscardOld,
      replay_window_size: 100,
      replay_page_size: 128,
      journal_plugin_id: None,
      snapshot_plugin_id: None,
      backoff_base_millis: 100,
      backoff_max_millis: 30_000,
      max_write_retries: 3,
    }
  }
}
