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

//! Settings of an event sourced aggregate (`EventSourcedSettings.scala:91-100`).

use core::num::NonZeroU64;

use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_domain::effector::TypedStashOverflowStrategy;

use super::DEFAULT_STASH_CAPACITY;

/// What an aggregate takes from `pekko.persistence.typed`, and the plugins that it selects.
///
/// `snapshot-is-optional` and the replay filter are settings of a plugin, and the `Persistence`
/// extension has them (`BehaviorSetup.scala:90-93`).
pub(crate) struct EventSourcedSettings {
  /// How many commands can wait. A typed stash is never unbounded (`EventSourcedSettings.scala:64-65`).
  pub(crate) stash_capacity: NonZeroU64,
  pub(crate) stash_overflow_strategy: TypedStashOverflowStrategy,
  /// `None` selects the default journal.
  pub(crate) journal_plugin_id: Option<PersistencePluginId>,
  /// `None` selects the default snapshot store.
  pub(crate) snapshot_plugin_id: Option<PersistencePluginId>,
}

impl Default for EventSourcedSettings {
  fn default() -> Self {
    Self {
      stash_capacity: DEFAULT_STASH_CAPACITY,
      stash_overflow_strategy: TypedStashOverflowStrategy::default(),
      journal_plugin_id: None,
      snapshot_plugin_id: None,
    }
  }
}
