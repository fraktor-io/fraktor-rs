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

//! Settings of a durable state aggregate (`DurableStateSettings.scala:116-124`).

use core::{num::NonZeroU64, time::Duration};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_persistence_kernel::extension::DurableStateStoreSettings;
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_domain::effector::TypedStashOverflowStrategy;

use crate::internal::DEFAULT_STASH_CAPACITY;

/// What an aggregate takes from `pekko.persistence.typed`, and the store that it selects.
pub(crate) struct DurableStateSettings {
  /// How many commands can wait. A typed stash is never unbounded (`DurableStateSettings.scala:67-68`).
  pub(crate) stash_capacity: NonZeroU64,
  pub(crate) stash_overflow_strategy: TypedStashOverflowStrategy,
  /// `None` takes the timeout of the actor system.
  pub(crate) recovery_timeout: Option<Duration>,
  /// `None` selects the default store.
  pub(crate) store_plugin_id: Option<PersistencePluginId>,
  pub(crate) store_plugin_config: DropOneByOne<Option<DurableStateStoreSettings>>,
}

impl Default for DurableStateSettings {
  fn default() -> Self {
    Self {
      stash_capacity: DEFAULT_STASH_CAPACITY,
      stash_overflow_strategy: TypedStashOverflowStrategy::default(),
      recovery_timeout: None,
      store_plugin_id: None,
      store_plugin_config: DropOneByOne(None),
    }
  }
}
