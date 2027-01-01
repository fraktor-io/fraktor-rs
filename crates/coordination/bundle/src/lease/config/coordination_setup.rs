// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The setup of an actor system that uses leases.

use alloc::{
  collections::BTreeMap,
  string::{String, ToString},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::WeakActorSystem, setup::Setup},
  drop_one_by_one::DropOneByOne,
  sync::Arc,
};

use super::{Implementation, LeaseConfig};
use crate::lease::{Lease, LeaseError, LeaseSettings};

/// The configuration sections of the leases and the implementations that they name.
///
/// Pekko reads the sections from its configuration and loads the class that `lease-class` names by
/// reflection (`LeaseProvider.scala:104-117`). Here the program registers each implementation
/// under a name, and `lease-class` selects it.
///
/// The last owner of the setup drops the implementations. Each goes by itself, also when another one takes
/// its place, and a panic of its `Drop` stays inside.
#[derive(Clone, Debug, Default)]
pub struct CoordinationSetup {
  sections: BTreeMap<String, LeaseConfig>,
  implementations: DropOneByOne<BTreeMap<String, Implementation>>,
}

impl CoordinationSetup {
  /// The path of the section that completes every other one.
  pub const DEFAULT_CONFIG_PATH: &'static str = "fraktor.coordination.lease";

  /// Creates a setup without implementations. Its only section is the default one, with the values
  /// of [`LeaseConfig::reference`].
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Stores `config` under `config_path`, in place of an earlier section.
  ///
  /// The section at [`DEFAULT_CONFIG_PATH`](Self::DEFAULT_CONFIG_PATH) completes the others, and
  /// [`LeaseConfig::reference`] completes it.
  #[must_use]
  pub fn with_lease_config(mut self, config_path: &str, config: LeaseConfig) -> Self {
    self.sections.insert(config_path.to_string(), config);
    self
  }

  /// Registers `create` under `name`, in place of an earlier implementation.
  ///
  /// It stands for the constructor that Pekko calls, with the settings and the actor system
  /// (`LeaseProvider.scala:108-114`).
  #[must_use]
  pub fn with_implementation<F>(mut self, name: &str, create: F) -> Self
  where
    F: Fn(LeaseSettings, &WeakActorSystem) -> Result<Arc<dyn Lease>, LeaseError> + Send + Sync + 'static,
  {
    drop(DropOneByOne(self.implementations.insert(name.to_string(), Implementation::new(create))));
    self
  }

  /// Returns the completed section at `config_path`, or `None` when there is none.
  #[must_use]
  pub fn lease_config(&self, config_path: &str) -> Option<LeaseConfig> {
    let default = self.sections.get(Self::DEFAULT_CONFIG_PATH).cloned().unwrap_or_default();
    let default = default.with_fallback(&LeaseConfig::reference());
    if config_path == Self::DEFAULT_CONFIG_PATH {
      return Some(default);
    }
    self.sections.get(config_path).map(|section| section.clone().with_fallback(&default))
  }

  pub(crate) fn implementation(&self, name: &str) -> Option<&Implementation> {
    self.implementations.get(name)
  }
}

impl Setup for CoordinationSetup {}
