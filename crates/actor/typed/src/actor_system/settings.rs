// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The settings of a typed actor system.

use core::fmt;

use fraktor_actor_kernel::kernel::{
  actor::actor_system::configuration::Settings as ClassicSettings, actor::setup::ActorSystemSetup,
};

/// The settings a typed actor system was created with.
///
/// Mirrors `org.apache.pekko.actor.typed.Settings`
/// (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/ActorSystem.scala:339-354`),
/// which wraps the settings of the classic system behind the typed one. The
/// port has no HOCON configuration, so there is no `config` member: the
/// typed setups of [`setup`](Self::setup) are the configuration.
///
/// The [`Display`](fmt::Display) form is the original's `toString`, the
/// configuration rendered with redactions: it is the classic settings' text,
/// in which the name of the user running the process is `<username>`.
#[derive(Clone)]
pub struct Settings {
  classic_settings: ClassicSettings,
  restart_stash_capacity: usize,
}

impl Settings {
  /// Default capacity of the supervision restart stash (`pekko.actor.typed.restart-stash-capacity`).
  pub const DEFAULT_RESTART_STASH_CAPACITY: usize = 1000;

  /// Creates the typed settings over `classic_settings`.
  ///
  /// Mirrors `new Settings(settings: classic.ActorSystem.Settings)`.
  pub fn new(classic_settings: ClassicSettings) -> Self {
    Self { classic_settings, restart_stash_capacity: Self::DEFAULT_RESTART_STASH_CAPACITY }
  }

  /// Returns the default stash capacity used by typed restart supervisors.
  #[must_use]
  pub const fn restart_stash_capacity(&self) -> usize {
    self.restart_stash_capacity
  }

  /// Returns a copy of these settings with `capacity` as the default restart
  /// stash capacity.
  #[must_use]
  pub const fn with_restart_stash_capacity(mut self, capacity: usize) -> Self {
    self.restart_stash_capacity = capacity;
    self
  }

  /// Returns the settings of the classic system behind the typed one.
  ///
  /// Mirrors `Settings.classicSettings`.
  pub fn classic_settings(&self) -> &ClassicSettings {
    &self.classic_settings
  }

  /// Returns the name of the system.
  ///
  /// Mirrors `Settings.name`.
  pub fn name(&self) -> &str {
    self.classic_settings.name()
  }

  /// Returns the setup the system was created with.
  ///
  /// Mirrors `Settings.setup`.
  pub fn setup(&self) -> &ActorSystemSetup {
    self.classic_settings.setup()
  }
}

impl fmt::Display for Settings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.classic_settings, formatter)
  }
}

/// The `Debug` form is the redacted text, as the classic settings' is.
impl fmt::Debug for Settings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("Settings").field(&format_args!("{self}")).finish()
  }
}
