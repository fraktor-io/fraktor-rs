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

use crate::actor_system::RestartStashCapacity;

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
}

impl Settings {
  /// Creates the typed settings over `classic_settings`.
  ///
  /// Mirrors `new Settings(settings: classic.ActorSystem.Settings)`.
  pub fn new(classic_settings: ClassicSettings) -> Self {
    Self { classic_settings }
  }

  /// Returns how many messages and signals a supervised actor stashes while it
  /// waits for its restart: the [`RestartStashCapacity`] of the setup.
  ///
  /// Mirrors `Settings.RestartStashCapacity` (`ActorSystem.scala:352-353`).
  #[must_use]
  pub fn restart_stash_capacity(&self) -> usize {
    self.setup().get::<RestartStashCapacity>().copied().unwrap_or_default().get()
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
