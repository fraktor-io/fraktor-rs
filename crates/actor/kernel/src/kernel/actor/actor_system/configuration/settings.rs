// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The settings of an actor system.

use alloc::format;
use alloc::string::String;
use core::fmt;

use crate::kernel::actor::setup::ActorSystemSetup;

#[cfg(test)]
#[path = "settings_test.rs"]
mod tests;

/// The text that stands for the user name in the rendered settings.
const REDACTED_USER_NAME: &str = "<username>";

/// The settings an actor system was created with.
///
/// Mirrors `org.apache.pekko.actor.ActorSystem.Settings`
/// (`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:387-493`).
/// The port has no HOCON configuration: the typed setups of the
/// [`ActorSystemSetup`] are the configuration, so the settings hold the
/// system's name and its setup.
///
/// The [`Display`](fmt::Display) form is the original's `toString` (line
/// 491 of the same file), which renders the configuration with redactions
/// (`ConfigOps.renderWithRedactions` in `pekko.util.Helpers`): every setup
/// is rendered with its `Debug` form, and each occurrence of the name of the
/// user running the process is replaced by `<username>`, so the text can go
/// to a log. The user name is the one the system's shard boundary reports;
/// a boundary that reports none leaves the text unredacted.
#[derive(Clone)]
pub struct Settings {
  name: String,
  setup: ActorSystemSetup,
  user_name: Option<String>,
}

impl Settings {
  /// Creates the settings of the system `name` with `setup`, whose text shows
  /// `<username>` in place of `user_name`.
  ///
  /// Mirrors `new ActorSystem.Settings(classLoader, cfg, name, setup)`
  /// (line 387 of the same file). A test kit whose system is a stub makes its
  /// settings with it, as `ActorSystemStub.scala:62-69` does.
  pub fn new(name: String, setup: ActorSystemSetup, user_name: Option<String>) -> Self {
    // An empty name would put the marker between every character.
    let user_name = user_name.filter(|user_name| !user_name.is_empty());
    Self { name, setup, user_name }
  }

  /// Returns the name of the system.
  ///
  /// Mirrors `Settings.name`.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the setup the system was created with.
  ///
  /// Mirrors `Settings.setup`.
  pub fn setup(&self) -> &ActorSystemSetup {
    &self.setup
  }

  fn render(&self) -> String {
    let mut text = format!("{{\n  name = \"{}\"\n  setup {{\n", self.name);
    for setup in self.setup.iter() {
      text.push_str(&format!("    {setup:?}\n"));
    }
    text.push_str("  }\n}\n");
    text
  }
}

impl fmt::Display for Settings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let text = self.render();
    match &self.user_name {
      | Some(user_name) => formatter.write_str(&text.replace(user_name.as_str(), REDACTED_USER_NAME)),
      | None => formatter.write_str(&text),
    }
  }
}

/// The `Debug` form is the redacted text, so a diagnostic log does not show
/// the user name either.
impl fmt::Debug for Settings {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_tuple("Settings").field(&format_args!("{self}")).finish()
  }
}
