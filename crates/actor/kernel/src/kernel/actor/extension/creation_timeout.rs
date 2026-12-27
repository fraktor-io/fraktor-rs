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
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use core::time::Duration;

use crate::kernel::actor::setup::Setup;

/// The most time another caller may spend waiting for an extension factory.
///
/// Set this in an actor system's setup to override the default of 20 seconds.
/// This mirrors `pekko.actor.creation-timeout` for registrations through
/// a non-owning system handle.
#[derive(Clone, Copy, Debug)]
pub struct ExtensionCreationTimeout(Duration);

impl ExtensionCreationTimeout {
  /// Sets the wait limit for a caller joining a factory already in progress.
  #[must_use]
  pub const fn new(timeout: Duration) -> Self {
    Self(timeout)
  }

  /// Returns `pekko.actor.creation-timeout`.
  #[must_use]
  pub const fn duration(self) -> Duration {
    self.0
  }
}

impl Default for ExtensionCreationTimeout {
  fn default() -> Self {
    Self(Duration::from_secs(20))
  }
}

impl Setup for ExtensionCreationTimeout {}
