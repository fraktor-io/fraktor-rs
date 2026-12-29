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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What prepares the ground an actor system runs on.

use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::runtime_setup::PreparedBoundary;

/// A runtime that actor systems can run on.
///
/// A setup brings one through
/// [`Setup::runtime_source`](crate::kernel::actor::setup::Setup::runtime_source), and
/// a binary can link [default](crate::kernel::runtime_setup::DEFAULT_RUNTIMES) ones. The JVM
/// is the only runtime of Pekko, so Pekko has no counterpart.
pub trait RuntimeSource: Send + Sync {
  /// Makes what one new system runs on.
  ///
  /// `setup` holds the setups of the caller. The runtime adds the ones that it
  /// needs, such as a clock, and leaves those that the caller gave.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when the runtime cannot take another system.
  /// No system is created then.
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError>;
}
