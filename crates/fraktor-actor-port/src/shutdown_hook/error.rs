// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Error reported by a process shutdown hook registry.

use core::error::Error;
use core::fmt;

/// Why a [`ShutdownHooks`](super::ShutdownHooks) registry refused to add or
/// remove a hook.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShutdownHookError {
  /// Process shutdown is already in progress, matching the
  /// `IllegalStateException("Shutdown in progress")` thrown by
  /// `Runtime.addShutdownHook` and `Runtime.removeShutdownHook`
  /// (`CoordinatedShutdown.scala:854-868`).
  ShutdownInProgress,
}

impl fmt::Display for ShutdownHookError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ShutdownInProgress => formatter.write_str("Shutdown in progress"),
    }
  }
}

impl Error for ShutdownHookError {}
