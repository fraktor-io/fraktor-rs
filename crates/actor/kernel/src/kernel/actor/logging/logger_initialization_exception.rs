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

//! The failure of a logger to start.

use alloc::string::String;
use core::fmt;

/// The failure of a logger to answer `InitializeLogger` with
/// [`LoggerInitialized`](super::LoggerInitialized) in time.
///
/// Mirrors `org.apache.pekko.event.Logging.LoggerInitializationException`
/// (`event/Logging.scala:1003`), which `LoggingBus.addLogger` throws when a
/// logger answers something else or does not answer within
/// `pekko.logger-startup-timeout` (`event/Logging.scala:216-243`). As the
/// port's other exceptions, it displays its message only.
use core::error;
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoggerInitializationException {
  message: String,
}

impl LoggerInitializationException {
  /// The name Pekko's `toString` puts before the message.
  pub(crate) const PEKKO_CLASS_NAME: &'static str = "org.apache.pekko.event.Logging$LoggerInitializationException";

  /// Creates the failure with its message.
  pub fn new(message: String) -> Self {
    Self { message }
  }

  /// Returns the message.
  pub fn message(&self) -> &str {
    &self.message
  }
}

impl fmt::Display for LoggerInitializationException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.message)
  }
}

impl error::Error for LoggerInitializationException {}
