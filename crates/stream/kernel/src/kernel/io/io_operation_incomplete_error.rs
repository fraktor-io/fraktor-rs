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

//! `IOOperationIncompleteException` (`IOResult.scala:82-89`).

use alloc::{format, string::String};
use core::{error::Error, fmt};

use crate::kernel::error::StreamError;

/// The stream ended or failed while an IO operation was still in progress.
#[derive(Debug, Clone)]
pub struct IoOperationIncompleteError {
  message: String,
  count: u64,
  cause: StreamError,
}

impl IoOperationIncompleteError {
  /// The error after `count` bytes because of `cause`.
  #[must_use]
  pub fn new(count: u64, cause: StreamError) -> Self {
    let message = format!("IO operation was stopped unexpectedly after {count} bytes because of {cause}");
    Self { message, count, cause }
  }

  /// The error with an explicit `message`.
  #[must_use]
  pub fn with_message(message: impl Into<String>, count: u64, cause: StreamError) -> Self {
    Self { message: message.into(), count, cause }
  }

  /// Returns the bytes read or written up until the error.
  #[must_use]
  pub const fn count(&self) -> u64 {
    self.count
  }

  /// Returns the cause (`getCause`).
  #[must_use]
  pub const fn cause(&self) -> &StreamError {
    &self.cause
  }
}

impl fmt::Display for IoOperationIncompleteError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.message)
  }
}

impl Error for IoOperationIncompleteError {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    Some(&self.cause)
  }
}
