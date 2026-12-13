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

//! `IOResult` (`IOResult.scala:27-72`).

use crate::kernel::error::StreamError;

/// Bytes read or written by an IO stage, and whether it succeeded.
#[derive(Debug, Clone)]
pub struct IoResult {
  count: u64,
  status: Result<(), StreamError>,
}

impl IoResult {
  /// A successful result after `count` bytes (`IOResult.createSuccessful`).
  #[must_use]
  pub const fn successful(count: u64) -> Self {
    Self { count, status: Ok(()) }
  }

  /// A failed result after `count` bytes (`IOResult.createFailed`).
  #[must_use]
  pub const fn failed(count: u64, error: StreamError) -> Self {
    Self { count, status: Err(error) }
  }

  /// Returns the number of bytes read or written (`count`).
  #[must_use]
  pub const fn count(&self) -> u64 {
    self.count
  }

  /// Returns `true` when the status is a success (`wasSuccessful`).
  #[must_use]
  pub const fn was_successful(&self) -> bool {
    self.status.is_ok()
  }

  /// Returns the failure of a failed result (`getError`).
  #[must_use]
  pub fn error(&self) -> Option<&StreamError> {
    self.status.as_ref().err()
  }
}
