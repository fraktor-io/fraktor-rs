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

//! Opens file channels (`FileChannel.open` with `Files.exists`/`isDirectory`/`isReadable` checks,
//! `IOSources.scala:68-79`).

use alloc::boxed::Box;

use super::{FileChannelPort, FileWriteOptions};
use crate::PortIoError;

/// The file system as the file stages see it.
pub trait FileChannelOpenerPort: Send + Sync {
  /// Opens `path` for reading.
  ///
  /// # Errors
  /// Returns `NotFound`, `IsDirectory`, `PermissionDenied` or another open failure.
  fn open_read(&self, path: &str) -> Result<Box<dyn FileChannelPort>, PortIoError>;

  /// Opens `path` for writing with `options`, positioned at `start_position` unless appending.
  ///
  /// # Errors
  /// Returns the open failure.
  fn open_write(
    &self,
    path: &str,
    options: FileWriteOptions,
    start_position: u64,
  ) -> Result<Box<dyn FileChannelPort>, PortIoError>;
}
