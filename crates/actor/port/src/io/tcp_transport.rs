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

//! The TCP and file capabilities of a host.

use alloc::boxed::Box;

use super::errors::{IoError, IoErrorKind, IoPhase};
use super::ids::SelectorId;
use super::requests::FilePath;
use super::{FileTransferChannel, IoEventSink, IoSelector};

#[cfg(test)]
#[path = "tcp_transport_test.rs"]
mod tests;

/// The TCP and file capabilities of a host. Mirrors `SelectorProvider` and `FileChannel.open`.
pub trait TcpTransport: Send + Sync {
  /// Opens the selector `id`, which posts its events to `sink`.
  ///
  /// The selector drops `sink` when it has shut down.
  ///
  /// # Errors
  ///
  /// Returns why the host could not open a selector.
  fn open_selector(&self, id: SelectorId, sink: Box<dyn IoEventSink>) -> Result<Box<dyn IoSelector>, IoError>;

  /// Opens the file at `path` for reading. May block.
  ///
  /// # Errors
  ///
  /// Returns why the file could not be opened, and [`Unsupported`](IoErrorKind::Unsupported) by default,
  /// for a host without files.
  fn open_file(&self, path: &FilePath) -> Result<Box<dyn FileTransferChannel>, IoError> {
    let error = IoError::new(IoErrorKind::Unsupported, IoPhase::Open);
    Err(error.with_description(path.as_str()))
  }
}
