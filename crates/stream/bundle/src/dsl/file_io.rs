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

//! `scaladsl.FileIO` (`FileIO.scala`): file sources and sinks over the std file port.

use std::{path::Path, sync::Arc};

use fraktor_stream_adaptor_std::StdFileChannelOpener;
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  io::{FileSinkStage, FileSourceStage},
};
use fraktor_stream_port::file::{FileChannelOpenerPort, FileWriteOptions};
use fraktor_stream_port::{IoErrorKind, PortIoError};

const DEFAULT_CHUNK_SIZE: usize = 8192;

/// Factories of reusable file sources and sinks; each materialization yields a fresh
/// [`IoResultFuture`](fraktor_stream_kernel::kernel::io::IoResultFuture).
pub struct FileIO;

fn opener() -> Arc<dyn FileChannelOpenerPort> {
  Arc::new(StdFileChannelOpener)
}

// The port names files by UTF-8 text; any other path is rejected instead of being replaced by a
// lossy conversion that names another file.
fn utf8(path: &Path) -> Result<&str, PortIoError> {
  path.to_str().ok_or_else(|| {
    PortIoError::new(IoErrorKind::InvalidArgument, format!("path {} is not valid UTF-8", path.display()))
  })
}

impl FileIO {
  /// Reads `path` in chunks of 8192 bytes (`FileIO.fromPath(f)`).
  ///
  /// # Errors
  /// Returns a [`PortIoError`] of kind `InvalidArgument` when `path` is not valid UTF-8.
  pub fn from_path(path: &Path) -> Result<FileSourceStage, StreamError> {
    Self::from_path_with(path, DEFAULT_CHUNK_SIZE, 0)
  }

  /// Reads `path` in chunks of `chunk_size` bytes from `start_position`
  /// (`FileIO.fromPath(f, chunkSize, startPosition)`).
  ///
  /// # Errors
  /// Returns a [`PortIoError`] of kind `InvalidArgument` when `path` is not valid UTF-8, or an
  /// [`IllegalArgumentError`](fraktor_stream_kernel::kernel::io::IllegalArgumentError) when
  /// `chunk_size` is zero.
  pub fn from_path_with(path: &Path, chunk_size: usize, start_position: u64) -> Result<FileSourceStage, StreamError> {
    FileSourceStage::new(opener(), utf8(path).map_err(StreamError::from_error)?, chunk_size, start_position)
  }

  /// Writes to `path`, replacing its contents (`FileIO.toPath(f)`).
  ///
  /// # Errors
  /// Returns `InvalidArgument` when `path` is not valid UTF-8.
  pub fn to_path(path: &Path) -> Result<FileSinkStage, PortIoError> {
    Self::to_path_with(path, FileWriteOptions::overwrite(), 0)
  }

  /// Writes to `path` with `options` from `start_position` (`FileIO.toPath(f, options, startPosition)`).
  ///
  /// # Errors
  /// Returns `InvalidArgument` when `path` is not valid UTF-8.
  pub fn to_path_with(
    path: &Path,
    options: FileWriteOptions,
    start_position: u64,
  ) -> Result<FileSinkStage, PortIoError> {
    Ok(FileSinkStage::new(opener(), utf8(path)?, options, start_position))
  }
}
