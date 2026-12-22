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

//! Kinds of IO failure the kernel distinguishes (`java.nio.file` exceptions used by `FileIO`).

/// The class of an IO failure reported by a port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoErrorKind {
  /// The file does not exist (`NoSuchFileException`).
  NotFound,
  /// The path names a directory where a file was expected.
  IsDirectory,
  /// The process lacks the permission (`AccessDeniedException`, missing read permission).
  PermissionDenied,
  /// The file already exists and the options forbid it (`FileAlreadyExistsException`).
  AlreadyExists,
  /// The arguments are not allowed together, or a path cannot be represented
  /// (`IllegalArgumentException` from `FileChannel.open`).
  InvalidArgument,
  /// The channel or stream was closed (`ClosedChannelException`, `IOException("Stream closed")`).
  Closed,
  /// Corrupt compressed data (`java.util.zip.DataFormatException`).
  DataFormat,
  /// A libzstd failure (`com.github.luben.zstd.ZstdException`).
  Zstd,
  /// The native codec state was released (`IllegalStateException` of a closed zstd context or
  /// an ended `Deflater`).
  IllegalState,
  /// Any other IO failure (`IOException`).
  Other,
}
