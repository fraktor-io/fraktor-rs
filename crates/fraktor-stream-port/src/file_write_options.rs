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

//! Open options of a file sink (`FileIO.toPath(path, options)`, `StandardOpenOption`).

/// How a file sink opens its file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileWriteOptions {
  /// Create the file when missing (`CREATE`).
  pub create: bool,
  /// Fail when the file exists (`CREATE_NEW`).
  pub create_new: bool,
  /// Truncate an existing file (`TRUNCATE_EXISTING`).
  pub truncate: bool,
  /// Write at the end of the file (`APPEND`).
  pub append: bool,
}

impl FileWriteOptions {
  /// The default options of `FileIO.toPath`: `WRITE`, `TRUNCATE_EXISTING`, `CREATE`.
  #[must_use]
  pub const fn overwrite() -> Self {
    Self { create: true, create_new: false, truncate: true, append: false }
  }

  /// `WRITE`, `APPEND`, `CREATE`.
  #[must_use]
  pub const fn append() -> Self {
    Self { create: true, create_new: false, truncate: false, append: true }
  }

  /// `WRITE`, `CREATE` without truncation, for writing at a start position.
  #[must_use]
  pub const fn write_in_place() -> Self {
    Self { create: true, create_new: false, truncate: false, append: false }
  }
}
