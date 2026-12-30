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

//! A file that is sent over a connection.

use super::errors::IoError;

/// A file that is sent over a connection. A drop closes the file.
pub trait FileTransferChannel: Send + Sync {
  /// Reads the bytes at `offset` into `dst` and returns their number. 0 is the end of the file. May block.
  ///
  /// # Errors
  ///
  /// Returns why nothing was read.
  fn read_chunk(&mut self, offset: u64, dst: &mut [u8]) -> Result<usize, IoError>;
}
