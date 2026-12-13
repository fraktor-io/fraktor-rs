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

//! The flush mode of one deflate call (`Deflater.NO_FLUSH`, `SYNC_FLUSH`, `finish`).

/// How much of its buffered input a deflater writes out in one call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeflateFlush {
  /// Keep what the compressor buffers (`compress`).
  None,
  /// Write out everything so far and align to a byte boundary (`SYNC_FLUSH`).
  Sync,
  /// Write out everything and end the stream (`finish`).
  Finish,
}
