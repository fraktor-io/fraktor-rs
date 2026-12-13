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

//! The end directive of one zstd streaming call (`ZSTD_EndDirective`).

/// What a zstd streaming compression call does after consuming its input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ZstdEndDirective {
  /// Keep buffering (`ZSTD_e_continue`).
  Continue,
  /// Write out a complete block (`ZSTD_e_flush`).
  Flush,
  /// Write out everything and end the frame (`ZSTD_e_end`).
  End,
}
