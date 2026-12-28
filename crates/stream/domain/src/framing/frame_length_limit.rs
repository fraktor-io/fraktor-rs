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

//! Maximum length of an unterminated delimiter-framed run (`Framing.scala:271-286`).

/// The `maximumFrameLength` of delimiter framing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameLengthLimit {
  /// Largest run of bytes allowed without seeing the delimiter.
  pub maximum: i32,
}

impl FrameLengthLimit {
  /// Creates the limit for `maximum` bytes.
  #[must_use]
  pub const fn new(maximum: i32) -> Self {
    Self { maximum }
  }

  /// Returns `true` when `run_length` unterminated bytes exceed the limit, which fails the stage
  /// (`Framing.scala:273-281`).
  #[must_use]
  pub const fn is_exceeded_by(self, run_length: i32) -> bool {
    run_length > self.maximum
  }
}
