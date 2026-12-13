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

//! Class of a byte read outside any JSON object (`JsonObjectParser.scala:171-181`).

/// What the JSON object scanner does with a byte found between objects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OuterByteClass {
  /// Any other byte: the input is not a stream of JSON objects.
  Invalid,
  /// `[`, `]`, `,` or whitespace: skipped.
  Skip,
  /// `{`: an object starts.
  ObjectStart,
}

impl OuterByteClass {
  /// Classifies a byte from whether it opens an object and whether it may be skipped.
  #[must_use]
  pub const fn of(is_object_start: bool, is_skippable: bool) -> Self {
    if is_object_start {
      Self::ObjectStart
    } else if is_skippable {
      Self::Skip
    } else {
      Self::Invalid
    }
  }

  /// Classifies `byte` (`JsonObjectParser.scala:171-181`).
  #[must_use]
  pub const fn classify(byte: u8) -> Self {
    let skippable = matches!(byte, b'[' | b']' | b',' | b' ' | b'\n' | b'\r' | b'\t');
    Self::of(byte == b'{', skippable)
  }
}
