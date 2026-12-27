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

//! Whether the size of a sent message is logged.

/// What the log tells about a message of some class. A logged size raises the maximum of that class, so
/// that only a message more than 10% larger is logged next (`RemoteInstrument.scala:135-155`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadSizeReport {
  /// Nothing. The maximum of the class stays as it is.
  Silent,
  /// The first message of its class that reaches the threshold.
  First {
    /// The maximum of the class from now on.
    maximum: i32,
  },
  /// A message above the maximum of its class.
  NewMaximum {
    /// The maximum of the class from now on.
    maximum: i32,
  },
}

impl PayloadSizeReport {
  /// The report on a message of `size` bytes, whose class has the maximum `known` so far. The sizes are
  /// `Int`s as in Pekko.
  #[must_use]
  pub const fn of(threshold: i32, known: Option<i32>, size: i32) -> Self {
    if size < threshold {
      return Self::Silent;
    }
    match known {
      | None => Self::First { maximum: Self::maximum_after(size) },
      | Some(maximum) if size > maximum => Self::NewMaximum { maximum: Self::maximum_after(size) },
      | Some(_) => Self::Silent,
    }
  }

  /// `(size * 1.1).toInt`, which cuts the fraction off and stops at the largest `Int`
  /// (`RemoteInstrument.scala:141-142`).
  const fn maximum_after(size: i32) -> i32 {
    size.saturating_add(size / 10)
  }
}
