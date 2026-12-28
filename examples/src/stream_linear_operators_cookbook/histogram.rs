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

//! Accumulator of the `fold` scenario (`sourceorflow/Fold.scala:25-29`, `#histogram`).

/// Counts the numbers below 100 and the others.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Histogram {
  /// How many numbers were below 100.
  pub low: u64,
  /// How many numbers were 100 or more.
  pub high: u64,
}

impl Histogram {
  /// Counts `number`.
  pub const fn add(&mut self, number: i32) {
    if number < 100 {
      self.low += 1;
    } else {
      self.high += 1;
    }
  }
}
