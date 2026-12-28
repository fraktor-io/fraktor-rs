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

use super::LwwRegisterClock;

/// The first write wins: the wall clock counted backwards, but earlier than the register
/// (`LWWRegister.scala:44-47`).
///
/// It is one reading of the wall clock, so a caller makes one for each write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReverseClock {
  now_millis: i64,
}

impl ReverseClock {
  /// The clock at this moment, in milliseconds since the Unix epoch.
  #[must_use]
  pub const fn at(now_millis: i64) -> Self {
    Self { now_millis }
  }

  /// The earlier one of the negated wall clock and `current - 1`, which wrap as a `Long` does.
  const fn before(self, current: i64) -> i64 {
    let (reversed, next) = (0_i64.wrapping_sub(self.now_millis), current.wrapping_sub(1));
    if reversed < next {
      reversed
    } else {
      next
    }
  }
}

impl<A> LwwRegisterClock<A> for ReverseClock {
  fn next_timestamp(&self, current: i64, _value: &A) -> i64 {
    self.before(current)
  }
}
