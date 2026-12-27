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

/// The last write wins: the wall clock, but later than the register (`LWWRegister.scala:33-36`).
///
/// It is one reading of the wall clock, so a caller makes one for each write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DefaultClock {
  now_millis: i64,
}

impl DefaultClock {
  /// The clock at this moment, in milliseconds since the Unix epoch.
  #[must_use]
  pub const fn at(now_millis: i64) -> Self {
    Self { now_millis }
  }

  /// The later one of the wall clock and `current + 1`, which wraps as a `Long` does.
  const fn after(self, current: i64) -> i64 {
    let next = current.wrapping_add(1);
    if self.now_millis < next {
      next
    } else {
      self.now_millis
    }
  }
}

impl<A> LwwRegisterClock<A> for DefaultClock {
  fn next_timestamp(&self, current: i64, _value: &A) -> i64 {
    self.after(current)
  }
}
