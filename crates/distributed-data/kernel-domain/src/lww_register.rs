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

//! A register that keeps the last value written.

mod default_clock;
mod lww_register_clock;
mod reverse_clock;

use core::cmp::Ordering;

pub use default_clock::DefaultClock;
pub use lww_register_clock::LwwRegisterClock;
pub use reverse_clock::ReverseClock;

/// The last value written, by the timestamp of the write (`LWWRegister.scala:91-196`).
///
/// A merge depends on synchronized clocks. A node must not write twice with the same timestamp: a
/// merge cannot tell the two values apart, and then each side keeps its own one.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LwwRegister<N, A> {
  node: N,
  value: A,
  timestamp: i64,
}

impl<N, A> LwwRegister<N, A> {
  /// The first write. The clock gets 0 as the current timestamp (`LWWRegister.scala:58-59`).
  pub fn new(node: N, value: A, clock: &impl LwwRegisterClock<A>) -> Self {
    let timestamp = clock.next_timestamp(0, &value);
    Self { node, value, timestamp }
  }

  /// A write that is already known, such as one from a message (`LWWRegister.scala:123`).
  pub const fn from_parts(node: N, value: A, timestamp: i64) -> Self {
    Self { node, value, timestamp }
  }

  /// The register after a write of `node` (`LWWRegister.scala:171-172`).
  #[must_use]
  pub fn with_value(self, node: N, value: A, clock: &impl LwwRegisterClock<A>) -> Self {
    let timestamp = clock.next_timestamp(self.timestamp, &value);
    Self { node, value, timestamp }
  }

  /// The value.
  pub const fn value(&self) -> &A {
    &self.value
  }

  /// When the value was written, as the clock said.
  pub const fn timestamp(&self) -> i64 {
    self.timestamp
  }

  /// The node that wrote the value.
  pub const fn updated_by(&self) -> &N {
    &self.node
  }
}

impl<N: Ord, A> LwwRegister<N, A> {
  /// Keeps the write with the higher timestamp, or the one of the lower node if both have the same, and
  /// answers whether `self` changed (`LWWRegister.scala:174-178`).
  pub fn merge(&mut self, that: Self) -> bool {
    let that_wins = that.timestamp > self.timestamp
      || (that.timestamp == self.timestamp && matches!(that.node.cmp(&self.node), Ordering::Less));
    if that_wins {
      *self = that;
    }
    that_wins
  }
}
