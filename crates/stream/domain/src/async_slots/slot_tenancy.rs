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

//! Which element a reused slot of the `mapAsync` family belongs to (`Ops.scala:1323-1347`).

#[cfg(test)]
#[path = "slot_tenancy_test.rs"]
mod tests;

/// The generation of a slot, and whether its element still holds it.
///
/// Pekko makes a `Holder` for each element, so what an earlier element left behind reaches only its
/// own holder. A slot that serves one element after the other needs a generation for that: each
/// element leases the slot under the next one, and only the current lease of an occupied slot may
/// change it. The generation wraps, so a lease is mistaken for a later one only after `2^64` leases
/// of the same slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotTenancy {
  generation: u64,
  occupied: bool,
}

impl SlotTenancy {
  /// Creates the tenancy of a slot that no element has leased yet.
  #[must_use]
  pub const fn new() -> Self {
    Self { generation: 0, occupied: false }
  }

  /// Returns the generation of the latest lease, or zero before the first one.
  #[must_use]
  pub const fn generation(self) -> u64 {
    self.generation
  }

  /// Leases the slot to the next element, which does not occupy it yet.
  #[must_use]
  pub const fn lease(self) -> Self {
    Self { generation: self.generation.wrapping_add(1), occupied: false }
  }

  /// Lets the element of the latest lease occupy the slot.
  #[must_use]
  pub const fn occupy(self) -> Self {
    Self { generation: self.generation, occupied: true }
  }

  /// Ends the stay of the element. Its generation remains until the next lease.
  #[must_use]
  pub const fn vacate(self) -> Self {
    Self { generation: self.generation, occupied: false }
  }

  /// Returns whether the element leased under `generation` still occupies the slot, so that it may
  /// change what the slot holds.
  #[must_use]
  pub const fn admits(self, generation: u64) -> bool {
    self.occupied && self.generation == generation
  }
}

impl Default for SlotTenancy {
  fn default() -> Self {
    Self::new()
  }
}
