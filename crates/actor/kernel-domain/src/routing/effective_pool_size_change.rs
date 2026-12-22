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

//! The size change a pool without a resizer makes for `AdjustPoolSize`.

#[cfg(test)]
#[path = "effective_pool_size_change_test.rs"]
mod tests;

/// Returns how many routees a pool without a resizer holding `current_size`
/// routees adds (a positive result) or abandons (a negative result) when it
/// receives `AdjustPoolSize(change)`.
///
/// The pool keeps at least one routee: a shrink below one stops at one, and
/// an empty pool gains one routee even for a zero or negative `change`.
///
/// Mirrors `effectiveChange = math.max(1, currentSize + change) - currentSize`
/// of `RouterPoolActor` (`routing/RoutedActorCell.scala:208`), whose `Int`
/// arithmetic wraps on overflow.
#[must_use]
pub const fn effective_pool_size_change(current_size: i32, change: i32) -> i32 {
  let requested = current_size.wrapping_add(change);
  let target = if requested < 1 { 1 } else { requested };
  target.wrapping_sub(current_size)
}
