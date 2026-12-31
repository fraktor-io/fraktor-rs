// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The place of a value of the user, without the type of that value.

#[cfg(test)]
#[path = "user_slot_test.rs"]
mod tests;

/// A place that may hold a value of the user.
///
/// It is a trait and not a closure, because the table of a `dyn FnMut` brings two more functions
/// for each type.
pub(crate) trait UserSlot {
  /// Drops the value, if there is one. The slot is empty even when the `Drop` panics.
  fn empty(&mut self);
}

impl<V> UserSlot for Option<V> {
  fn empty(&mut self) {
    *self = None;
  }
}
