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

//! What was taken off a list, the earliest first.

use super::chain::Chain;
use super::{LatestFirst, ListNode};

/// Values taken off a list, in the order they came: the earliest first.
///
/// Mirrors Pekko's `EarliestFirstSystemMessageList`
/// (`SystemMessage.scala:120-185`).
pub(crate) struct EarliestFirst<T>(pub(super) Chain<T>);

impl<T> EarliestFirst<T> {
  /// Returns `value` alone, which has been on no list yet.
  pub(crate) fn one(value: T) -> Self {
    let mut chain = Chain::empty();
    chain.push(ListNode::new(value));
    Self(chain)
  }

  /// Returns whether no value is left.
  pub(crate) fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  /// Turns the order round (Pekko's `reverse`).
  pub(crate) fn reversed(self) -> LatestFirst<T> {
    LatestFirst(self.0.reversed_onto(Chain::empty()))
  }

  /// Puts `earlier` ahead of these values and turns its order round, so that
  /// the earliest of all comes first (Pekko's `reversePrepend`).
  pub(crate) fn reverse_prepend(self, earlier: LatestFirst<T>) -> Self {
    Self(earlier.0.reversed_onto(self.0))
  }
}

impl<T> Default for EarliestFirst<T> {
  fn default() -> Self {
    Self(Chain::empty())
  }
}

impl<T> Iterator for EarliestFirst<T> {
  type Item = T;

  fn next(&mut self) -> Option<T> {
    self.0.pop().map(|node| node.value)
  }
}
