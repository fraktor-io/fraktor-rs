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

//! What was taken off a list, the latest first.

use alloc::boxed::Box;

use super::chain::Chain;
use super::{EarliestFirst, ListNode};

/// Values taken off a list, in the order the list links them: the latest
/// first. It hands out nodes, so that whoever takes them under a lock can free
/// them outside.
///
/// Mirrors Pekko's `LatestFirstSystemMessageList`
/// (`SystemMessage.scala:61-105`).
pub(crate) struct LatestFirst<T>(pub(super) Chain<T>);

impl<T> LatestFirst<T> {
  /// Turns the order round (Pekko's `reverse`).
  pub(crate) fn reversed(self) -> EarliestFirst<T> {
    EarliestFirst(self.0.reversed_onto(Chain::empty()))
  }
}

impl<T> Iterator for LatestFirst<T> {
  type Item = Box<ListNode<T>>;

  fn next(&mut self) -> Option<Self::Item> {
    self.0.pop()
  }
}
