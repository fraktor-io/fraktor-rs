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

//! A node of a list.

use alloc::boxed::Box;

use super::NONE;

/// A value on its way through a list, in an allocation that its sender makes
/// and whoever takes the value frees.
///
/// Mirrors the hidden `next` field of Pekko's `SystemMessage`
/// (`SystemMessage.scala:202-209`), where the message is its own node.
pub(crate) struct ListNode<T> {
  /// The address of the node behind this one, or the front of the list when
  /// the sender last saw it. It means nothing once the node is off every list.
  pub(super) link: usize,
  /// The value.
  pub(crate) value: T,
}

impl<T> ListNode<T> {
  /// Puts `value` in a node that is linked to nothing.
  pub(crate) fn new(value: T) -> Box<Self> {
    Box::new(Self { link: NONE, value })
  }

  /// Returns the address the node is linked to, or what the front of the list
  /// said in its place.
  pub(crate) fn linked_to(&self) -> usize {
    self.link
  }
}
