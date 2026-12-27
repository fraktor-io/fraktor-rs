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

//! Materialized value combinators (`Materialization.scala:23-32`).

use core::any::Any;

use fraktor_stream_kernel_domain::traversal::KeepKind;

use super::NotUsed;

/// Standard materialized-value combination functions (`Keep.left`, `Keep.right`, `Keep.both`, `Keep.none`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Keep;

impl Keep {
  /// Keeps the left materialized value (`Materialization.scala:29`).
  #[must_use]
  pub fn left<L, R>(left: L, _right: R) -> L {
    left
  }

  /// Keeps the right materialized value (`Materialization.scala:30`).
  #[must_use]
  pub fn right<L, R>(_left: L, right: R) -> R {
    right
  }

  /// Keeps both materialized values as a tuple (`Materialization.scala:31`).
  #[must_use]
  pub fn both<L, R>(left: L, right: R) -> (L, R) {
    (left, right)
  }

  /// Discards both materialized values and returns [`NotUsed`] (`Materialization.scala:32`).
  #[must_use]
  pub fn none<L, R>(_left: L, _right: R) -> NotUsed {
    NotUsed
  }

  /// Returns which of the functions above `combine` is, or `None` for any other function
  /// (`combine eq Keep.left`, `BidiFlow.scala:75-90`).
  ///
  /// A function item has a type of its own, so its type tells which function it is.
  pub(crate) fn kind_of<L: 'static, R: 'static>(combine: &impl Any) -> Option<KeepKind> {
    let id = combine.type_id();
    if id == Self::left::<L, R>.type_id() {
      Some(KeepKind::Left)
    } else if id == Self::right::<L, R>.type_id() {
      Some(KeepKind::Right)
    } else if id == Self::both::<L, R>.type_id() {
      Some(KeepKind::Both)
    } else if id == Self::none::<L, R>.type_id() {
      Some(KeepKind::None)
    } else {
      None
    }
  }
}
