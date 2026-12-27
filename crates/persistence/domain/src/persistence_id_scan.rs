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

//! Discovery of persistence identifiers whose creation order is not their lexical order.

/// What a live scan does after one page. The scan starts after the last delivered
/// identifier and continues from the first one, so it covers the whole catalogue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PersistenceIdScan {
  /// Deliver the identifiers this subscription has not seen.
  Emit,
  /// Read on after the last row of the page.
  Next,
  /// Read again from the first identifier.
  Restart,
  /// The whole catalogue holds nothing new. Wait for the next refresh.
  Drained,
}

impl PersistenceIdScan {
  /// Keeps an undelivered identifier. An oversized page keeps every row, so that the
  /// page check sees its size and rejects it.
  #[must_use]
  pub const fn keeps(rows: usize, limit: usize, delivered: bool) -> bool {
    rows > limit || !delivered
  }

  /// Judges a page of `rows` identifiers, `fresh` of them not delivered before.
  /// `wrapped` tells that the scan began at the first identifier, and `passed`
  /// that it has reached the position it originally started from.
  #[must_use]
  pub const fn after_page(rows: usize, fresh: usize, wrapped: bool, passed: bool) -> Self {
    if fresh != 0 {
      Self::Emit
    } else if wrapped && (rows == 0 || passed) {
      Self::Drained
    } else if rows == 0 {
      Self::Restart
    } else {
      Self::Next
    }
  }
}
