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

//! Pure ownership and slot-reindexing checks for GraphDSL materialized values.

use super::GraphWiringError;

/// Validates that a materialized-value handle belongs to the target builder and reindexes slots.
pub struct MatOwnerCheck;

impl MatOwnerCheck {
  /// Returns `Ok(())` when `actual_owner == expected_owner`, otherwise
  /// [`GraphWiringError::ForeignMatValue`].
  ///
  /// # Errors
  ///
  /// Returns [`GraphWiringError::ForeignMatValue`] if the handle belongs to another builder.
  pub const fn check_owner(expected_owner: usize, actual_owner: usize) -> Result<(), GraphWiringError> {
    if expected_owner == actual_owner {
      Ok(())
    } else {
      Err(GraphWiringError::ForeignMatValue)
    }
  }

  /// Offsets a slot or node index when embedding a partial graph, returning `None` on overflow.
  #[must_use]
  pub const fn reindex(index: usize, offset: usize) -> Option<usize> {
    index.checked_add(offset)
  }
}
