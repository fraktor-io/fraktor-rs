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

//! One page of a read-journal query.

use alloc::vec::Vec;

/// Rows of one page and the journal position at which they were read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryPage<T, M> {
  /// Rows in query order.
  pub rows: Vec<T>,
  /// Highest position stored for the queried entity, tag or catalogue when the page was
  /// read, whatever the requested range. No row lies beyond it. An empty journal reports
  /// sequence number zero or [`crate::read_journal::ReadJournalOffset::NoOffset`].
  ///
  /// A finite query keeps the value of its first page as its upper bound.
  pub highest: M,
}
