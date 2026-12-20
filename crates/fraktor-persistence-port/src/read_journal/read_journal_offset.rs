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

//! Cursor offset representation for read-journal event and state-change queries.

use alloc::boxed::Box;
use core::fmt;

/// Offset cursor passed to and returned by [`crate::read_journal::ReadJournalPort`] queries.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub enum ReadJournalOffset {
  /// Start from the beginning of the query stream.
  #[default]
  NoOffset,
  /// Monotonic integer sequence offset.
  Sequence(u64),
  /// Time-based UUID string offset.
  TimeBasedUuid(Box<str>),
  /// Backend-defined opaque cursor token.
  Opaque(Box<str>),
}

impl fmt::Debug for ReadJournalOffset {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NoOffset => f.write_str("NoOffset"),
      | Self::Sequence(seq) => f.debug_tuple("Sequence").field(seq).finish(),
      | Self::TimeBasedUuid(_) => f.write_str("TimeBasedUuid(..)"),
      | Self::Opaque(_) => f.write_str("Opaque(..)"),
    }
  }
}
