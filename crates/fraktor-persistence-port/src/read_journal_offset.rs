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

/// Offset cursor passed to and returned by [`crate::ReadJournalPort`] queries.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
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
