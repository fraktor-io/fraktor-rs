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

//! Journal sequence number of a persistent event (`sequenceNr` in Pekko persistence).

/// Sequence number that a journal assigns to an event of one persistence id.
///
/// `SequenceNr::ZERO` stands for "no event persisted yet"; the first persisted event
/// receives `1`, and every later event receives the successor of its predecessor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SequenceNr {
  raw: u64,
}

impl SequenceNr {
  /// Sequence number before any event has been persisted.
  pub const ZERO: Self = Self { raw: 0 };

  /// Constructs a sequence number from its raw value.
  #[must_use]
  pub const fn new(raw: u64) -> Self {
    Self { raw }
  }

  /// Returns the raw value.
  #[must_use]
  pub const fn value(self) -> u64 {
    self.raw
  }

  /// Returns the strictly greater successor, or `None` when the value is `u64::MAX`.
  #[must_use]
  pub const fn next(self) -> Option<Self> {
    match self.raw.checked_add(1) {
      | Some(raw) => Some(Self { raw }),
      | None => None,
    }
  }
}
