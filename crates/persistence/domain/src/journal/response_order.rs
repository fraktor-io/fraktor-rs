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

//! The order of the responses of a journal (`AsyncWriteJournal.scala:576-600`).

/// Counts the responses that were delivered. They are numbered from 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResponseOrder {
  delivered: u64,
}

impl ResponseOrder {
  /// Constructs the order of a journal that has delivered nothing.
  #[must_use]
  pub const fn new() -> Self {
    Self { delivered: 0 }
  }

  /// Returns the number of the only response that may be delivered now, or `None` after
  /// `u64::MAX` responses.
  #[must_use]
  pub const fn awaited(self) -> Option<u64> {
    self.delivered.checked_add(1)
  }

  /// Delivers the response `number`. Returns `None` when it has to wait for an earlier one.
  #[must_use]
  pub const fn deliver(self, number: u64) -> Option<Self> {
    match self.awaited() {
      | Some(awaited) if awaited == number => Some(Self { delivered: number }),
      | _ => None,
    }
  }
}

impl Default for ResponseOrder {
  fn default() -> Self {
    Self::new()
  }
}
