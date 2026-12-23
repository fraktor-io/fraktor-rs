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

//! The identifier of a remote instrument.

/// Identifies an instrument on both sides of the wire. Pekko reserves `1` to `7` for itself
/// (`RemoteInstrument.scala:49-65`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct InstrumentId(u8);

impl InstrumentId {
  /// The largest identifier the key of a metadata entry holds.
  pub const MAX: u8 = 31;

  /// The identifier `value`; `None` above [`Self::MAX`].
  #[must_use]
  pub const fn new(value: u8) -> Option<Self> {
    if value <= Self::MAX {
      Some(Self(value))
    } else {
      None
    }
  }

  /// The number.
  #[must_use]
  pub const fn value(self) -> u8 {
    self.0
  }
}
