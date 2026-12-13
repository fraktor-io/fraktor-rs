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

//! The cyclic version of a compression table (`InboundCompressions.scala:363-366`).

/// A table version in `0..=127`; the wire byte `-1` (`DisabledVersion`) means no compression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableVersion {
  value: u8,
}

impl TableVersion {
  /// Version `0`, the empty table every peer starts with.
  pub const FIRST: Self = Self { value: 0 };
  /// The highest version before wrapping to `0`.
  pub const MAX: u8 = 127;
  /// The wire byte of `DisabledVersion` (`-1`).
  pub const DISABLED_BYTE: u8 = 255;

  /// The version `value`, if it is in `0..=127`.
  #[must_use]
  pub const fn new(value: u8) -> Option<Self> {
    if value <= Self::MAX {
      Some(Self { value })
    } else {
      None
    }
  }

  /// The version of a header byte; `None` for `DisabledVersion` and for bytes outside the cycle.
  #[must_use]
  pub const fn from_wire(byte: u8) -> Option<Self> {
    Self::new(byte)
  }

  /// The following version: `127` wraps to `0` (`incrementTableVersion`).
  #[must_use]
  pub const fn next(self) -> Self {
    if self.value == Self::MAX {
      Self::FIRST
    } else {
      Self { value: self.value + 1 }
    }
  }

  /// The version number.
  #[must_use]
  pub const fn value(self) -> u8 {
    self.value
  }
}
