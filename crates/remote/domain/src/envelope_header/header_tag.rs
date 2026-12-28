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

//! Sender, recipient, and manifest tags (`EnvelopeBufferPool.scala:96-97,451-467,486-509`).

/// The tag arithmetic of `TagTypeMask = 0xFF000000` and `TagValueMask = 0x0000FFFF`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeaderTag;

impl HeaderTag {
  /// `TagTypeMask`.
  pub const TYPE_MASK: u32 = 0xFF00_0000;

  /// The tag of compression-table entry `index` (`idx | TagTypeMask`).
  #[must_use]
  pub fn compressed(index: u16) -> u32 {
    Self::TYPE_MASK + index as u32
  }

  /// Whether `tag` refers to a compression-table entry (`(tag & TagTypeMask) != 0`).
  #[must_use]
  pub const fn is_compressed(tag: u32) -> bool {
    tag >= 16_777_216
  }

  /// The table index of a compressed tag (`tag & TagValueMask`).
  #[must_use]
  pub fn compressed_index(tag: u32) -> u16 {
    (tag % 65_536) as u16
  }
}
