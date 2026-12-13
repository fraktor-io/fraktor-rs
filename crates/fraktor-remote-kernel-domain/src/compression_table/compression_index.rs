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

//! Index checks of decompression tables (`DecompressionTable.get`, `CompressionTable.scala`).

/// Validates compressed indices against a table of known size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompressionIndex;

impl CompressionIndex {
  /// The position of `index` in a table of `len` entries; `None` for an unknown index
  /// (`UnknownCompressedIdException`).
  #[must_use]
  pub const fn lookup(index: u16, len: usize) -> Option<usize> {
    if (index as usize) < len {
      Some(index as usize)
    } else {
      None
    }
  }

  /// Whether `ids` (the table's id of each entry, in insertion order) are `0..len` without gaps,
  /// as `CompressionTable.invert` requires.
  #[must_use]
  pub fn is_gapless(ids: &[u32]) -> bool {
    let mut index = 0;
    while index < ids.len() {
      if ids[index] as usize != index {
        return false;
      }
      index += 1;
    }
    true
  }
}
