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

//! How a zstd dictionary is loaded (`ZstdCompressor.scala:73-91`, `ZstdDecompressor.scala:52-62`,
//! `io_compression.qnt` `dictionaryShape`).

/// The combination of optional parts a zstd dictionary carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DictionaryShape {
  /// The whole dictionary without a level.
  Whole,
  /// The whole dictionary digested at its own level.
  WholeWithLevel,
  /// A slice digested at its own level.
  SliceWithLevel,
  /// A slice without a level.
  Slice,
  /// Only one of offset and length is set (`offset and length must be set together`).
  Unpaired,
}

impl DictionaryShape {
  /// Classifies a dictionary by which of level, offset and length it has.
  #[must_use]
  pub const fn classify(has_level: bool, has_offset: bool, has_length: bool) -> Self {
    if has_offset != has_length {
      Self::Unpaired
    } else if has_offset {
      if has_level {
        Self::SliceWithLevel
      } else {
        Self::Slice
      }
    } else if has_level {
      Self::WholeWithLevel
    } else {
      Self::Whole
    }
  }
}
