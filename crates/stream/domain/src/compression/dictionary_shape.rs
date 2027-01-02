// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How a zstd dictionary is loaded
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdCompressor.scala:73-91`,
//! `stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdDecompressor.scala:52-62`,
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
