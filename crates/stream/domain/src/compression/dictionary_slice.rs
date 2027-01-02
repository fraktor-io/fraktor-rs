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

//! The slice of a zstd dictionary
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/ZstdDictionaryImpl.scala:32-36`,
//! `io_compression.qnt` `dictionarySliceValid`).

/// The bounds check of a dictionary slice.
pub struct DictionarySlice;

impl DictionarySlice {
  /// Returns `true` when `length` bytes from `offset` lie inside a dictionary of `size` bytes.
  #[must_use]
  pub const fn is_within(offset: i32, length: i32, size: i32) -> bool {
    offset >= 0 && length >= 0 && size >= 0 && (offset as i64) <= (size as i64) - (length as i64)
  }
}
