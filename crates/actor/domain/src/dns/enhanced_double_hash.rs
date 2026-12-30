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

//! The numbers of an enhanced double hash.

#[cfg(test)]
#[path = "enhanced_double_hash_test.rs"]
mod tests;

/// The state of a generator of ids that hashes its own counter.
///
/// Mirrors the fields of `IdGenerator.EnhancedDoubleHashGenerator`. They are Java `long`s, whose sums wrap
/// around.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EnhancedDoubleHash {
  index: i64,
  increment: i64,
  count: i64,
}

impl EnhancedDoubleHash {
  /// Starts with the two seeds.
  #[must_use]
  pub const fn new(index: i64, increment: i64) -> Self {
    Self { index, increment, count: 1 }
  }

  /// Returns the current id, the low 16 bits of the index.
  #[must_use]
  pub const fn id(self) -> i16 {
    self.index as i16
  }

  /// Returns the state after the current id was drawn.
  ///
  /// The index moves by the old increment, and the increment by the old count.
  #[must_use]
  pub const fn next(self) -> Self {
    Self {
      index: self.index.wrapping_sub(self.increment),
      increment: self.increment.wrapping_sub(self.count),
      count: self.count.wrapping_add(1),
    }
  }
}
