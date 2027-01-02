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

//! The index that `zipWithIndex` gives to the next element.

#[cfg(test)]
#[path = "element_index_test.rs"]
mod tests;

/// The index that `zipWithIndex` gives to the next element (`private var index = 0L`,
/// `stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ZipWithIndex.scala:37`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ElementIndex {
  index: i64,
}

impl ElementIndex {
  /// Starts at zero.
  #[must_use]
  pub const fn new() -> Self {
    Self { index: 0 }
  }

  /// Returns the index of the next element and moves on. Behind `i64::MAX` comes `i64::MIN`, as `index += 1`
  /// does for a `Long` (`ZipWithIndex.scala:39-40`).
  pub const fn advance(&mut self) -> i64 {
    let index = self.index;
    self.index = index.wrapping_add(1);
    index
  }
}

impl Default for ElementIndex {
  fn default() -> Self {
    Self::new()
  }
}
