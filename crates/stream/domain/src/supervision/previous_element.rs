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

//! The element that `dropRepeated` compares the next one with
//! (`stream/src/main/scala/org/apache/pekko/stream/impl/fusing/DropRepeated.scala:41-70`).

/// The previous element that `dropRepeated` has compared, whether it was emitted or dropped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreviousElement<T> {
  element: Option<T>,
}

impl<T> PreviousElement<T> {
  /// Starts without a previous element (`DropRepeated.scala:41`).
  #[must_use]
  pub const fn new() -> Self {
    Self { element: None }
  }

  /// Returns the element to compare the next one with.
  #[must_use]
  pub const fn get(&self) -> Option<&T> {
    match &self.element {
      | Some(element) => Some(element),
      | None => None,
    }
  }

  /// Stores `element` after a comparison that did not fail, and returns whether it is emitted
  /// (`DropRepeated.scala:47-52`).
  ///
  /// `repeated` is the answer of the predicate. It does not count without a previous element,
  /// because nothing was compared (`DropRepeated.scala:65-67`).
  pub fn replace(&mut self, element: T, repeated: bool) -> bool {
    let emitted = self.element.is_none() || !repeated;
    self.element = Some(element);
    emitted
  }

  /// Forgets the previous element after `Supervision.Restart` (`DropRepeated.scala:60-62`).
  pub fn forget(&mut self) {
    self.element = None;
  }
}

impl<T> Default for PreviousElement<T> {
  fn default() -> Self {
    Self::new()
  }
}
