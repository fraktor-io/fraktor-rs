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

//! The element that `dropRepeated` compares the next one with (`DropRepeated.scala:41-70`).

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
