// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::vec::Vec;

/// The extensions an actor system prepares while it starts: each extension
/// at most once, with its first preparation, in the order they were selected.
///
/// `K` identifies an extension and `S` is how it is prepared; this order only
/// compares the identities and keeps the preparations as they were given.
#[derive(Clone)]
pub struct PreparationOrder<K, S> {
  steps: Vec<(K, S)>,
}

impl<K: Copy + PartialEq, S: Copy> PreparationOrder<K, S> {
  /// Creates an order that prepares the extension `extension_id` with `step`.
  #[must_use]
  pub fn new(extension_id: K, step: S) -> Self {
    let mut order = Self { steps: Vec::new() };
    order.steps.push((extension_id, step));
    order
  }

  /// Returns the preparations of `self` followed by those of `later`, without
  /// a preparation of `later` for an extension that is already prepared.
  #[must_use]
  pub fn then(mut self, later: &Self) -> Self {
    let mut index = 0;
    while index < later.steps.len() {
      let (extension_id, step) = later.steps[index];
      if !self.prepares(extension_id) {
        self.steps.push((extension_id, step));
      }
      index += 1;
    }
    self
  }

  /// Puts these preparations ahead of the `selected` ones, if there are any.
  #[must_use]
  pub fn prepend_to(self, selected: Option<&Self>) -> Self {
    match selected {
      | Some(selected) => self.then(selected),
      | None => self,
    }
  }

  /// Reports whether this order prepares the extension `extension_id`.
  #[must_use]
  pub fn prepares(&self, extension_id: K) -> bool {
    let mut index = 0;
    while index < self.steps.len() {
      if self.steps[index].0 == extension_id {
        return true;
      }
      index += 1;
    }
    false
  }

  /// Returns the preparations in the order they run.
  #[must_use]
  pub fn steps(&self) -> &[(K, S)] {
    &self.steps
  }
}
