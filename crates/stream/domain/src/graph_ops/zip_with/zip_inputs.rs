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

//! The elements and the demand that `ZipWith` waits for (`ZipWithApply.scala.template:48-104`).

/// Counts the inputs with a waiting element and remembers the demand and the end of an input.
///
/// Pekko keeps the first two in one number, `pending`: the number of inputs for each demand, less one for
/// each waiting element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ZipInputs {
  ports: u8,
  waiting: u8,
  demanded: bool,
  will_shut_down: bool,
}

impl ZipInputs {
  /// Creates the state of a stage with `ports` inputs (`ZipWithApply.scala.template:48-50`).
  #[must_use]
  pub const fn new(ports: u8) -> Self {
    Self { ports, waiting: 0, demanded: false, will_shut_down: false }
  }

  /// Records that one more input has an element (`ZipWithApply.scala.template:87`).
  #[must_use]
  pub const fn on_push(self) -> Self {
    let waiting = if self.waiting < self.ports { self.waiting + 1 } else { self.ports };
    Self { ports: self.ports, waiting, demanded: self.demanded, will_shut_down: self.will_shut_down }
  }

  /// Records the demand of the output (`ZipWithApply.scala.template:101`).
  #[must_use]
  pub const fn on_pull(self) -> Self {
    Self { ports: self.ports, waiting: self.waiting, demanded: true, will_shut_down: self.will_shut_down }
  }

  /// Returns whether the function gets the waiting elements now (`ZipWithApply.scala.template:88,102`).
  #[must_use]
  pub const fn is_ready(self) -> bool {
    self.demanded && self.waiting == self.ports
  }

  /// Records that an input completed; `None` means that the stage completes, because the input has no
  /// element left (`ZipWithApply.scala.template:91-94`).
  #[must_use]
  pub const fn on_upstream_finish(self, element_waits: bool) -> Option<Self> {
    if element_waits {
      Some(Self { ports: self.ports, waiting: self.waiting, demanded: self.demanded, will_shut_down: true })
    } else {
      None
    }
  }

  /// Records that the result went out; `None` means that the stage completes, and otherwise it pulls every
  /// input (`ZipWithApply.scala.template:71-75`).
  #[must_use]
  pub const fn on_emitted(self) -> Option<Self> {
    self.after_elements(false)
  }

  /// Records that the function failed and the decider goes on: the elements are gone and the demand stays.
  /// `None` means that the stage completes, and otherwise it pulls every input
  /// (`ZipWithApply.scala.template:61-67`).
  #[must_use]
  pub const fn on_dropped(self) -> Option<Self> {
    self.after_elements(self.demanded)
  }

  const fn after_elements(self, demanded: bool) -> Option<Self> {
    if self.will_shut_down {
      None
    } else {
      Some(Self { ports: self.ports, waiting: 0, demanded, will_shut_down: false })
    }
  }
}
