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

use alloc::vec::Vec;

/// Who gets an answer once the start of an entity is stored, each of them once (`Shard.scala:220-228`, `:235`).
#[derive(Clone, Debug)]
pub struct AckTargets<A> {
  targets: Vec<A>,
}

impl<A> AckTargets<A> {
  /// Nobody waits for an answer.
  pub const fn new() -> Self {
    Self { targets: Vec::new() }
  }

  /// Creates the targets from the one that asked for the start, if somebody did.
  pub fn of(target: Option<A>) -> Self {
    let mut targets = Vec::new();
    if let Some(target) = target {
      targets.push(target);
    }
    Self { targets }
  }

  /// The targets, in the order in which they asked.
  pub fn as_slice(&self) -> &[A] {
    &self.targets
  }
}

impl<A: PartialEq> AckTargets<A> {
  /// The targets of both, each of them once (`Shard.scala:238-245`).
  pub(super) fn union(mut self, other: Self) -> Self {
    for target in other.targets {
      if !self.targets.contains(&target) {
        self.targets.push(target);
      }
    }
    self
  }
}

impl<A> Default for AckTargets<A> {
  fn default() -> Self {
    Self::new()
  }
}
