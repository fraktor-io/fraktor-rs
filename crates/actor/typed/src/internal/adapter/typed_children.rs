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

//! The children of a typed actor that run typed behaviors.

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;

/// The size below which a registration never sweeps the stopped children.
const SWEEP_MIN: usize = 32;

/// The children an actor started from typed behaviors, which its strategy
/// stops on failure.
///
/// Pekko tells a typed child by the class of its actor
/// (`ActorAdapter.scala:244-265`), so the answer costs nothing to keep. The
/// kernel exposes no class, so the actor remembers its typed children. A
/// child that stops leaves the list at the next sweep, which a registration
/// runs once the list has grown to twice its size after the last sweep, so
/// that a registration costs amortized constant time.
pub(crate) struct TypedChildren {
  refs: Vec<ClassicActorRef>,
  sweep_at: usize,
}

impl TypedChildren {
  /// The typed children of an actor that has started none.
  pub(crate) const fn new() -> Self {
    Self { refs: Vec::new(), sweep_at: SWEEP_MIN }
  }

  /// Returns whether `child` was started from a typed behavior.
  pub(crate) fn contains(&self, child: &ClassicActorRef) -> bool {
    self.refs.contains(child)
  }

  /// Remembers `child`, and gives back the stopped children a due sweep
  /// took out, for the caller to drop after it releases its lock.
  pub(crate) fn remember(&mut self, child: ClassicActorRef) -> Vec<ClassicActorRef> {
    self.refs.push(child);
    if self.refs.len() < self.sweep_at {
      return Vec::new();
    }
    let mut stopped = Vec::new();
    let mut index = 0;
    while index < self.refs.len() {
      if self.refs[index].is_terminated() {
        stopped.push(self.refs.swap_remove(index));
      } else {
        index += 1;
      }
    }
    self.sweep_at = self.refs.len().saturating_mul(2).max(SWEEP_MIN);
    stopped
  }
}
