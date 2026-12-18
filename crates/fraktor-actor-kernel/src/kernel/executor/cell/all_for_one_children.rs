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

use alloc::{string::String, vec::Vec};

use super::supervision_sends::SupervisionSends;

use crate::kernel::{
  actor::actor_ref::ActorRef,
  dispatch::{RestartCause, SystemMessage},
};

#[cfg(test)]
#[path = "all_for_one_children_test.rs"]
mod tests;

/// The children an all-for-one decision covers, in the order the decision
/// asks for their restart permission, restarts them and stops them: by name,
/// as Pekko's `ChildrenContainer` enumerates them (#333).
use core::slice;
pub(in super::super) struct AllForOneChildren {
  children: Vec<ActorRef>,
}

impl AllForOneChildren {
  /// Orders the `(name, child)` rows of a parent's table by name.
  pub(in super::super) fn by_name(mut rows: Vec<(String, ActorRef)>) -> Self {
    rows.sort_by(|left, right| left.0.cmp(&right.0));
    Self { children: rows.into_iter().map(|(_, child)| child).collect() }
  }

  /// The children, in name order.
  pub(in super::super) fn iter(&self) -> slice::Iter<'_, ActorRef> {
    self.children.iter()
  }

  /// What a granted restart sends, in the order it sends it: child by
  /// child, a `Suspend` to every child but `failed`, then a `Recreate`
  /// carrying `cause` (Pekko's `AllForOneStrategy.processFailure`).
  pub(in super::super) fn restart_sends(&self, failed: &ActorRef, cause: &RestartCause) -> SupervisionSends {
    let mut sends = Vec::with_capacity(self.children.len() * 2);
    for child in &self.children {
      if child != failed {
        sends.push((child.clone(), SystemMessage::Suspend));
      }
      sends.push((child.clone(), SystemMessage::Recreate { cause: cause.clone() }));
    }
    SupervisionSends::in_order(sends)
  }
}
