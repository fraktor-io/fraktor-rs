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

//! The round robin routing logic of typed routers.

use alloc::vec::Vec;

use fraktor_actor_typed_domain::routing::RoundRobinCursor;

use crate::{actor_ref::ActorRef, internal::routing::RoutingLogic};

/// Selects the routees in turn, in the order of their paths.
///
/// Mirrors `RoutingLogics.RoundRobinLogic` (`RoutingLogic.scala:52-85`).
/// The routees are sorted by their path without the address and then by the
/// address, so that the turn continues where it was when the set changes;
/// [`RoundRobinCursor`] keeps the position.
pub struct RoundRobinLogic<T> {
  current_routees: Vec<ActorRef<T>>,
  cursor: RoundRobinCursor,
}

impl<T> RoundRobinLogic<T> {
  /// Creates the logic with no routees.
  #[must_use]
  pub const fn new() -> Self {
    Self { current_routees: Vec::new(), cursor: RoundRobinCursor::new() }
  }
}

impl<T> Default for RoundRobinLogic<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T: Send> RoutingLogic<T> for RoundRobinLogic<T> {
  fn select_routee(&mut self, _message: &T) -> ActorRef<T> {
    let index = self.cursor.select(self.current_routees.len());
    self.current_routees[index].clone()
  }

  fn routees_updated(&mut self, mut new_routees: Vec<ActorRef<T>>) {
    new_routees.sort_by(|left, right| {
      let left_path = left.path();
      let right_path = right.path();
      left_path
        .to_string_without_address()
        .cmp(&right_path.to_string_without_address())
        .then_with(|| left_path.root().address().cmp(right_path.root().address()))
    });
    self.cursor.routees_updated(&self.current_routees, &new_routees);
    self.current_routees = new_routees;
  }
}
