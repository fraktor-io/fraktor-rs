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

//! The random routing logic of typed routers.

use alloc::vec::Vec;

use fraktor_actor_kernel::kernel::routing::RandomRoutingLogic;

use crate::{actor_ref::ActorRef, internal::routing::RoutingLogic};

/// Selects a routee uniformly at random.
///
/// Mirrors `RoutingLogics.RandomLogic` (`RoutingLogic.scala:87-99`). It
/// draws the index with the classic [`RandomRoutingLogic`].
pub struct RandomLogic<T> {
  current_routees: Vec<ActorRef<T>>,
  random: RandomRoutingLogic,
}

impl<T> RandomLogic<T> {
  /// Creates the logic with no routees.
  #[must_use]
  pub fn new() -> Self {
    Self { current_routees: Vec::new(), random: RandomRoutingLogic::new() }
  }
}

impl<T> Default for RandomLogic<T> {
  fn default() -> Self {
    Self::new()
  }
}

impl<T: Send> RoutingLogic<T> for RandomLogic<T> {
  fn select_routee(&mut self, _message: &T) -> ActorRef<T> {
    let index = self.random.select_index(self.current_routees.len()).expect("bound must be positive");
    self.current_routees[index].clone()
  }

  fn routees_updated(&mut self, new_routees: Vec<ActorRef<T>>) {
    self.current_routees = new_routees;
  }
}
