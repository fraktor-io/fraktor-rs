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

//! Routing logic that picks a routee uniformly at random.

use crate::kernel::draw_count::DrawCount;
use crate::kernel::message::Message;
use crate::kernel::routing::selection::SelectedRoutee;
use crate::kernel::routing::{Routee, RoutingLogic};

const INITIAL_SEED_BASE: u64 = 0x243F_6A88_85A3_08D3;

static SEEDED: DrawCount = DrawCount::new();

/// Routing logic that selects a routee pseudo-randomly using a lock-free
/// SplitMix64 generator.
///
/// Mirrors `org.apache.pekko.routing.RandomRoutingLogic`. Contexts
/// share only the number of draws, so it works alike in `std` and `no_std`
/// environments.
#[derive(Debug)]
pub struct RandomRoutingLogic {
  seed: u64,
  drawn: DrawCount,
}

impl RandomRoutingLogic {
  /// Creates a new `RandomRoutingLogic` with a distinct seed derived from an
  /// atomic instance counter.
  pub fn new() -> Self {
    Self::with_seed(SEEDED.next_state(INITIAL_SEED_BASE))
  }

  /// Creates a new `RandomRoutingLogic` initialized with an explicit `seed`.
  pub const fn with_seed(seed: u64) -> Self {
    Self { seed, drawn: DrawCount::new() }
  }

  /// Selects the index of one of `routee_count` routees uniformly at random,
  /// or `None` when there are no routees.
  ///
  /// The typed `RandomLogic` selects with it as well, as Pekko's classic and
  /// typed random logics both draw `ThreadLocalRandom.nextInt(routees.length)`.
  pub fn select_index(&self, routee_count: usize) -> Option<usize> {
    if routee_count == 0 {
      None
    } else {
      Some((self.drawn.next_u64(self.seed) % (routee_count as u64)) as usize)
    }
  }
}

impl Default for RandomRoutingLogic {
  fn default() -> Self {
    Self::new()
  }
}

impl RoutingLogic for RandomRoutingLogic {
  fn select<'a>(&self, _message: &Message, routees: &'a [Routee]) -> SelectedRoutee<'a> {
    match self.select_index(routees.len()) {
      | Some(index) => SelectedRoutee::One(&routees[index]),
      | None => SelectedRoutee::None,
    }
  }
}
