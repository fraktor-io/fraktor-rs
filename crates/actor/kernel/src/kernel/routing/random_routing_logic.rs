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

use portable_atomic::{AtomicU64, Ordering};

use crate::kernel::message::Message;
use crate::kernel::routing::{Routee, RoutingLogic};

const SPLITMIX_INCREMENT: u64 = 0x9E37_79B9_7F4A_7C15;
const INITIAL_SEED_BASE: u64 = 0x243F_6A88_85A3_08D3;

static NEXT_SEED: AtomicU64 = AtomicU64::new(INITIAL_SEED_BASE);

/// Routing logic that selects a routee pseudo-randomly using a lock-free
/// SplitMix64 generator.
///
/// Mirrors `org.apache.pekko.routing.RandomRoutingLogic`. Uses an atomic
/// 64-bit state so it works uniformly in both `std` and `no_std` environments.
#[derive(Debug)]
pub struct RandomRoutingLogic {
  state: AtomicU64,
}

impl RandomRoutingLogic {
  /// Creates a new `RandomRoutingLogic` with a distinct seed derived from an
  /// atomic instance counter.
  pub fn new() -> Self {
    let seed = NEXT_SEED.fetch_add(SPLITMIX_INCREMENT, Ordering::Relaxed);
    Self::with_seed(seed)
  }

  /// Creates a new `RandomRoutingLogic` initialized with an explicit `seed`.
  pub const fn with_seed(seed: u64) -> Self {
    Self { state: AtomicU64::new(seed) }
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
      Some((self.next_u64() % (routee_count as u64)) as usize)
    }
  }

  fn next_u64(&self) -> u64 {
    let mut z = self.state.fetch_add(SPLITMIX_INCREMENT, Ordering::Relaxed).wrapping_add(SPLITMIX_INCREMENT);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }
}

impl Default for RandomRoutingLogic {
  fn default() -> Self {
    Self::new()
  }
}

impl RoutingLogic for RandomRoutingLogic {
  fn select(&self, _message: &Message, routees: &[Routee]) -> Routee {
    match self.select_index(routees.len()) {
      | Some(index) => routees[index].clone(),
      | None => Routee::NoRoutee,
    }
  }
}
