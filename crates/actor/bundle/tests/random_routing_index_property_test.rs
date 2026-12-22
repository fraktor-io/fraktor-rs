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

//! The index that `RandomRoutingLogic::select_index` draws, which the classic
//! random routing logic and the typed `RandomLogic` both select with (#2626),
//! checked on seeded generators.

use std::collections::BTreeSet;

use fraktor_actor_kernel::kernel::routing::RandomRoutingLogic;

const SEEDS: [u64; 4] = [0, 1, 0x243F_6A88_85A3_08D3, u64::MAX];

#[test]
fn select_index_stays_below_the_routee_count_for_seeded_inputs() {
  for seed in SEEDS {
    let logic = RandomRoutingLogic::with_seed(seed);
    assert_eq!(logic.select_index(0), None, "seed {seed:#x}: no routee, no index");
    for routee_count in 1..=64 {
      for _ in 0..16 {
        let index = logic.select_index(routee_count).expect("a routee is selected");
        assert!(index < routee_count, "seed {seed:#x}: index {index} of {routee_count} routees");
      }
    }
  }
}

#[test]
fn select_index_reaches_every_routee_for_seeded_inputs() {
  for seed in SEEDS {
    let logic = RandomRoutingLogic::with_seed(seed);
    let reached: BTreeSet<usize> = (0..200).filter_map(|_| logic.select_index(4)).collect();
    assert_eq!(reached, (0..4).collect(), "seed {seed:#x}");
  }
}
