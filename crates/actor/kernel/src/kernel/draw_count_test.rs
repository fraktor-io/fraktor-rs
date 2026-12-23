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

use portable_atomic::{AtomicUsize, Ordering};

use super::{draw, DrawCount, INCREMENT};

/// The first numbers of SplitMix64 for the seed 0, from the reference
/// implementation.
const FROM_ZERO: [u64; 3] = [0xE220_A839_7B1D_CDAF, 0x6E78_9E6A_A1B9_65F4, 0x06C4_5D18_8009_454F];

#[test]
fn the_draws_are_those_of_split_mix_64() {
  let drawn = DrawCount::new();
  assert_eq!([(); 3].map(|()| drawn.next_u64(0)), FROM_ZERO);
}

#[test]
fn a_shared_count_draws_what_one_state_draws() {
  for seed in [0, 1, 0x243F_6A88_85A3_08D3, u64::MAX] {
    let (drawn, mut state) = (DrawCount::new(), seed);
    for number in 0..100 {
      assert_eq!(drawn.next_u64(seed), draw(&mut state), "seed {seed:#x}, draw {number}");
    }
    drawn.restart();
    assert_eq!(drawn.next_u64(seed), draw(&mut { seed }), "seed {seed:#x}, started over");
  }
}

#[test]
fn the_count_goes_past_its_width_without_a_panic() {
  let drawn = DrawCount(AtomicUsize::new(usize::MAX));
  let states: Vec<u64> = (0..2).map(|_| drawn.next_state(5)).collect();
  assert_eq!(states, [5_u64.wrapping_add((usize::MAX as u64).wrapping_mul(INCREMENT)), 5]);
  assert_eq!(drawn.0.load(Ordering::Relaxed), 1);
}
