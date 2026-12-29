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

use core::sync::atomic::Ordering;

use super::CriticalU64;

const STEPS: usize = 256;
const SEEDS: [u64; 4] = [0x2535, 0xA11CE, 0xC0FFEE, 0x5EED];

const fn next_random(state: &mut u64) -> u64 {
  *state ^= *state << 13;
  *state ^= *state >> 7;
  *state ^= *state << 17;
  *state
}

#[test]
fn every_call_answers_as_a_64_bit_atomic() {
  for seed in SEEDS {
    let mut random = seed;
    let mut expected = next_random(&mut random);
    let value = CriticalU64::new(expected);
    for step in 0..STEPS {
      let operand = next_random(&mut random);
      let before = expected;
      let (answer, required) = match operand % 4 {
        | 0 => {
          expected = before.wrapping_add(operand);
          (Ok(value.fetch_add(operand, Ordering::Relaxed)), Ok(before))
        },
        | 1 => {
          let sum = before.checked_add(operand);
          expected = sum.unwrap_or(before);
          let add = |found: u64| found.checked_add(operand);
          (value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, add), sum.map(|_| before).ok_or(before))
        },
        | 2 => {
          expected = operand;
          value.store(operand, Ordering::Relaxed);
          (Ok(before), Ok(before))
        },
        | _ => (Ok(value.load(Ordering::Relaxed)), Ok(before)),
      };
      assert_eq!((answer, value.load(Ordering::Relaxed)), (required, expected), "seed {seed:#x}, step {step}");
    }
    assert_eq!(format!("{value:?}"), format!("{expected}"));
  }
}
