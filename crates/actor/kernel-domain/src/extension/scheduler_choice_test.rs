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

use super::SchedulerChoice;

/// Numbers on each side of each boundary of the format, both signs.
fn samples() -> Vec<f64> {
  let positive = [
    0.0,
    f64::from_bits(1),
    f64::from_bits(f64::MIN_POSITIVE.to_bits() - 1),
    f64::MIN_POSITIVE,
    1.0,
    1.0_f64.next_up(),
    1.0 / 0.033,
    100.0,
    f64::MAX,
    f64::INFINITY,
    f64::NAN,
    f64::from_bits(f64::INFINITY.to_bits() + 1),
  ];
  positive.into_iter().flat_map(|number| [number, -number]).collect()
}

#[test]
fn the_extension_starts_a_scheduler_only_when_the_one_of_the_system_is_slower() {
  for max_frequency in samples() {
    for needed in samples() {
      let expected = if max_frequency < needed { SchedulerChoice::Dedicated } else { SchedulerChoice::System };
      let chosen = SchedulerChoice::decide(max_frequency.to_bits(), needed.to_bits());
      assert_eq!(chosen, expected, "{max_frequency:e} for {needed:e}");
    }
  }
}
