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

use crate::actor_system::{SchedulerThreadDecision, SchedulerThreadInput};

/// Every input, each with the number whose bits are its flags.
fn inputs() -> impl Iterator<Item = (u8, SchedulerThreadInput)> {
  (0..32).map(|bits: u8| {
    let input = SchedulerThreadInput {
      platform_has_threads: bits & 1 != 0,
      caller_keeps_time: bits & 2 != 0,
      has_signals: bits & 4 != 0,
      has_custom_clock: bits & 8 != 0,
      platform_has_clock: bits & 16 != 0,
    };
    (bits, input)
  })
}

fn starts(input: SchedulerThreadInput) -> bool {
  SchedulerThreadDecision::decide(input) == SchedulerThreadDecision::Start
}

#[test]
fn the_time_of_the_caller_outranks_the_signals_and_the_clock_of_the_application() {
  for (bits, input) in inputs().filter(|(_, input)| input.caller_keeps_time) {
    assert!(!starts(input), "{bits:#07b}");
  }
}

#[test]
fn a_platform_without_threads_starts_none() {
  for (bits, input) in inputs().filter(|(_, input)| !input.platform_has_threads) {
    assert!(!starts(input), "{bits:#07b}");
  }
}

#[test]
fn five_inputs_start_a_thread() {
  let started: Vec<_> = inputs().filter(|(_, input)| starts(*input)).map(|(bits, _)| bits).collect();
  // Signals do with every clock. Without them only the clock of the platform does.
  assert_eq!(started, [0b0_0101, 0b0_1101, 0b1_0001, 0b1_0101, 0b1_1101]);
}
