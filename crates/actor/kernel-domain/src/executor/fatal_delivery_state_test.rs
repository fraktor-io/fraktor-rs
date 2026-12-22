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

//! Unit tests for [`FatalDeliveryState`](super::FatalDeliveryState).

use crate::executor::FatalDeliveryState;

#[test]
fn full_fatal_delivery_cycle_transitions_once_per_step() {
  let (s1, ok1) = FatalDeliveryState::Idle.record_escape();
  assert!(ok1 && s1 == FatalDeliveryState::Escaped);

  let (s2, ok2) = s1.begin_handling();
  assert!(ok2 && s2 == FatalDeliveryState::Handling);

  let (s3, ok3) = s2.request_shutdown();
  assert!(ok3 && s3 == FatalDeliveryState::ShutdownRequested && s3.is_shutdown_requested());

  let (s4, ok4) = s3.begin_shutdown();
  assert!(ok4 && s4 == FatalDeliveryState::Handling && !s4.is_shutdown_requested());

  let (s5, ok5) = s4.finish();
  assert!(ok5 && s5 == FatalDeliveryState::Idle);
}

#[test]
fn only_first_escape_is_captured_and_double_handling_is_rejected() {
  for state in [FatalDeliveryState::Escaped, FatalDeliveryState::Handling, FatalDeliveryState::ShutdownRequested] {
    let (next, captured) = state.record_escape();
    assert!(!captured && next == state);
  }

  for state in [FatalDeliveryState::Idle, FatalDeliveryState::Handling, FatalDeliveryState::ShutdownRequested] {
    let (next, started) = state.begin_handling();
    assert!(!started && next == state);
  }
}
