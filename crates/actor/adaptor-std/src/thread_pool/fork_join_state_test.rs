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

use super::ForkJoinState;

#[test]
fn each_submission_of_a_burst_signals_a_sleeping_worker_of_its_own() {
  let mut state = ForkJoinState::new(4);
  (0..4).for_each(|slot| state.fall_asleep(slot));

  let signals: Vec<_> = (0..5).map(|_| state.enqueue(None, Box::new(|| {}))).collect();

  assert_eq!(signals, [true, true, true, true, false]);
}

#[test]
fn a_left_over_signal_under_way_serves_the_next_submission() {
  let mut state = ForkJoinState::new(3);
  (0..3).for_each(|slot| state.fall_asleep(slot));
  assert!(state.enqueue(None, Box::new(|| {})));
  state.wake_up();
  assert!(state.enqueue(Some(0), Box::new(|| {})));
  assert!(state.claim(0).is_some());
  assert!(state.claim(0).is_some());

  assert!(!state.enqueue(None, Box::new(|| {})));
}
