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

use super::{TickSourceCancel, TickSourceStart, TickSourceState};

#[test]
fn a_running_source_is_cancelled_once() {
  let (running, start) = TickSourceState::new().start();
  assert_eq!(start, TickSourceStart::Run);
  assert!(!running.is_cancelled());
  let (cancelled, first) = running.cancel();
  assert_eq!(first, TickSourceCancel::AcceptedWhileRunning);
  assert!(first.is_accepted() && cancelled.is_cancelled());
  let (unchanged, second) = cancelled.cancel();
  assert_eq!(second, TickSourceCancel::Refused);
  assert!(!second.is_accepted());
  assert_eq!(unchanged, cancelled);
}

#[test]
fn a_cancellation_before_the_start_completes_the_source_at_the_start() {
  let (cancelled, answer) = TickSourceState::default().cancel();
  assert_eq!(answer, TickSourceCancel::AcceptedBeforeStart);
  assert!(answer.is_accepted());
  let (_, start) = cancelled.start();
  assert_eq!(start, TickSourceStart::Complete);
}

#[test]
fn a_tick_needs_a_demand_and_a_source_that_is_not_cancelled() {
  let (running, _) = TickSourceState::new().start();
  let (cancelled, _) = running.cancel();
  assert_eq!([running, cancelled].map(|state| state.delivers_tick(true)), [true, false]);
  assert_eq!([running, cancelled].map(|state| state.delivers_tick(false)), [false, false]);
}
