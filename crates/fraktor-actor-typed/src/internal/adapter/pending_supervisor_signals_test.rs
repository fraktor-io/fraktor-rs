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

use alloc::vec;

use super::PendingSupervisorSignals;
use crate::internal::supervision::SupervisorSignal;

const FIRST: SupervisorSignal = SupervisorSignal::ScheduledRestart { owner_id: 1 };
const SECOND: SupervisorSignal = SupervisorSignal::ResetRestartCount { current: 2, owner_id: 1 };

#[test]
fn take_returns_nothing_when_no_signal_waits() {
  let pending = PendingSupervisorSignals::new();
  assert!(pending.take().is_empty());
}

#[test]
fn take_returns_every_signal_in_the_order_they_were_pushed() {
  let pending = PendingSupervisorSignals::new();
  pending.push(FIRST);
  pending.push(SECOND);
  assert_eq!(pending.take(), vec![FIRST, SECOND]);
}

#[test]
fn take_lowers_the_flag_so_the_next_take_finds_nothing() {
  let pending = PendingSupervisorSignals::new();
  pending.push(FIRST);
  assert_eq!(pending.take(), vec![FIRST]);
  assert!(pending.take().is_empty());
}

#[test]
fn a_signal_pushed_after_a_take_is_taken_by_the_next_one() {
  let pending = PendingSupervisorSignals::new();
  pending.push(FIRST);
  assert_eq!(pending.take(), vec![FIRST]);
  pending.push(SECOND);
  assert_eq!(pending.take(), vec![SECOND]);
}
