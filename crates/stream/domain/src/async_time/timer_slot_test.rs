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

use super::TimerSlot;

#[test]
fn empty_slot_is_never_current_for_any_generation() {
  let slot = TimerSlot::new();
  for generation in [0, 1, 2, u64::MAX - 1, u64::MAX] {
    assert!(!slot.is_current(generation));
  }
}

#[test]
fn scheduled_slot_is_current_only_for_its_own_generation() {
  let (slot, first) = TimerSlot::new().schedule(false);
  assert_eq!(first, 1);
  assert!(slot.is_current(first));
  for other in [0, 2, u64::MAX] {
    assert!(!slot.is_current(other));
  }

  let (replaced, second) = slot.schedule(true);
  assert_eq!(second, 2);
  assert!(!replaced.is_current(first));
  assert!(replaced.is_current(second));
  assert!(!replaced.is_current(0));
}

#[test]
fn cancelled_slot_is_never_current_including_zero() {
  let (scheduled, generation) = TimerSlot::new().schedule(true);
  let cancelled = scheduled.cancel();
  assert!(!cancelled.is_active());
  for candidate in [0, generation, generation + 1, u64::MAX] {
    assert!(!cancelled.is_current(candidate));
  }
}

#[test]
fn delivery_agrees_with_is_current_for_once_and_repeating_timers() {
  let (once_slot, once_gen) = TimerSlot::new().schedule(false);
  assert!(once_slot.is_current(once_gen));
  let (after_stale, stale_fired) = once_slot.deliver(0);
  assert!(!stale_fired);
  assert_eq!(after_stale, once_slot);
  let (after_once, fired) = once_slot.deliver(once_gen);
  assert!(fired);
  assert!(!after_once.is_current(once_gen));
  assert!(!after_once.is_current(0));

  let (rep_slot, rep_gen) = TimerSlot::new().schedule(true);
  assert!(rep_slot.is_current(rep_gen));
  let (after_rep, rep_fired) = rep_slot.deliver(rep_gen);
  assert!(rep_fired);
  assert!(after_rep.is_current(rep_gen));
  assert!(!after_rep.is_current(0));
}

#[test]
fn generation_wraparound_from_max_revokes_max_and_activates_one() {
  let mut slot = TimerSlot { generation: u64::MAX - 1, active: 0, repeating: false };
  let (at_max, max_gen) = slot.schedule(false);
  assert_eq!(max_gen, u64::MAX);
  assert!(at_max.is_current(u64::MAX));
  assert!(!at_max.is_current(0));
  assert!(!at_max.is_current(1));

  slot = at_max;
  let (wrapped, wrapped_gen) = slot.schedule(true);
  assert_eq!(wrapped_gen, 1);
  assert!(wrapped.is_current(1));
  assert!(!wrapped.is_current(u64::MAX));
  assert!(!wrapped.is_current(0));
}
