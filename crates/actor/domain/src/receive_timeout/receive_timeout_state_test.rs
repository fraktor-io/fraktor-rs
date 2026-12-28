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

use core::time::Duration;

use super::ReceiveTimeoutState;
use crate::receive_timeout::{ReceiveTimeoutSetting, ReceiveTimeoutTask};

const TIMEOUT: Duration = Duration::from_secs(3);
const DEADLINE: Duration = Duration::from_secs(10);

#[test]
fn a_check_without_rescheduling_keeps_the_pending_firing() {
  let mut state = ReceiveTimeoutState::new(ReceiveTimeoutSetting::Finite(TIMEOUT));
  assert_eq!(state.version(), 1);
  assert!(state.needs_schedule(false));

  state.check(false, Some(DEADLINE));
  assert_eq!(state.scheduled(), Some((DEADLINE, TIMEOUT)));
  assert_eq!(state.version(), 2);
  assert!(!state.needs_schedule(false));
  assert!(state.needs_schedule(true));

  state.check(false, Some(Duration::from_secs(12)));
  assert_eq!(state.scheduled(), Some((DEADLINE, TIMEOUT)));
  assert_eq!(state.version(), 2);
}

#[test]
fn changing_the_setting_preserves_the_pending_firing_until_rescheduled() {
  let mut state = ReceiveTimeoutState::new(ReceiveTimeoutSetting::Finite(TIMEOUT));
  state.check(false, Some(DEADLINE));
  let version = state.version();

  let new_timeout = Duration::from_secs(5);
  state.set_receive_timeout(ReceiveTimeoutSetting::Finite(new_timeout));
  assert!(matches!(state.setting(), ReceiveTimeoutSetting::Finite(delay) if delay == new_timeout));
  assert_eq!(state.version(), version + 1);
  assert_eq!(state.scheduled(), Some((DEADLINE, TIMEOUT)));

  let new_deadline = Duration::from_secs(15);
  state.check(true, Some(new_deadline));
  assert_eq!(state.scheduled(), Some((new_deadline, new_timeout)));
  assert_eq!(state.version(), version + 2);
}

#[test]
fn an_unrepresentable_deadline_clears_the_firing_and_allows_a_retry() {
  let mut state = ReceiveTimeoutState::new(ReceiveTimeoutSetting::Finite(TIMEOUT));
  state.check(false, Some(DEADLINE));

  state.check(true, None);
  assert_eq!(state.scheduled(), None);
  assert!(state.needs_schedule(false));

  state.check(false, Some(DEADLINE));
  assert_eq!(state.scheduled(), Some((DEADLINE, TIMEOUT)));
}

#[test]
fn cancellation_advances_the_version_once_for_a_pending_firing() {
  let mut state = ReceiveTimeoutState::new(ReceiveTimeoutSetting::Finite(TIMEOUT));
  state.check(false, Some(DEADLINE));
  let version = state.version();

  state.cancel_task();
  assert_eq!(state.scheduled(), None);
  assert_eq!(state.version(), version + 1);

  state.cancel_task();
  assert_eq!(state.version(), version + 1);
}

#[test]
fn clearing_a_deadline_before_rearming_preserves_the_version() {
  let mut state = ReceiveTimeoutState::new(ReceiveTimeoutSetting::Finite(TIMEOUT));
  state.check(false, Some(DEADLINE));
  let version = state.version();

  state.clear_scheduled();
  assert_eq!(state.scheduled(), None);
  assert_eq!(state.version(), version);
  assert!(state.needs_schedule(false));
}

#[test]
fn rebasing_a_deadline_preserves_the_delay_and_version() {
  let mut state = ReceiveTimeoutState::new(ReceiveTimeoutSetting::Finite(TIMEOUT));
  state.check(false, Some(DEADLINE));
  let version = state.version();
  let rebased_deadline = Duration::from_secs(25);

  state.move_deadline(rebased_deadline);
  assert_eq!(state.scheduled(), Some((rebased_deadline, TIMEOUT)));
  assert_eq!(state.version(), version);
}

#[test]
fn a_zero_timeout_fires_immediately_and_waits_for_a_reschedule_to_fire_again() {
  let mut state = ReceiveTimeoutState::new(ReceiveTimeoutSetting::Finite(Duration::ZERO));
  assert!(state.check_zero_timeout(false));
  assert!(matches!(state.task(), ReceiveTimeoutTask::Fired));
  assert_eq!(state.scheduled(), None);
  let version = state.version();

  assert!(!state.check_zero_timeout(false));
  assert_eq!(state.version(), version);
  assert!(state.check_zero_timeout(true));
  assert_eq!(state.version(), version + 1);
  assert_eq!(state.scheduled(), None);
}
