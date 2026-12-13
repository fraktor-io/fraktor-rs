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

use super::ReceiveTimeoutTask;
use crate::receive_timeout::{ReceiveTimeoutSetting, ReceiveTimeoutState};

#[test]
fn the_task_distinguishes_a_pending_deadline_from_an_enqueued_timeout() {
  let timeout = Duration::from_secs(3);
  let deadline = Duration::from_secs(10);
  let mut state = ReceiveTimeoutState::new(ReceiveTimeoutSetting::Finite(timeout));
  assert!(matches!(state.task(), ReceiveTimeoutTask::Empty));

  state.check(false, Some(deadline));
  let ReceiveTimeoutTask::Scheduled { deadline: scheduled_at, timeout: scheduled_delay } = state.task() else {
    panic!("the timeout has a pending firing");
  };
  assert_eq!((scheduled_at, scheduled_delay), (deadline, timeout));

  state.mark_fired();
  state.clear_scheduled();
  assert!(matches!(state.task(), ReceiveTimeoutTask::Fired));
  assert_eq!(state.scheduled(), None);
  assert!(!state.needs_schedule(false));

  state.cancel_task();
  assert!(matches!(state.task(), ReceiveTimeoutTask::Empty));
}
