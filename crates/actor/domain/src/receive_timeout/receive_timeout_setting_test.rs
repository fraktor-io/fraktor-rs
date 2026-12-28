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

use super::ReceiveTimeoutSetting;
use crate::receive_timeout::ReceiveTimeoutState;

#[test]
fn undefined_and_infinite_cancel_a_pending_firing() {
  let timeout = Duration::from_secs(3);
  let deadline = Duration::from_secs(10);
  for setting in [ReceiveTimeoutSetting::Undefined, ReceiveTimeoutSetting::Infinite] {
    let mut state = ReceiveTimeoutState::new(ReceiveTimeoutSetting::Finite(timeout));
    state.check(false, Some(deadline));
    assert_eq!(state.scheduled(), Some((deadline, timeout)));

    state.set_receive_timeout(setting);
    assert!(state.setting() == setting);
    assert!(!state.needs_schedule(true));
    state.check(false, None);
    assert_eq!(state.scheduled(), None);
  }
}
