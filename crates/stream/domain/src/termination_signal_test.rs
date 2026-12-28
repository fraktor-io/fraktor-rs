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

use super::{ListenerRegistration, SignalKind, TerminationState};

#[test]
fn first_signal_sets_the_result() {
  for kind in [SignalKind::Shutdown, SignalKind::Abort] {
    let (state, applied) = TerminationState::new().try_complete(kind);
    assert!(applied);
    assert_eq!(state.signal(), Some(kind));
  }
}

#[test]
fn later_signals_change_nothing() {
  for first in [SignalKind::Shutdown, SignalKind::Abort] {
    let (state, _) = TerminationState::new().try_complete(first);
    for later in [SignalKind::Shutdown, SignalKind::Abort] {
      assert_eq!(state.try_complete(later), (state, false));
    }
  }
}

#[test]
fn listener_created_after_the_signal_receives_it_at_once() {
  assert_eq!(TerminationState::new().register(), ListenerRegistration::Registered);
  let (state, _) = TerminationState::new().try_complete(SignalKind::Abort);
  assert_eq!(state.register(), ListenerRegistration::Immediate(SignalKind::Abort));
}
