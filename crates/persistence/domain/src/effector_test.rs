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

use super::{CommandDecision, EffectorEvent, EffectorPhase};

const EVENTS: [EffectorEvent; 5] = [
  EffectorEvent::RecoveryCompleted,
  EffectorEvent::PersistStarted,
  EffectorEvent::PersistCompleted,
  EffectorEvent::StopRequested,
  EffectorEvent::Terminated,
];

#[test]
fn effector_recovers_persists_and_returns_to_ready() {
  let ready = EffectorPhase::INITIAL.on_event(EffectorEvent::RecoveryCompleted).expect("recovered");
  let persisting = ready.on_event(EffectorEvent::PersistStarted).expect("persisting");
  assert_eq!(persisting, EffectorPhase::Persisting { stop_requested: false });
  assert_eq!(persisting.on_event(EffectorEvent::PersistCompleted), Some(EffectorPhase::Ready));
}

#[test]
fn persisting_is_illegal_outside_ready() {
  for phase in [EffectorPhase::INITIAL, EffectorPhase::Persisting { stop_requested: false }, EffectorPhase::Stopping] {
    assert_eq!(phase.on_event(EffectorEvent::PersistStarted), None);
  }
  assert_eq!(EffectorPhase::Ready.on_event(EffectorEvent::PersistCompleted), None);
  assert_eq!(EffectorPhase::Ready.on_event(EffectorEvent::Terminated), None);
}

#[test]
fn a_stop_waits_for_recovery_or_the_write_and_then_terminates() {
  let recovering = EffectorPhase::INITIAL.on_event(EffectorEvent::StopRequested).expect("stop during recovery");
  assert_eq!(recovering.on_event(EffectorEvent::RecoveryCompleted), Some(EffectorPhase::Stopping));
  let persisting = EffectorPhase::Persisting { stop_requested: false };
  let stopping =
    persisting.on_event(EffectorEvent::StopRequested).and_then(|p| p.on_event(EffectorEvent::PersistCompleted));
  assert_eq!(stopping, Some(EffectorPhase::Stopping));
  assert_eq!(EffectorPhase::Stopping.on_event(EffectorEvent::StopRequested), Some(EffectorPhase::Stopping));
  assert_eq!(EffectorPhase::Stopping.on_event(EffectorEvent::Terminated), Some(EffectorPhase::Stopped));
  for event in EVENTS {
    assert_eq!(EffectorPhase::Stopped.on_event(event), None);
  }
}

#[test]
fn commands_are_handled_only_when_ready_and_stashed_up_to_capacity() {
  assert_eq!(EffectorPhase::Ready.on_command(9, 2), CommandDecision::Handle);
  for phase in [EffectorPhase::INITIAL, EffectorPhase::Persisting { stop_requested: false }] {
    assert_eq!(phase.on_command(1, 2), CommandDecision::Stash);
    assert_eq!(phase.on_command(2, 2), CommandDecision::Overflow);
  }
  for phase in [
    EffectorPhase::Recovering { stop_requested: true },
    EffectorPhase::Persisting { stop_requested: true },
    EffectorPhase::Stopping,
    EffectorPhase::Stopped,
  ] {
    assert_eq!(phase.on_command(0, 2), CommandDecision::Discard);
  }
}
