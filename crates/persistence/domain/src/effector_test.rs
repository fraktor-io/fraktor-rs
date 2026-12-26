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

use super::{CommandDecision, EffectorEvent, EffectorLifecycle, EffectorPhase, StashOverflowStrategy};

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

#[test]
fn ready_with_backlog_stashes_or_overflows_without_jumping_fifo_order() {
  assert_eq!(EffectorPhase::Ready.on_command_with_backlog(0, None), CommandDecision::Handle);
  assert_eq!(EffectorPhase::Ready.on_command_with_backlog(0, Some(0)), CommandDecision::Handle);
  assert_eq!(EffectorPhase::Ready.on_command_with_backlog(0, Some(2)), CommandDecision::Handle);

  assert_eq!(EffectorPhase::Ready.on_command_with_backlog(1, None), CommandDecision::Stash);
  assert_eq!(EffectorPhase::Ready.on_command_with_backlog(u64::MAX, None), CommandDecision::Stash);
  assert_eq!(EffectorPhase::Ready.on_command_with_backlog(1, Some(2)), CommandDecision::Stash);
  assert_eq!(EffectorPhase::Ready.on_command_with_backlog(2, Some(2)), CommandDecision::Overflow);
  assert_eq!(EffectorPhase::Ready.on_command_with_backlog(1, Some(0)), CommandDecision::Overflow);
  assert_eq!(EffectorPhase::Ready.on_command_with_backlog(u64::MAX, Some(u64::MAX)), CommandDecision::Overflow);

  for phase in [EffectorPhase::INITIAL, EffectorPhase::Persisting { stop_requested: false }] {
    assert_eq!(phase.on_command_with_backlog(0, None), CommandDecision::Stash);
    assert_eq!(phase.on_command_with_backlog(u64::MAX, None), CommandDecision::Stash);
    assert_eq!(phase.on_command_with_backlog(0, Some(0)), CommandDecision::Overflow);
    assert_eq!(phase.on_command_with_backlog(1, Some(2)), CommandDecision::Stash);
    assert_eq!(phase.on_command_with_backlog(2, Some(2)), CommandDecision::Overflow);
  }
  for phase in [
    EffectorPhase::Recovering { stop_requested: true },
    EffectorPhase::Persisting { stop_requested: true },
    EffectorPhase::Stopping,
    EffectorPhase::Stopped,
  ] {
    assert_eq!(phase.on_command_with_backlog(0, None), CommandDecision::Discard);
    assert_eq!(phase.on_command_with_backlog(2, Some(2)), CommandDecision::Discard);
  }
}

#[test]
fn overflow_strategy_and_classic_capacity_cover_all_boundaries() {
  assert!(StashOverflowStrategy::Fail.stops_actor());
  assert!(!StashOverflowStrategy::Discard.stops_actor());
  assert!(!StashOverflowStrategy::Reply.stops_actor());

  for phase in [
    EffectorPhase::INITIAL,
    EffectorPhase::Ready,
    EffectorPhase::Persisting { stop_requested: false },
    EffectorPhase::Stopping,
    EffectorPhase::Stopped,
  ] {
    assert_eq!(phase.on_stash_overflow(StashOverflowStrategy::Fail), EffectorPhase::Stopped);
    assert_eq!(phase.on_stash_overflow(StashOverflowStrategy::Discard), phase);
    assert_eq!(phase.on_stash_overflow(StashOverflowStrategy::Reply), phase);
  }

  assert_eq!(EffectorPhase::classic_stash_capacity(i64::MIN), None);
  assert_eq!(EffectorPhase::classic_stash_capacity(-1), None);
  assert_eq!(EffectorPhase::classic_stash_capacity(0), None);
  assert_eq!(EffectorPhase::classic_stash_capacity(1), Some(1));
  assert_eq!(EffectorPhase::classic_stash_capacity(i64::MAX), Some(i64::MAX as u64));
}

#[test]
fn teardown_failures_are_caught_until_running_and_the_verdict_survives_the_end() {
  use EffectorLifecycle::{
    HandlingCommands, PersistingEvents, ReplayingEvents, ReplayingSnapshot, RequestingRecoveryPermit, Stopped,
    StoringSnapshot,
  };
  // (phase, recovering, running, busy, reached running)
  let cases = [
    (RequestingRecoveryPermit, true, false, true, false),
    (ReplayingSnapshot, true, false, true, false),
    (ReplayingEvents, true, false, true, false),
    (HandlingCommands, false, true, false, true),
    (PersistingEvents, false, true, true, true),
    (StoringSnapshot, false, true, true, true),
    (Stopped { reached_running: false }, false, false, false, false),
    (Stopped { reached_running: true }, false, false, false, true),
  ];
  for (phase, recovering, running, busy, reached_running) in cases {
    assert_eq!(phase.is_recovering(), recovering, "{phase:?}");
    assert_eq!(phase.is_running(), running, "{phase:?}");
    assert_eq!(phase.is_busy(), busy, "{phase:?}");
    assert_eq!(phase.has_reached_running(), reached_running, "{phase:?}");
    assert_eq!(phase.catches_teardown_failure(), !reached_running, "{phase:?}");
    assert_eq!(phase.ended(), Stopped { reached_running }, "{phase:?}");
    assert_eq!(phase.ended().ended(), phase.ended(), "{phase:?}");
  }
}
