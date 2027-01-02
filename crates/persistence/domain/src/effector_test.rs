// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

use super::{CommandDecision, EffectorEvent, EffectorPhase, StashOverflowStrategy};

const EVENTS: [EffectorEvent; 6] = [
  EffectorEvent::RecoveryCompleted,
  EffectorEvent::PersistStarted,
  EffectorEvent::PersistCompleted,
  EffectorEvent::CommandHandled,
  EffectorEvent::StopRequested,
  EffectorEvent::Terminated,
];

#[test]
fn effector_recovers_persists_and_returns_to_ready() {
  let ready = EffectorPhase::INITIAL.on_event(EffectorEvent::RecoveryCompleted, 0).expect("recovered");
  let persisting = ready.on_event(EffectorEvent::PersistStarted, 0).expect("persisting");
  assert_eq!(persisting, EffectorPhase::Persisting { stop_requested: false });
  assert_eq!(persisting.on_event(EffectorEvent::PersistCompleted, 0), Some(EffectorPhase::Ready));
}

#[test]
fn persisting_is_illegal_outside_ready() {
  for phase in [EffectorPhase::INITIAL, EffectorPhase::Persisting { stop_requested: false }, EffectorPhase::Stopping] {
    assert_eq!(phase.on_event(EffectorEvent::PersistStarted, 0), None);
  }
  assert_eq!(EffectorPhase::Ready.on_event(EffectorEvent::PersistCompleted, 0), None);
  assert_eq!(EffectorPhase::Ready.on_event(EffectorEvent::Terminated, 0), None);
}

#[test]
fn a_stop_waits_for_recovery_or_the_write_and_then_terminates() {
  let recovering = EffectorPhase::INITIAL.on_event(EffectorEvent::StopRequested, 0).expect("stop during recovery");
  assert_eq!(recovering.on_event(EffectorEvent::RecoveryCompleted, 0), Some(EffectorPhase::Stopping));
  let persisting = EffectorPhase::Persisting { stop_requested: false };
  let stopping =
    persisting.on_event(EffectorEvent::StopRequested, 0).and_then(|p| p.on_event(EffectorEvent::PersistCompleted, 0));
  assert_eq!(stopping, Some(EffectorPhase::Stopping));
  assert_eq!(EffectorPhase::Stopping.on_event(EffectorEvent::StopRequested, 0), Some(EffectorPhase::Stopping));
  assert_eq!(EffectorPhase::Stopping.on_event(EffectorEvent::Terminated, 0), Some(EffectorPhase::Stopped));
  for event in EVENTS {
    assert_eq!(EffectorPhase::Stopped.on_event(event, 0), None);
  }
}

/// `Running.scala:287-290,1020-1023`: the commands that were stashed before the stop are handled first.
#[test]
fn a_stop_waits_for_the_stashed_commands() {
  let persisting = EffectorPhase::Persisting { stop_requested: true };
  let recovering = EffectorPhase::Recovering { stop_requested: true };
  for stashed in [1, 2, u64::MAX] {
    assert_eq!(recovering.on_event(EffectorEvent::RecoveryCompleted, stashed), Some(EffectorPhase::Draining));
    assert_eq!(persisting.on_event(EffectorEvent::PersistCompleted, stashed), Some(EffectorPhase::Draining));
    for phase in [EffectorPhase::Ready, EffectorPhase::Draining] {
      assert_eq!(phase.on_event(EffectorEvent::StopRequested, stashed), Some(EffectorPhase::Draining));
    }
    assert_eq!(EffectorPhase::Draining.on_event(EffectorEvent::CommandHandled, stashed), Some(EffectorPhase::Draining));
    assert_eq!(EffectorPhase::Ready.on_event(EffectorEvent::CommandHandled, stashed), Some(EffectorPhase::Ready));
  }
  assert_eq!(EffectorPhase::Draining.on_command(1, 2), CommandDecision::Handle);
  assert_eq!(EffectorPhase::Draining.on_event(EffectorEvent::PersistStarted, 0), Some(persisting));
  assert_eq!(persisting.on_event(EffectorEvent::PersistCompleted, 0), Some(EffectorPhase::Stopping));
  assert_eq!(EffectorPhase::Draining.on_event(EffectorEvent::CommandHandled, 0), Some(EffectorPhase::Stopping));
  assert_eq!(EffectorPhase::Draining.on_event(EffectorEvent::Terminated, 0), None);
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
    EffectorPhase::Draining,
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
