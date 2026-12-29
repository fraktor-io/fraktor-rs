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

use super::{
  BarrierEffect, BarrierInput, BarrierMachine, BarrierPhase, BarrierTransition, CoordinationFault, StartupGate,
  StartupOutcome,
};

/// The client number `arrived` of `registered` enters the barrier 7.
fn enter(registered: u64, arrived: u64, deadline_nanos: u64) -> BarrierInput {
  BarrierInput::EnterBarrier { barrier: 7, is_known: true, registered, arrived, deadline_nanos }
}

#[test]
fn a_barrier_opens_and_completes() {
  let open = BarrierMachine::new().step(enter(2, 1, 5)).next;
  assert_eq!((open.phase, open.barrier, open.deadline_nanos), (BarrierPhase::Waiting, 7, 5));
  let done = open.step(enter(2, 2, 9));
  assert_eq!((done.next.phase, done.effect), (BarrierPhase::Idle, BarrierEffect::CompleteBarrier));
}

#[test]
fn the_number_of_clients_has_no_limit() {
  let open = BarrierMachine::new().step(enter(u64::MAX, 1, 5)).next;
  assert_eq!(
    open.step(enter(u64::MAX, u64::MAX - 1, 5)),
    BarrierTransition { next: open, effect: BarrierEffect::Noop }
  );
  assert_eq!(open.step(enter(u64::MAX, u64::MAX, 5)).effect, BarrierEffect::CompleteBarrier);
}

#[test]
fn a_fault_leaves_the_state() {
  let open = BarrierMachine::new().step(enter(2, 1, 5)).next;
  let effect = BarrierEffect::RaiseFault { fault: CoordinationFault::ClientLost };
  let lost = open.step(BarrierInput::ClientDisconnected { is_known: true });
  assert_eq!(lost, BarrierTransition { next: open, effect });
}

#[test]
fn only_an_empty_coordinator_cannot_remove() {
  let idle = BarrierMachine::new();
  let remove = |is_known| idle.step(BarrierInput::RemoveClient { is_known, registered: 0, arrived: 0 }).effect;
  assert_eq!(remove(true), BarrierEffect::Noop, "the last client leaves");
  assert_eq!(remove(false), BarrierEffect::RaiseFault { fault: CoordinationFault::BarrierEmpty });
}

#[test]
fn an_idle_coordinator_does_not_know_a_timeout_or_a_failed_barrier() {
  for input in [BarrierInput::StateTimeout, BarrierInput::FailBarrier { barrier: 0 }] {
    let idle = BarrierMachine::after_restart();
    assert_eq!(idle.step(input), BarrierTransition { next: idle, effect: BarrierEffect::Unhandled });
  }
}

#[test]
fn the_startup_ends_with_the_last_participant_or_a_duplicate() {
  let gate = StartupGate::new(2);
  let over = StartupGate::new(0);
  assert_eq!(gate.register(false, 0), (gate, StartupOutcome::Wait));
  assert_eq!(gate.register(false, 1), (over, StartupOutcome::ReleaseAll));
  assert_eq!(gate.register(true, 1), (over, StartupOutcome::RejectAll));
  assert_eq!(over.register(true, 1), (over, StartupOutcome::RejectNew));
  assert_eq!(over.register(false, u32::MAX), (over, StartupOutcome::Admit));
}
