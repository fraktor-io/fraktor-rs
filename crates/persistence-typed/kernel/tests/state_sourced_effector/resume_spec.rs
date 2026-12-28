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

//! What a resumed failure leaves behind.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{poison_pill::PoisonPill, Behaviors, SupervisorStrategy},
};
use fraktor_persistence_kernel::extension::PersistenceSetup;
use fraktor_persistence_typed_kernel::state::{DurableStateSignal, StateEffectorSignal, StateSourcedEffectorConfig};

use super::{
  account::{note, run, store, Do, Fixture},
  held_store::{Request, Total},
};
use crate::effector::run_until_idle;

fn spawn_resuming(fixture: &Fixture, config: StateSourcedEffectorConfig<Total>) -> ActorRef<Do> {
  let behavior = Behaviors::supervise(fixture.behavior(config)).on_failure_any(SupervisorStrategy::resume());
  let actor = fixture.kit.spawn(behavior);
  run_until_idle(&fixture.kit);
  fixture.answer();
  actor
}

/// A supervisor that resumes keeps the behavior that failed (`Supervision.scala:173-181`). A
/// `RecoveryCompleted` handler fails while that is still `Recovering` (`Recovering.scala:176-199`),
/// which stashes each command and only remembers a poison pill (`Recovering.scala:89-119,157-160`).
/// The permit is back all the same, and the actor can be stopped from outside.
#[test]
fn an_aggregate_stays_in_the_recovery_when_its_completion_handler_failed_and_a_supervisor_resumed() {
  let fixture = Fixture::with(PersistenceSetup::new().with_max_concurrent_recoveries(1));
  let log = fixture.log.clone();
  let config = fixture.config("a").with_signal_handler(move |_, signal| match signal {
    | StateEffectorSignal::DurableState(DurableStateSignal::RecoveryCompleted) => Err(ActorError::message("Boom!")),
    | _ => {
      log.note("another signal");
      Ok(true)
    },
  });
  let actor = spawn_resuming(&fixture, config);
  fixture.send(&actor, note("waits"));
  actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  run_until_idle(&fixture.kit);
  assert!(fixture.log.take().is_empty());
  assert!(!fixture.has_stopped(&actor));

  fixture.spawn(fixture.config("next"));
  assert!(matches!(fixture.store.open_request(), Some(Request::Get)), "the permit is free");
  fixture.kit.stop(&actor);
  assert!(fixture.has_stopped(&actor));
  assert_eq!(fixture.log.take(), ["another signal"]);
}

/// A resumed `UnstashException` leaves `HandlingCommands` behind (`Supervision.scala:173-181`,
/// `StashBufferImpl.scala:211`). It handles the next command at once, and then takes the waiting
/// ones in their order (`Running.scala:106-181`).
#[test]
fn the_waiting_commands_follow_the_next_command_after_a_resumed_failure() {
  let fixture = Fixture::new();
  let actor = spawn_resuming(&fixture, fixture.config("a"));
  fixture.log.take();
  fixture.send(&actor, store(5));
  fixture.send(&actor, run(|_, _| Err(ActorError::message("Boom!"))));
  fixture.send(&actor, note("older 1"));
  fixture.send(&actor, note("older 2"));
  fixture.answer();
  assert_eq!(fixture.log.take(), ["stored 5 at 1"]);
  fixture.send(&actor, note("newer"));
  assert_eq!(fixture.log.take(), ["newer", "older 1", "older 2"]);
}
