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

//! Recovery, signals, and the end of an aggregate.

use std::{sync::Arc, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{poison_pill::PoisonPill, Behaviors},
};
use fraktor_persistence_kernel::extension::PersistenceSetup;
use fraktor_persistence_port::durable_state::DurableStateRecord;
use fraktor_persistence_typed_domain::effector::TypedStashOverflowStrategy;
use fraktor_persistence_typed_kernel::state::{DurableStateSignal, StateEffectorSignal};

use super::{
  account::{note, read, run, store, Do, Fixture, BACKOFF},
  held_store::{Request, Total},
};
use crate::effector::{lost_messages, run_until_idle};

fn poison(fixture: &Fixture, actor: &ActorRef<Do>) {
  actor.unsafe_upcast::<PoisonPill>().tell(PoisonPill);
  run_until_idle(&fixture.kit);
}

fn one_recovery() -> Fixture {
  Fixture::with(PersistenceSetup::new().with_max_concurrent_recoveries(1))
}

/// With one permit in the system, `next` asks the store only after somebody returned it.
fn assert_permit_is_free(fixture: &Fixture) {
  assert!(fixture.store.open_request().is_none());
  fixture.spawn(fixture.config("next"));
  assert!(matches!(fixture.store.open_request(), Some(Request::Get)));
}

#[test]
fn a_recovery_keeps_its_permit_until_it_ends() {
  let fixture = one_recovery();
  fixture.spawn(fixture.config("a"));
  fixture.spawn(fixture.config("b"));
  let (_, first) = fixture.store.take();
  assert!(fixture.store.open_request().is_none(), "only one aggregate recovers");
  first.release();
  run_until_idle(&fixture.kit);
  assert!(fixture.store.open_request().is_some());
}

#[test]
fn a_failed_recovery_returns_the_permit() {
  let fixture = one_recovery();
  let actor = fixture.spawn(fixture.config("a"));
  fixture.fail();
  assert!(fixture.has_stopped(&actor));
  assert_eq!(fixture.log.take(), ["RecoveryFailed sees 0", "PostStop sees 0"]);
  assert_permit_is_free(&fixture);
}

#[test]
fn an_aggregate_stopped_during_the_recovery_returns_the_permit() {
  let fixture = one_recovery();
  let actor = fixture.spawn(fixture.config("a"));
  fixture.kit.stop(&actor);
  let (_, late) = fixture.store.take();
  assert_permit_is_free(&fixture);
  late.release();
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), ["PostStop sees 0"]);
}

#[test]
fn a_failure_of_a_recovery_handler_returns_the_permit() {
  let fixture = one_recovery();
  let config = fixture.config("a").with_signal_handler(|_, signal| match signal {
    | StateEffectorSignal::DurableState(DurableStateSignal::RecoveryCompleted) => Err(ActorError::message("Boom!")),
    | _ => Ok(false),
  });
  let actor = fixture.spawn_watched(fixture.behavior(config));
  fixture.answer();
  assert!(fixture.has_stopped(&actor));
  assert_eq!(fixture.log.take(), ["failed: Boom!"]);
  assert_permit_is_free(&fixture);
}

#[test]
fn a_state_that_the_adapter_rejects_fails_the_aggregate() {
  let fixture = one_recovery();
  let seed = fixture.spawn_ready(fixture.config("seed"));
  fixture.send(&seed, store(1));
  let Some(Request::Upsert(record)) = fixture.store.open_request() else { panic!("a write is open") };
  fixture.answer();
  fixture.store.write(DurableStateRecord { persistence_id: "a".into(), payload: b"garbage".to_vec(), ..record });
  fixture.log.take();
  let actor = fixture.spawn_watched(fixture.behavior(fixture.restarting("a")));
  fixture.answer();
  assert!(fixture.has_stopped(&actor), "it is no failure of the store");
  assert_eq!(fixture.log.take(), ["PostStop sees 0", "failed: not a total: garbage"]);
  assert_permit_is_free(&fixture);
}

#[test]
fn a_recovery_ends_after_the_configured_time() {
  let fixture = Fixture::with(PersistenceSetup::new().with_state_recovery_timeout(Duration::from_secs(9)));
  let own = fixture.spawn(fixture.config("own").with_recovery_timeout(Duration::from_secs(3)));
  let common = fixture.spawn(fixture.config("common"));
  fixture.time_passes(Duration::from_secs(2));
  assert!(!fixture.has_stopped(&own));
  fixture.time_passes(Duration::from_secs(1));
  assert_eq!((fixture.has_stopped(&own), fixture.has_stopped(&common)), (true, false));
  fixture.time_passes(Duration::from_secs(6));
  assert!(fixture.has_stopped(&common));
}

#[test]
fn the_timer_ends_with_the_recovery() {
  let fixture = Fixture::new();
  let actor = fixture.spawn_ready(fixture.config("a").with_recovery_timeout(Duration::from_secs(3)));
  fixture.time_passes(Duration::from_secs(10));
  fixture.send(&actor, read());
  assert_eq!(fixture.log.take(), ["read 0"]);
}

#[test]
fn a_poison_pill_waits_for_the_write_and_the_commands_before_it() {
  let fixture = Fixture::new();
  let lost = lost_messages::<Do>(&fixture.kit);
  let actor = fixture.spawn_ready(fixture.config("a"));
  fixture.send(&actor, store(5));
  fixture.send(&actor, read());
  poison(&fixture, &actor);
  fixture.send(&actor, note("too late"));
  assert_eq!(*lost.lock().unwrap(), ["unhandled"]);
  assert!(!fixture.has_stopped(&actor));
  fixture.answer();
  assert!(fixture.has_stopped(&actor));
  assert_eq!(fixture.log.take(), ["stored 5 at 1", "read 5", "PostStop sees 5"]);
}

#[test]
fn a_poison_pill_stops_an_idle_aggregate_at_once() {
  let fixture = Fixture::new();
  let actor = fixture.spawn_ready(fixture.config("a"));
  poison(&fixture, &actor);
  assert!(fixture.has_stopped(&actor));
  assert_eq!(fixture.log.take(), ["PostStop sees 0"]);
}

#[test]
fn a_poison_pill_during_the_recovery_stops_after_it() {
  let fixture = Fixture::new();
  let actor = fixture.spawn(fixture.config("a"));
  poison(&fixture, &actor);
  assert!(!fixture.has_stopped(&actor));
  fixture.answer();
  assert!(fixture.has_stopped(&actor));
  assert_eq!(fixture.log.take(), ["RecoveryCompleted sees 0", "PostStop sees 0"]);
}

#[test]
fn an_aggregate_that_stops_after_a_write_reports_the_waiting_command() {
  let fixture = Fixture::new();
  let lost = lost_messages::<Do>(&fixture.kit);
  let actor = fixture.spawn_ready(fixture.config("a"));
  fixture.send(
    &actor,
    run(|ctx, account| account.effector.persist_state(ctx, Total::new(1), |_, _| Ok(Behaviors::stopped()))),
  );
  fixture.send(&actor, read());
  fixture.answer();
  assert!(fixture.has_stopped(&actor));
  assert_eq!(fixture.log.take(), ["PostStop sees 1"]);
  assert_eq!(*lost.lock().unwrap(), ["dead letter"]);
}

#[test]
fn a_signal_during_a_write_sees_the_confirmed_state() {
  let fixture = Fixture::new();
  let watched = fixture.kit.spawn(Behaviors::receive_message(|()| Behaviors::stopped()));
  let actor = fixture.spawn_ready(fixture.config("a"));
  let target = watched.clone();
  fixture.send(
    &actor,
    run(move |ctx, account| {
      ctx.watch(&target);
      account.store(ctx, 5)
    }),
  );
  watched.tell(());
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), ["Terminated sees 0"]);
  fixture.answer();
  assert_eq!(fixture.log.take(), ["stored 5 at 1"]);
}

#[test]
fn a_full_stash_can_fail_the_aggregate() {
  let fixture = Fixture::new();
  let config = fixture
    .restarting("a")
    .with_stash_capacity(1.try_into().expect("not zero"))
    .with_stash_overflow_strategy(TypedStashOverflowStrategy::Fail);
  let actor = fixture.spawn_ready(config);
  fixture.send(&actor, store(5));
  fixture.send(&actor, read());
  assert!(!fixture.has_stopped(&actor));
  fixture.send(&actor, read());
  assert!(fixture.has_stopped(&actor), "it is no failure of the store");
}

#[test]
fn a_waiting_command_survives_several_restarts() {
  let fixture = Fixture::new();
  let actor = fixture.spawn(fixture.restarting("a"));
  fixture.send(&actor, note("kept"));
  for _ in 0..3 {
    fixture.fail();
    assert_eq!(fixture.log.take(), ["RecoveryFailed sees 0", "PreRestart sees 0"]);
    fixture.time_passes(BACKOFF);
  }
  fixture.answer();
  assert_eq!(fixture.log.take(), ["RecoveryCompleted sees 0", "ready with 0", "kept"]);
}

#[test]
fn the_last_handle_leaves_no_cycle() {
  let fixture = Fixture::new();
  let alive = Arc::new(());
  let (weak, held) = (Arc::downgrade(&alive), alive);
  let config = fixture.config("a").with_signal_handler(move |_, _| Ok(Arc::strong_count(&held) == 0));
  let actor = fixture.spawn(config);
  fixture.answer();
  fixture.send(&actor, store(5));
  fixture.kit.stop(&actor);
  drop(actor);
  fixture.answer();
  drop(fixture);
  assert!(weak.upgrade().is_none());
}
