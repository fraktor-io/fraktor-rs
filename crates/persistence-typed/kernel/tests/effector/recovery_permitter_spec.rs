// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0 `persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/
//! internal/RecoveryPermitterSpec.scala`, with event-sourced effectors as the persistent actors.
//!
//! The system runs on the thread of the test until it is idle, so nothing waits for time.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, supervision::ActorError, PoisonPill},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::{TypedActorContextOps, TypedActorRefOps},
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::Persistence,
  journal::JournalSettings,
  permitter::{RecoveryPermitGranted, RequestRecoveryPermit, ReturnRecoveryPermit},
  snapshot::SnapshotStoreSettings,
};
use fraktor_persistence_typed_kernel::{
  signal::{EffectorSignal, EventSourcedSignal},
  EventSourcedEffector,
};
use fraktor_testkit_typed::logging_test_kit::LoggingTestKit;

use crate::{
  aggregate_fixture::{run_until_idle, TestKit},
  four_phase_pekko_spec::{base_config, build_kit, MemJournal, MemSnapshotStore, OpReply},
};

#[derive(Debug)]
struct StopActor;

type Log = Arc<Mutex<Vec<&'static str>>>;

/// `RecoveryPermitterSpec.persistentBehavior`.
fn persistent_behavior(name: &str, log: &Log, throw_on_recovery: bool) -> Behavior<StopActor> {
  let log = Arc::clone(log);
  let config = base_config(name).with_signal_handler(move |_, signal| {
    if matches!(signal, EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted)) {
      log.lock().expect("log").push("recovered");
      if throw_on_recovery {
        return Err(ActorError::message("Boom!"));
      }
    }
    Ok(true)
  });
  EventSourcedEffector::behavior(config, |_, _, _| Ok(Behaviors::receive_message(|StopActor| Behaviors::stopped())))
}

struct Fixture {
  kit: TestKit,
  journal: MemJournal,
  permitter: ClassicActorRef,
}

/// An actor that counts the permits it was granted.
struct Requester {
  actor: ActorRef<RecoveryPermitGranted>,
  grants: Arc<Mutex<usize>>,
}

impl Requester {
  fn granted(&self) -> usize {
    *self.grants.lock().expect("grants")
  }
}

impl Fixture {
  /// A system with `limit` concurrent recoveries.
  fn new(name: &str, limit: usize) -> Self {
    let journal = MemJournal::default();
    let snapshots = MemSnapshotStore::default();
    let kit = build_kit(name, &journal, &snapshots, JournalSettings::new(), SnapshotStoreSettings::new(), limit, false);
    let permitter = Persistence::get(&kit.system().classic().downgrade()).expect("persistence").recovery_permitter();
    Self { kit, journal, permitter }
  }

  fn requester(&self) -> Requester {
    let grants = Arc::new(Mutex::new(0));
    let counted = Arc::clone(&grants);
    let actor = self.kit.spawn(Behaviors::receive_message(move |RecoveryPermitGranted| {
      *counted.lock().expect("grants") += 1;
      Behaviors::same()
    }));
    let requester = Requester { actor, grants };
    self.request(&requester);
    requester
  }

  fn request(&self, requester: &Requester) {
    self.permitter.tell(RequestRecoveryPermit, classic(&requester.actor));
    run_until_idle(&self.kit);
  }

  fn return_permit(&self, requester: &Requester) {
    self.permitter.tell(ReturnRecoveryPermit, classic(&requester.actor));
    run_until_idle(&self.kit);
  }

  fn spawn<M: Send + 'static>(&self, behavior: Behavior<M>) -> ActorRef<M> {
    let actor = self.kit.spawn(behavior);
    run_until_idle(&self.kit);
    actor
  }

  fn poison<M: Send + 'static>(&self, actor: &ActorRef<M>) {
    let actor = classic(actor);
    actor.tell(PoisonPill, actor.no_sender());
    run_until_idle(&self.kit);
  }

  fn has_stopped<M: Send + 'static>(&self, actor: &ActorRef<M>) -> bool {
    self.kit.system().classic().is_actor_terminated(&classic(actor))
  }
}

fn classic<M: Send + 'static>(actor: &ActorRef<M>) -> ClassicActorRef {
  actor.to_classic().expect("a classic actor")
}

fn entries(log: &Log) -> Vec<&'static str> {
  log.lock().expect("log").clone()
}

// RecoveryPermitter must: grant permits up to the limit
#[test]
fn should_grant_permits_up_to_the_limit() {
  let fixture = Fixture::new("GrantsToTheLimit", 3);
  let [p1, p2, p3, p4, p5] = [(); 5].map(|()| fixture.requester());
  assert_eq!([&p1, &p2, &p3, &p4, &p5].map(Requester::granted), [1, 1, 1, 0, 0]);

  fixture.return_permit(&p2);
  assert_eq!([&p4, &p5].map(Requester::granted), [1, 0]);

  fixture.return_permit(&p1);
  assert_eq!([&p4, &p5].map(Requester::granted), [1, 1]);
}

// RecoveryPermitter must: grant recovery when all permits not used
#[test]
fn should_grant_recovery_when_all_permits_not_used() {
  let fixture = Fixture::new("PermitsLeft", 3);
  let p1 = fixture.requester();
  assert_eq!(p1.granted(), 1);

  let log = Log::default();
  fixture.spawn(persistent_behavior("p2", &log, false));
  assert_eq!(entries(&log), ["recovered"]);
}

// RecoveryPermitter must: delay recovery when all permits used
#[test]
fn should_delay_recovery_when_all_permits_used() {
  let fixture = Fixture::new("NoPermitsLeft", 3);
  let [_p1, _p2, p3] = [(); 3].map(|()| fixture.requester());

  let log = Log::default();
  let persistent_actor = fixture.spawn(persistent_behavior("p4", &log, false));
  persistent_actor.tell(StopActor);
  run_until_idle(&fixture.kit);
  assert!(entries(&log).is_empty());
  assert!(!fixture.has_stopped(&persistent_actor));

  fixture.return_permit(&p3);
  assert_eq!(entries(&log), ["recovered"]);
  assert!(fixture.has_stopped(&persistent_actor));
}

// RecoveryPermitter must: return permit when actor is pre-maturely terminated before holding permit
#[test]
fn should_return_permit_when_actor_is_prematurely_terminated_before_holding_permit() {
  let fixture = Fixture::new("StopsWaiter", 3);
  let [p1, _p2, _p3] = [(); 3].map(|()| fixture.requester());

  let log = Log::default();
  let persistent_actor = fixture.spawn(persistent_behavior("p4", &log, false));
  assert!(entries(&log).is_empty());
  let p5 = fixture.requester();
  assert_eq!(p5.granted(), 0);

  // PoisonPill is not stashed.
  fixture.poison(&persistent_actor);
  // The persistent actor held no permit.
  assert_eq!(p5.granted(), 0);

  fixture.return_permit(&p1);
  assert_eq!(p5.granted(), 1);
  assert!(fixture.has_stopped(&persistent_actor));
}

// RecoveryPermitter must: return permit when actor is pre-maturely terminated when holding permit
#[test]
fn should_return_permit_when_actor_is_prematurely_terminated_when_holding_permit() {
  let fixture = Fixture::new("StopsHolder", 3);
  // Pekko has no p5. It shows that only one permit comes back.
  let [p1, _p2, _p3, p4, p5] = [(); 5].map(|()| fixture.requester());
  assert_eq!([&p1, &p4, &p5].map(Requester::granted), [1, 0, 0]);

  fixture.poison(&p1.actor);
  assert_eq!([&p4, &p5].map(Requester::granted), [1, 0]);
}

// RecoveryPermitter must: return permit when actor throws from RecoveryCompleted
#[test]
fn should_return_permit_when_actor_throws_from_recovery_completed() {
  let fixture = Fixture::new("ThrowsOnRecovery", 3);
  let [_p1, _p2] = [(); 2].map(|()| fixture.requester());

  let log = Log::default();
  let child = Arc::new(Mutex::new(None));
  let (child_log, spawned) = (Arc::clone(&log), Arc::clone(&child));
  let parent = LoggingTestKit::error("Exception during recovery.").expect(fixture.kit.system(), || {
    fixture.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<StopActor>| {
      let persistent_actor = ctx.spawn_anonymous(persistent_behavior("p3", &child_log, true));
      *spawned.lock().expect("child") = Some(persistent_actor.clone());
      Behaviors::receive(move |ctx: &mut dyn ActorContext<StopActor>, StopActor| {
        ctx.stop(&persistent_actor);
        Behaviors::same()
      })
    }))
  });
  assert_eq!(entries(&log), ["recovered"]);
  parent.tell(StopActor);
  run_until_idle(&fixture.kit);
  let persistent_actor = child.lock().expect("child").clone().expect("a child");
  assert!(fixture.has_stopped(&persistent_actor));

  assert_eq!(fixture.requester().granted(), 1);
}

/// A classic persistent actor that notes the end of its recovery.
struct ClassicMember(Log);

impl PersistentActorBehavior for ClassicMember {
  fn persistence_id(&self) -> &str {
    "classic"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    if matches!(event, RecoveryEvent::RecoveryCompleted) {
      self.0.lock().expect("log").push("classic recovered");
    }
    Ok(())
  }

  fn receive_command(&mut self, _: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// `Persistence.scala:225-228`: classic and typed persistent actors share the permitter of their
/// system, in both directions.
#[test]
fn should_share_one_limit_between_classic_and_typed_persistent_actors() {
  let fixture = Fixture::new("OneLimit", 1);
  fixture.journal.read_gate.set_hold(true);
  let log = Log::default();
  let spawn_classic = || {
    let log = Arc::clone(&log);
    fixture.spawn(Behaviors::setup(move |ctx: &mut dyn ActorContext<()>| {
      let log = Arc::clone(&log);
      let props = EventsourcedActor::props(move || ClassicMember(Arc::clone(&log)));
      ctx.to_classic(|classic| classic.actor_of_anonymous(props)).expect("a classic context");
      Behaviors::empty()
    }));
  };
  let finish_recovery = || {
    assert_eq!(fixture.journal.read_gate.pending(), 1, "one actor recovers at a time");
    fixture.journal.read_gate.release(OpReply::Ok);
    run_until_idle(&fixture.kit);
  };

  fixture.spawn(persistent_behavior("typed-1", &log, false));
  spawn_classic();
  fixture.spawn(persistent_behavior("typed-2", &log, false));

  finish_recovery();
  assert_eq!(entries(&log), ["recovered"]);
  finish_recovery();
  assert_eq!(entries(&log), ["recovered", "classic recovered"]);
  finish_recovery();
  assert_eq!(entries(&log), ["recovered", "classic recovered", "recovered"]);
}
