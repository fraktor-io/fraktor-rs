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

//! Port of Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/RecoveryPermitterSpec.scala`
//! (`RecoveryPermitter.scala:46-97`, `Persistence.scala:229-232`, `reference.conf:18`).

use std::{
  error::Error,
  fmt::{self, Display, Formatter},
  future::{ready, Ready},
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    setup::ActorSystemSetup,
    supervision::{ActorError, Directive, FailureCause, FailureKind, SupervisorStrategy},
    Actor, ActorContext, PoisonPill, Props,
  },
  message::Message,
};
use fraktor_persistence_kernel::{
  classic::{
    CommandContext, EventsourcedActor, EventsourcedError, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
  },
  extension::{Persistence, PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings},
  permitter::{
    RecoveryPermitGranted, RecoveryPermitter, RecoveryPermitterError, RequestRecoveryPermit, ReturnRecoveryPermit,
  },
};
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor};

const JOURNAL: &str = "empty-journal";

/// The journal of the persistent actors here, which persist nothing.
struct EmptyJournal;

impl JournalPort for EmptyJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    ready(Ok(batches.iter().map(|_| Ok(())).collect()))
  }

  fn replay_messages<'a>(&'a self, _: &'a str, _: u64, _: u64, _: u64, _: RecoveryCallback) -> Self::ReplayFuture<'a> {
    ready(Ok(()))
  }

  fn read_highest_sequence_nr(&self, _: &str, _: u64) -> Self::HighestSeqNrFuture<'_> {
    ready(Ok(0))
  }

  fn delete_messages_to(&self, _: &str, _: u64) -> Self::DeleteFuture<'_> {
    ready(Ok(()))
  }
}

/// `RecoveryPermitterSpec.TestExc`.
#[derive(Debug)]
struct TestError;

impl Display for TestError {
  fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
    f.write_str("simulated exc")
  }
}

impl Error for TestError {}

/// What a [`TestPersistentActor`] tells its probe.
#[derive(Clone, Debug, PartialEq)]
enum Told {
  RecoveryCompleted(ActorRef),
  PostStop,
}

struct Stop;

/// `RecoveryPermitterSpec.TestPersistentActor`.
struct TestPersistentActor {
  name: &'static str,
  probe: ActorRef,
  fails_on_recovery_completed: bool,
}

impl PersistentActorBehavior for TestPersistentActor {
  fn persistence_id(&self) -> &str {
    self.name
  }

  fn receive_recover(
    &mut self,
    context: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    assert!(matches!(event, RecoveryEvent::RecoveryCompleted));
    self.probe.tell(Told::RecoveryCompleted(context.self_ref()), context.self_ref());
    if self.fails_on_recovery_completed {
      return Err(TestError.into());
    }
    Ok(())
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    assert!(message.is::<Stop>());
    context.self_ref().tell(PoisonPill, context.self_ref().no_sender());
    Ok(())
  }

  fn post_stop(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.probe.tell(Told::PostStop, context.self_ref());
    Ok(())
  }
}

fn test_props(name: &'static str, probe: &TestProbe, fails_on_recovery_completed: bool) -> Props {
  let probe = probe.ref_handle();
  EventsourcedActor::props(move || TestPersistentActor { name, probe: probe.clone(), fails_on_recovery_completed })
}

/// `RecoveryPermitterSpec.Supervised`.
#[derive(Clone)]
struct Supervised(FailureCause);

/// `RecoveryPermitterSpec.RestartOnceSupervisor`.
struct RestartOnceSupervisor {
  child: Props,
  probe: ActorRef,
}

impl Actor for RestartOnceSupervisor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of_anonymous(self.child.clone());
    self.probe.tell(child, context.self_ref());
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    context.unhandled(message);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let probe = self.probe.clone();
    let failures = AtomicUsize::new(0);
    SupervisorStrategy::one_for_one(10).with_decider(move |_, cause| {
      probe.tell(Supervised(cause.clone()), probe.no_sender());
      if failures.fetch_add(1, Ordering::SeqCst) == 0 {
        Directive::Restart
      } else {
        Directive::Stop
      }
    })
  }
}

/// Forwards every received message to `target`, mirroring `TestActors.forwardActorProps`.
struct ForwardActor(ActorRef);

impl Actor for ForwardActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.tell(message, context.sender());
    Ok(())
  }
}

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

fn spec_with_limit(limit: usize) -> FraktorSpec {
  let journal =
    PluginSettings::new(|_, _| Ok(AsyncWriteJournal::props(|| EmptyJournal))).with_journal(JournalSettings::new());
  let setup = PersistenceSetup::new()
    .with_max_concurrent_recoveries(limit)
    .with_plugin(JOURNAL, journal)
    .with_default_journal(JOURNAL);
  FraktorSpec::with_setup("RecoveryPermitterSpec", ActorSystemSetup::empty().with_setup(setup))
}

fn request_permit(permitter: &ActorRef, probe: &mut TestProbe) {
  permitter.tell(RequestRecoveryPermit, probe.ref_handle());
  probe.expect_msg_type::<RecoveryPermitGranted>();
}

// RecoveryPermitter must: grant permits up to the limit
#[test]
fn grants_permits_up_to_the_limit() {
  let mut spec = spec_with_limit(3);
  let permitter = Persistence::get(&spec.system().downgrade()).expect("persistence extension").recovery_permitter();
  let mut p1 = TestProbe::new(spec.system_mut());
  let mut p2 = TestProbe::new(spec.system_mut());
  let mut p3 = TestProbe::new(spec.system_mut());
  let mut p4 = TestProbe::new(spec.system_mut());
  let mut p5 = TestProbe::new(spec.system_mut());

  request_permit(&permitter, &mut p1);
  request_permit(&permitter, &mut p2);
  request_permit(&permitter, &mut p3);

  permitter.tell(RequestRecoveryPermit, p4.ref_handle());
  permitter.tell(RequestRecoveryPermit, p5.ref_handle());
  p4.expect_no_message(dilated(Duration::from_millis(100)));
  p5.expect_no_message(dilated(Duration::from_millis(10)));

  permitter.tell(ReturnRecoveryPermit, p2.ref_handle());
  p4.expect_msg_type::<RecoveryPermitGranted>();
  p5.expect_no_message(dilated(Duration::from_millis(100)));

  permitter.tell(ReturnRecoveryPermit, p1.ref_handle());
  p5.expect_msg_type::<RecoveryPermitGranted>();

  permitter.tell(ReturnRecoveryPermit, p3.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p4.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p5.ref_handle());
}

// RecoveryPermitter must: return permit when actor is pre-maturely terminated before holding permit
#[test]
fn returns_permit_when_actor_is_prematurely_terminated_before_holding_permit() {
  let mut spec = spec_with_limit(3);
  let permitter = Persistence::get(&spec.system().downgrade()).expect("persistence extension").recovery_permitter();
  let mut p1 = TestProbe::new(spec.system_mut());
  let mut p2 = TestProbe::new(spec.system_mut());
  let mut p3 = TestProbe::new(spec.system_mut());
  let mut p4 = TestProbe::new(spec.system_mut());
  let mut p5 = TestProbe::new(spec.system_mut());

  request_permit(&permitter, &mut p1);
  request_permit(&permitter, &mut p2);
  request_permit(&permitter, &mut p3);

  let waiting = spec.system_mut().actor_of(test_props("p4", &p4, false));
  p4.expect_no_message(dilated(Duration::from_millis(100)));

  permitter.tell(RequestRecoveryPermit, p5.ref_handle());
  p5.expect_no_message(dilated(Duration::from_millis(100)));

  // PoisonPill is not stashed.
  waiting.tell(PoisonPill, waiting.no_sender());
  assert_eq!(p4.expect_msg_type::<Told>(), Told::PostStop);

  // `waiting` did not hold a permit, so `p5` must still wait.
  p5.expect_no_message(dilated(Duration::from_millis(100)));

  permitter.tell(ReturnRecoveryPermit, p1.ref_handle());
  p5.expect_msg_type::<RecoveryPermitGranted>();

  permitter.tell(ReturnRecoveryPermit, p2.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p3.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p5.ref_handle());
}

// RecoveryPermitter must: return permit when actor is pre-maturely terminated when holding permit
#[test]
fn returns_permit_when_actor_is_prematurely_terminated_when_holding_permit() {
  let mut spec = spec_with_limit(3);
  let permitter = Persistence::get(&spec.system().downgrade()).expect("persistence extension").recovery_permitter();
  let mut p1 = TestProbe::new(spec.system_mut());
  let mut p2 = TestProbe::new(spec.system_mut());
  let mut p3 = TestProbe::new(spec.system_mut());
  let mut p4 = TestProbe::new(spec.system_mut());

  let target = p1.ref_handle();
  let holder = spec.system_mut().actor_of(Props::new(move || ForwardActor(target.clone())));
  permitter.tell(RequestRecoveryPermit, holder.clone());
  p1.expect_msg_type::<RecoveryPermitGranted>();

  request_permit(&permitter, &mut p2);
  request_permit(&permitter, &mut p3);

  permitter.tell(RequestRecoveryPermit, p4.ref_handle());
  p4.expect_no_message(dilated(Duration::from_millis(100)));

  holder.tell(PoisonPill, holder.no_sender());
  p4.expect_msg_type::<RecoveryPermitGranted>();

  permitter.tell(ReturnRecoveryPermit, p2.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p3.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p4.ref_handle());
}

// RecoveryPermitter must: grant recovery when all permits not used
#[test]
fn grants_recovery_when_all_permits_not_used() {
  let mut spec = spec_with_limit(3);
  let permitter = Persistence::get(&spec.system().downgrade()).expect("persistence extension").recovery_permitter();
  let mut p1 = TestProbe::new(spec.system_mut());
  let mut p2 = TestProbe::new(spec.system_mut());

  request_permit(&permitter, &mut p1);

  let persistent_actor = spec.system_mut().actor_of(test_props("p2", &p2, false));
  assert_eq!(p2.expect_msg_type::<Told>(), Told::RecoveryCompleted(persistent_actor));
  permitter.tell(ReturnRecoveryPermit, p1.ref_handle());
}

// RecoveryPermitter must: delay recovery when all permits used
#[test]
fn delays_recovery_when_all_permits_used() {
  let mut spec = spec_with_limit(3);
  let permitter = Persistence::get(&spec.system().downgrade()).expect("persistence extension").recovery_permitter();
  let mut p1 = TestProbe::new(spec.system_mut());
  let mut p2 = TestProbe::new(spec.system_mut());
  let mut p3 = TestProbe::new(spec.system_mut());
  let mut p4 = TestProbe::new(spec.system_mut());

  request_permit(&permitter, &mut p1);
  request_permit(&permitter, &mut p2);
  request_permit(&permitter, &mut p3);

  let persistent_actor = spec.system_mut().actor_of(test_props("p4", &p4, false));
  p4.watch(&persistent_actor);
  persistent_actor.tell(Stop, persistent_actor.no_sender());
  p4.expect_no_message(dilated(Duration::from_millis(200)));

  permitter.tell(ReturnRecoveryPermit, p3.ref_handle());
  assert_eq!(p4.expect_msg_type::<Told>(), Told::RecoveryCompleted(persistent_actor.clone()));
  assert_eq!(p4.expect_msg_type::<Told>(), Told::PostStop);
  assert_eq!(p4.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &persistent_actor);

  permitter.tell(ReturnRecoveryPermit, p1.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p2.ref_handle());
}

// RecoveryPermitter must: return permit and stop actor by default when it throws from RecoveryCompleted
#[test]
fn returns_permit_and_stops_actor_by_default_when_it_throws_from_recovery_completed() {
  let mut spec = spec_with_limit(3);
  let permitter = Persistence::get(&spec.system().downgrade()).expect("persistence extension").recovery_permitter();
  let mut p1 = TestProbe::new(spec.system_mut());
  let mut p2 = TestProbe::new(spec.system_mut());
  let mut p3 = TestProbe::new(spec.system_mut());
  let mut p4 = TestProbe::new(spec.system_mut());

  request_permit(&permitter, &mut p1);
  request_permit(&permitter, &mut p2);

  let persistent_actor = spec.system_mut().actor_of(test_props("p3", &p3, true));
  p3.watch(&persistent_actor);
  assert_eq!(p3.expect_msg_type::<Told>(), Told::RecoveryCompleted(persistent_actor.clone()));
  assert_eq!(p3.expect_msg_type::<Told>(), Told::PostStop);
  assert_eq!(p3.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &persistent_actor);

  request_permit(&permitter, &mut p4);

  permitter.tell(ReturnRecoveryPermit, p1.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p2.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p4.ref_handle());
}

// RecoveryPermitter must: allow the parent supervisor to restart an actor that throws from RecoveryCompleted
#[test]
fn allows_the_parent_supervisor_to_restart_an_actor_that_throws_from_recovery_completed() {
  let mut spec = spec_with_limit(3);
  let permitter = Persistence::get(&spec.system().downgrade()).expect("persistence extension").recovery_permitter();
  let mut p1 = TestProbe::new(spec.system_mut());
  let mut p2 = TestProbe::new(spec.system_mut());
  let mut p3 = TestProbe::new(spec.system_mut());
  let mut p4 = TestProbe::new(spec.system_mut());

  request_permit(&permitter, &mut p1);
  request_permit(&permitter, &mut p2);

  let (child, probe) = (test_props("p3", &p3, true), p3.ref_handle());
  let supervisor = spec
    .system_mut()
    .actor_of(Props::new(move || RestartOnceSupervisor { child: child.clone(), probe: probe.clone() }));
  let persistent_actor = p3.expect_msg_type::<ActorRef>();
  p3.watch(&persistent_actor);

  for _ in 0..2 {
    assert_eq!(p3.expect_msg_type::<Told>(), Told::RecoveryCompleted(persistent_actor.clone()));
    let Supervised(cause) = p3.expect_msg_type::<Supervised>();
    assert_eq!(cause.kind(), FailureKind::Initialization);
    assert_eq!(cause.actor_path(), Some(&persistent_actor.path()));
    assert!(cause.cause().is_some_and(FailureCause::is::<TestError>));
    assert_eq!(p3.expect_msg_type::<Told>(), Told::PostStop);
  }
  assert_eq!(p3.expect_msg_terminated_within(dilated(Duration::from_secs(3))).target(), &persistent_actor);
  spec.system_mut().stop(&supervisor);

  request_permit(&permitter, &mut p4);

  permitter.tell(ReturnRecoveryPermit, p1.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p2.ref_handle());
  permitter.tell(ReturnRecoveryPermit, p4.ref_handle());
}

// Persistence extension creates /system/recoveryPermitter with default limit 50 (reference.conf:18)
#[test]
fn persistence_creates_recovery_permitter_with_default_limit_50() {
  let mut spec =
    FraktorSpec::with_setup("RecoveryPermitterDefault", ActorSystemSetup::empty().with_setup(PersistenceSetup::new()));
  let permitter = Persistence::get(&spec.system().downgrade()).expect("persistence extension").recovery_permitter();
  assert_eq!(permitter.path().to_string(), "fraktor://RecoveryPermitterDefault/system/recoveryPermitter");

  let mut probes: Vec<TestProbe> = (0..51).map(|_| TestProbe::new(spec.system_mut())).collect();
  for probe in &mut probes[..50] {
    request_permit(&permitter, probe);
  }
  permitter.tell(RequestRecoveryPermit, probes[50].ref_handle());
  probes[50].expect_no_message(dilated(Duration::from_millis(50)));

  permitter.tell(ReturnRecoveryPermit, probes[0].ref_handle());
  probes[50].expect_msg_type::<RecoveryPermitGranted>();
}

/// Starts `child` below a supervisor that tells `probe` the child and its failures.
fn supervised(spec: &mut FraktorSpec, child: Props, probe: &mut TestProbe) -> ActorRef {
  let target = probe.ref_handle();
  spec.system_mut().actor_of(Props::new(move || RestartOnceSupervisor { child: child.clone(), probe: target.clone() }));
  probe.expect_msg_type::<ActorRef>()
}

fn typed<E: Clone + 'static>(cause: &FailureCause) -> Option<E> {
  cause.with_ref::<E, _>(E::clone).expect("nobody else reads the cause")
}

// Not in the specification of Pekko: `RecoveryPermitter.scala:81`.
#[test]
fn a_permit_returned_without_a_grant_fails_the_permitter_with_a_typed_error() {
  let mut spec = spec_with_limit(1);
  let mut probe = TestProbe::new(spec.system_mut());
  let permitter = supervised(&mut spec, RecoveryPermitter::props(1), &mut probe);
  permitter.tell(ReturnRecoveryPermit, probe.ref_handle());
  let Supervised(cause) = probe.expect_msg_type::<Supervised>();
  let expected = RecoveryPermitterError::NegativePermits { returned_by: probe.ref_handle().to_string() };
  assert_eq!(typed(&cause), Some(expected));
}

// Not in the specification of Pekko: `Eventsourced.scala:265`.
#[test]
fn an_actor_without_a_persistence_id_fails_its_start_with_a_typed_error() {
  let mut spec = spec_with_limit(1);
  let mut probe = TestProbe::new(spec.system_mut());
  let child = test_props(" ", &probe, false);
  let actor = supervised(&mut spec, child, &mut probe);
  let Supervised(cause) = probe.expect_msg_type::<Supervised>();
  let cause = cause.cause().expect("the cause of the failed start");
  assert_eq!(typed(cause), Some(EventsourcedError::EmptyPersistenceId { actor: actor.to_string() }));
}
