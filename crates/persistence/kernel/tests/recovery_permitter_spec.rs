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

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, PoisonPill, Props,
  },
  message::Message,
};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup},
  permitter::{RecoveryPermitGranted, RequestRecoveryPermit, ReturnRecoveryPermit},
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor};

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
  let setup = PersistenceSetup::new().with_max_concurrent_recoveries(limit);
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

  let target = p4.ref_handle();
  let waiting = spec.system_mut().actor_of(Props::new(move || ForwardActor(target.clone())));
  permitter.tell(RequestRecoveryPermit, waiting.clone());
  p4.expect_no_message(dilated(Duration::from_millis(100)));

  permitter.tell(RequestRecoveryPermit, p5.ref_handle());
  p5.expect_no_message(dilated(Duration::from_millis(100)));

  p4.watch(&waiting);
  waiting.tell(PoisonPill, waiting.no_sender());
  let terminated = p4.expect_msg_terminated_within(dilated(Duration::from_secs(3)));
  assert_eq!(terminated.target(), &waiting);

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
