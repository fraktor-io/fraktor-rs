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

//! `persistence/src/test/scala/org/apache/pekko/persistence/PersistentActorRecoveryTimeoutSpec.scala`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{Error, LogEvent},
    receive_timeout::ReceiveTimeoutSetting,
    supervision::{ActorError, FailureCause},
    ActorContext, Props,
  },
  message::Message,
};
use fraktor_persistence_kernel::classic::{
  CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent, RecoveryTimedOutError,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

use crate::{
  fixture::{dilated, expect, single_expect, spec},
  stepping_journal::{stepping_plugin, stepping_setup, Stepper, STEPPING_JOURNAL},
};

const RECEIVE_TIMEOUT_JOURNAL: &str = "pekko.persistence.journal.stepping-inmem-receive-timeout";

fn recovery_event_timeout() -> Duration {
  dilated(Duration::from_secs(3))
}

/// The recovery timeout of the second case.
fn short_recovery_event_timeout() -> Duration {
  dilated(Duration::from_millis(500))
}

fn recovery_timeout_spec() -> FraktorSpec {
  let setup = stepping_setup()
    .with_plugin(STEPPING_JOURNAL, stepping_plugin(recovery_event_timeout()))
    .with_plugin(RECEIVE_TIMEOUT_JOURNAL, stepping_plugin(short_recovery_event_timeout()));
  spec("PersistentActorRecoveryTimeoutSpec", setup)
}

/// `Status.Failure` with the cause of a failed recovery.
#[derive(Clone)]
struct Failure(ActorError);

/// `TestActor`, and with a receive timeout `TestReceiveTimeoutActor`.
struct TestActor {
  persistence_id: &'static str,
  journal: &'static str,
  receive_timeout: Option<Duration>,
  probe: ActorRef,
}

impl PersistentActorBehavior for TestActor {
  fn persistence_id(&self) -> &str {
    self.persistence_id
  }

  fn journal_plugin_id(&self) -> &str {
    self.journal
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(timeout) = self.receive_timeout {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(timeout));
    }
    Ok(())
  }

  fn receive_recover(
    &mut self,
    context: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    if self.receive_timeout.is_some() && matches!(event, RecoveryEvent::RecoveryCompleted) {
      self.probe.tell(context.actor_context().receive_timeout(), context.self_ref());
    }
    Ok(())
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    context.persist(message.clone(), move |_, context, _| {
      context.sender().tell(message, context.self_ref());
      Ok(())
    })
  }

  fn on_recovery_failure(&mut self, _: &mut RecoveryContext<'_, '_, Self>, cause: &ActorError, _: Option<&Message>) {
    self.probe.tell(Failure(cause.clone()), self.probe.no_sender());
  }
}

fn test_actor(probe: &TestProbe) -> Props {
  let probe = probe.ref_handle();
  let (persistence_id, journal) = ("recovery-timeout-actor", STEPPING_JOURNAL);
  EventsourcedActor::props(move || TestActor { persistence_id, journal, receive_timeout: None, probe: probe.clone() })
}

fn test_receive_timeout_actor(receive_timeout: Duration, probe: &TestProbe) -> Props {
  let (probe, receive_timeout) = (probe.ref_handle(), Some(receive_timeout));
  let (persistence_id, journal) = ("recovery-timeout-actor-2", RECEIVE_TIMEOUT_JOURNAL);
  EventsourcedActor::props(move || TestActor { persistence_id, journal, receive_timeout, probe: probe.clone() })
}

/// Persists "A" and stops the actor.
fn persist_and_stop(spec: &mut FraktorSpec, persisting: &ActorRef, journal: &mut Stepper) {
  let mut sender = TestProbe::new(spec.system_mut());
  sender.send(persisting, "A".to_string());
  journal.step();
  expect(&mut sender, &"A".to_string());
  sender.watch(persisting);
  spec.system_mut().stop(persisting);
  sender.expect_terminated(persisting, single_expect());
}

fn expect_event_timeout(probe: &mut TestProbe, expected: Duration) {
  let Failure(cause) = probe.expect_msg_type_within::<Failure>(single_expect());
  let expected = RecoveryTimedOutError::Event { timeout: expected, highest_sequence_nr: 0 };
  assert_eq!(cause.downcast_ref::<RecoveryTimedOutError>(), Some(&expected));
  // `RecoveryTimedOut` mixes in `NoStackTrace` (PersistentActor.scala:116, #4051).
  let event = Error::with_failure_cause(&FailureCause::from(cause), "source".into(), 0, "message");
  assert!(event.cause_is_no_stack_trace());
  assert!(event.cause_stack_trace().is_none());
}

// The recovery timeout should: fail recovery if timeout is not met when recovering
#[test]
fn fail_recovery_if_timeout_is_not_met_when_recovering() {
  let mut spec = recovery_timeout_spec();
  let mut probe = TestProbe::new(spec.system_mut());
  let persisting = spec.system_mut().actor_of(test_actor(&probe));
  let mut journal = Stepper::of(&mut spec, STEPPING_JOURNAL);

  // The initial read of the highest sequence number.
  journal.step();
  persist_and_stop(&mut spec, &persisting, &mut journal);

  // Now replay, but give the journal no token to replay events, so that the timeout triggers.
  let replaying = spec.system_mut().actor_of(test_actor(&probe));
  let mut watcher = TestProbe::new(spec.system_mut());
  watcher.watch(&replaying);
  // The initial read of the highest sequence number.
  journal.step();

  expect_event_timeout(&mut probe, recovery_event_timeout());
  watcher.expect_terminated(&replaying, single_expect());

  // The replay above still waits for its token.
  journal.step();
}

// The recovery timeout should: should not interfere with receive timeouts
#[test]
fn should_not_interfere_with_receive_timeouts() {
  let mut spec = recovery_timeout_spec();
  let long = Duration::from_secs(42 * 24 * 60 * 60);
  let mut probe = TestProbe::new(spec.system_mut());
  let persisting = spec.system_mut().actor_of(test_receive_timeout_actor(long, &probe));
  let mut journal = Stepper::of(&mut spec, RECEIVE_TIMEOUT_JOURNAL);

  // The initial read of the highest sequence number.
  journal.step();
  expect(&mut probe, &ReceiveTimeoutSetting::Finite(long));
  persist_and_stop(&mut spec, &persisting, &mut journal);

  // Now replay with a short receive timeout to verify that it does not trigger the recovery timeout.
  let mut probe = TestProbe::new(spec.system_mut());
  let short = dilated(Duration::from_millis(20));
  let replaying = spec.system_mut().actor_of(test_receive_timeout_actor(short, &probe));
  probe.expect_no_message(dilated(Duration::from_millis(50)));
  // The initial read of the highest sequence number.
  journal.step();
  probe.expect_no_message(dilated(Duration::from_millis(100)));

  // Waiting longer without a step is a recovery timeout.
  expect_event_timeout(&mut probe, short_recovery_event_timeout());
  probe.watch(&replaying);
  probe.expect_terminated(&replaying, single_expect());

  // The replay above still waits for its token.
  journal.step();
}
