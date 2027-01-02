// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `EventSourcedBehaviorRecoveryTimeoutSpec.scala:36-120` over the stepping journal.

mod event_sourced_behavior {
  mod stepping_journal;
  mod stepping_kit;

  pub(crate) use stepping_kit::{step, stepping_journal, stepping_test_kit};
}

use std::time::Duration;

use event_sourced_behavior::{step, stepping_journal, stepping_test_kit};
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_persistence_kernel::{classic::RecoveryTimedOutError, journal::JournalSettings};
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
  JournalFailureError,
};
use fraktor_testkit_typed::logging_test_kit::LoggingTestKit;

/// What the original sends to its probe of `AnyRef`.
#[derive(Clone, Debug)]
enum Seen {
  Persisted(String),
  RecoveryFailed(ActorError),
}

/// `EventSourcedBehaviorRecoveryTimeoutSpec.scala:50-60`.
fn test_behavior(persistence_id: &str, probe: &ActorRef<Seen>) -> Behavior<String> {
  let (persisted, failed) = (probe.clone(), probe.clone());
  EventSourcedBehavior::new(
    persistence_id,
    String::new(),
    move |_, command: &String| {
      let (probe, command) = (persisted.clone(), command.clone());
      Effect::persist(command.clone()).then_run(move |_| probe.tell(Seen::Persisted(command)))
    },
    |state: String, event: &String| state + event,
  )
  .receive_signal(move |_, signal, _| {
    let EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(cause)) = signal else { return Ok(false) };
    failed.tell(Seen::RecoveryFailed(cause.clone()));
    Ok(true)
  })
  .into_behavior()
}

/// `EventSourcedBehaviorRecoveryTimeoutSpec.scala:80-117`.
#[test]
fn fail_recovery_if_timeout_is_not_met_when_recovering() {
  let timeout = dilated(Duration::from_secs(3));
  let settings = JournalSettings::new().with_recovery_event_timeout(timeout);
  let kit = stepping_test_kit("EventSourcedBehaviorRecoveryTimeoutSpec", settings);
  let probe = kit.create_test_probe();
  let persisting = kit.spawn(test_behavior("c1", probe.actor_ref()));
  let journal = stepping_journal(&kit);

  // The first read of the highest sequence number.
  step(&kit, &journal);

  persisting.tell("A".to_owned());
  step(&kit, &journal);
  match probe.receive_message() {
    | Seen::Persisted(command) => assert_eq!(command, "A"),
    | Seen::RecoveryFailed(cause) => panic!("the empty journal could not be read: {cause}"),
  }

  kit.stop(&persisting);
  probe.expect_terminated(&persisting);

  // Now replay, but give the journal no token for the events, so that the timeout goes off.
  LoggingTestKit::error_cause::<JournalFailureError>()
    .with_message_regex("Exception during recovery.*Replay timed out")
    .expect(kit.system(), || {
      let replaying = kit.spawn(test_behavior("c1", probe.actor_ref()));
      step(&kit, &journal);

      match probe.receive_message_within(Duration::from_secs(10)) {
        | Seen::RecoveryFailed(cause) => {
          let expected = RecoveryTimedOutError::Replay { timeout, highest_sequence_nr: 0 };
          assert_eq!(cause.downcast_ref::<RecoveryTimedOutError>(), Some(&expected), "{cause}");
          // `RecoveryTimedOut` mixes in `NoStackTrace` (PersistentActor.scala:116, #4051).
          assert!(FailureCause::from(cause).leaves_out_stack_trace());
        },
        | Seen::Persisted(command) => panic!("[{command}] was persisted during the recovery"),
      }
      probe.expect_terminated(&replaying);
    });

  // The replay that timed out still waits for its token.
  step(&kit, &journal);
}
