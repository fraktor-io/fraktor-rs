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

//! `persistence/src/test/scala/org/apache/pekko/persistence/AtLeastOnceDeliveryCrashSpec.scala`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    error::IllegalStateError,
    supervision::{ActorError, Directive, RestartLimit, RestartWindow, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
  serialization::setup::SerializationSetup,
};
use fraktor_persistence_kernel::classic::{
  AtLeastOnceDeliveryConfig, CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use fraktor_persistence_testkit::{dilated, memory::InMemoryJournal};
use serde::{Deserialize, Serialize};

use crate::fixture::{expect, DeliverySpec, JsonSerializer, EXPECT};

struct StoppingStrategySupervisor {
  test_probe: ActorRef,
  crashing_actor: Option<ActorRef>,
}

impl StoppingStrategySupervisor {
  fn props(test_probe: ActorRef) -> Props {
    Props::new(move || Self { test_probe: test_probe.clone(), crashing_actor: None })
  }
}

impl Actor for StoppingStrategySupervisor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let test_probe = self.test_probe.clone();
    let props = EventsourcedActor::props(move || CrashingActor { test_probe: test_probe.clone() });
    self.crashing_actor = Some(context.actor_of(props, CRASHING_ACTOR)?);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.crashing_actor.as_ref().expect("the child has started").forward(message, context);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::new(10), RestartWindow::Within(Duration::from_secs(10)))
      .with_decider(|child, cause| {
        if cause.is::<IllegalStateError>() {
          Directive::Stop
        } else {
          SupervisorStrategy::default_decider(child, cause)
        }
      })
  }
}

const CRASHING_ACTOR: &str = "CrashingActor";

/// `CrashingActor.Message` and `CrashingActor.CrashMessage`, which are commands and events at once.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
enum Crashing {
  Message,
  CrashMessage,
}

#[derive(Clone, Debug, PartialEq)]
struct ConfirmCrashMessage;

#[derive(Clone, Debug, PartialEq)]
struct SendingMessage(u64);

struct CrashingActor {
  test_probe: ActorRef,
}

impl PersistentActorBehavior for CrashingActor {
  fn persistence_id(&self) -> &str {
    CRASHING_ACTOR
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(defaults)
  }

  fn receive_recover(
    &mut self,
    context: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    let RecoveryEvent::Event(event) = event else {
      return Ok(());
    };
    match event.payload.downcast_ref::<Crashing>() {
      | Some(Crashing::Message) => Ok(context.deliver(self.test_probe.path(), |id| Message::new(SendingMessage(id)))?),
      | Some(Crashing::CrashMessage) => Err(IllegalStateError::new("Intentionally crashed".into()).into()),
      | None => Ok(()),
    }
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    match message.downcast_ref::<Crashing>() {
      | Some(Crashing::Message) => context.persist(message, |this, context, _| {
        Ok(context.deliver(this.test_probe.path(), |id| Message::new(SendingMessage(id)))?)
      }),
      | Some(Crashing::CrashMessage) => context.persist(message, |this, context, _| {
        this.test_probe.tell(ConfirmCrashMessage, context.self_ref());
        Ok(())
      }),
      | None => Ok(()),
    }
  }
}

/// `At least once delivery should not send when actor crashes`
/// (`AtLeastOnceDeliveryCrashSpec.scala:81-100`).
#[test]
fn not_send_when_actor_crashes() {
  let types = SerializationSetup::new(|cx| {
    let event = cx.types().register::<Crashing>("example.Crashing");
    vec![JsonSerializer::<Crashing>::details("crashing", 5_190, event)]
  });
  let mut spec = DeliverySpec::new("AtLeastOnceDeliveryCrashSpec", InMemoryJournal::new(), types);
  let mut test_probe = spec.probe();
  let destination = test_probe.ref_handle();
  let supervisor = StoppingStrategySupervisor::props(destination.clone());
  let first = spec.system.actor_of_named(supervisor, "supervisor").expect("the first supervisor");
  first.tell(Crashing::Message, first.no_sender());
  test_probe.expect_msg_type_within::<SendingMessage>(EXPECT);

  first.tell(Crashing::CrashMessage, first.no_sender());
  expect(&mut test_probe, &ConfirmCrashMessage);

  let mut death_probe = spec.probe();
  death_probe.watch(&first);
  spec.system.stop(&first);
  death_probe.expect_terminated(&first, EXPECT);

  test_probe.expect_no_message(dilated(Duration::from_millis(250)));
  let supervisor = StoppingStrategySupervisor::props(destination);
  spec.system.actor_of_named(supervisor, "supervisor").expect("the second supervisor");
  test_probe.expect_no_message(dilated(Duration::from_secs(1)));
  spec.stop();
}
