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

//! `persistence/src/test/scala/org/apache/pekko/persistence/TimerPersistentActorSpec.scala`.

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, PoisonPill, Props},
  message::Message,
};
use fraktor_persistence_kernel::classic::{
  CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use fraktor_testkit::test_kit::TestProbe;

use crate::fixture::{expect, inmem_setup, single_expect, spec};

struct Scheduled {
  message: Message,
  reply_to: ActorRef,
}

/// `AutoReceivedMessageWrapper(PoisonPill)`.
struct WrappedPoisonPill;

struct TestPersistentActor(&'static str);

impl PersistentActorBehavior for TestPersistentActor {
  fn persistence_id(&self) -> &str {
    self.0
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    if let Some(Scheduled { message, reply_to }) = message.downcast_ref::<Scheduled>() {
      reply_to.tell(message.clone(), context.self_ref());
      return Ok(());
    }
    if message.is::<WrappedPoisonPill>() {
      let timers = context.actor_context_mut().timers();
      timers.start_single_timer("PoisonPill", Message::new(PoisonPill), Duration::ZERO).expect("a timer");
      return Ok(());
    }
    let scheduled = Message::new(Scheduled { message: message.clone(), reply_to: context.sender() });
    context.actor_context_mut().timers().start_single_timer("key", scheduled, Duration::ZERO).expect("a timer");
    context.persist(message, |_, _, _| Ok(()))
  }
}

fn test_props(name: &'static str) -> Props {
  EventsourcedActor::props(move || TestPersistentActor(name))
}

// PersistentActor with Timer must: not discard timer msg due to stashing
#[test]
fn not_discard_timer_msg_due_to_stashing() {
  let mut spec = spec("TimerPersistentActorSpec", inmem_setup());
  let mut probe = TestProbe::new(spec.system_mut());
  let actor = spec.system_mut().actor_of(test_props("p1"));
  probe.send(&actor, "msg1".to_string());
  expect(&mut probe, &"msg1".to_string());
}

// PersistentActor with Timer must: handle AutoReceivedMessage's automatically
#[test]
fn handle_auto_received_messages_automatically() {
  let mut spec = spec("TimerPersistentActorSpec", inmem_setup());
  let mut probe = TestProbe::new(spec.system_mut());
  let actor = spec.system_mut().actor_of(test_props("p3"));
  probe.watch(&actor);
  probe.send(&actor, WrappedPoisonPill);
  probe.expect_terminated(&actor, single_expect());
}
