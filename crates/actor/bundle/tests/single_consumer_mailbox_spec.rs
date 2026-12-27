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

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    dispatch_settings::{DispatchSettings, MailboxDefinition, PushTimeout},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::executor::ExecutorSettings;
use std::sync::{Arc, Mutex};

const UNBOUNDED: &str = "org.apache.pekko.dispatch.SingleConsumerOnlyUnboundedMailbox";
const BOUNDED: &str = "org.apache.pekko.dispatch.NonBlockingBoundedMailbox";

fn system(name: &str, definition: MailboxDefinition) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  let kind = DispatchSettings::builtin_mailbox_kind(name).expect("mailbox-type").clone();
  settings
    .define_dispatcher("ping", definition)
    .set_dispatcher_mailbox_kind("ping", kind)
    .set_dispatcher_executor_settings("ping", ExecutorSettings::empty().with_throughput(1));
  ActorSystem::with_setup(
    "SingleConsumer",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  )
}

struct Peer(usize);

impl Actor for Peer {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.is::<()>());
    self.0 -= 1;
    ctx.sender().tell((), ctx.self_ref());
    if self.0 == 0 {
      ctx.stop(&ctx.self_ref());
    }
    Ok(())
  }
}

struct Runner(usize);

impl Actor for Runner {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let props = Props::new(|| Peer(1_000_000)).with_dispatcher("ping");
    let first = ctx.actor_of(props.clone(), "first").unwrap();
    let second = ctx.actor_of(props, "second").unwrap();
    ctx.watch_with(&first, 1usize)?;
    ctx.watch_with(&second, 2usize)?;
    first.tell((), second);
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0 |= *message.downcast_ref::<usize>().unwrap();
    if self.0 == 3 {
      ctx.stop(&ctx.self_ref());
    }
    Ok(())
  }
}

fn ping_pong(name: &str, definition: MailboxDefinition) {
  let mut system = system(name, definition);
  let runner = system.actor_of(Props::new(|| Runner(0)));
  system.run_until_idle();
  assert!(runner.is_terminated());
}

// A SingleConsumerOnlyMailbox should: support pathological ping-ponging for the unbounded case
#[test]
fn unbounded_ping_pong() {
  ping_pong(UNBOUNDED, MailboxDefinition::default());
}

// A SingleConsumerOnlyMailbox should: support pathological ping-ponging for the bounded case
#[test]
fn bounded_ping_pong() {
  ping_pong(BOUNDED, MailboxDefinition::bounded(1, 0));
}

#[test]
fn full_mailbox_dead_letters_the_original_envelopes_without_waiting() {
  let mut system = system(BOUNDED, MailboxDefinition::bounded(10, 0).with_push_timeout(PushTimeout::Infinite));
  let dead = Arc::new(Mutex::new(Vec::new()));
  let observed = dead.clone();
  let listener = system.function_ref("overflow", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      observed.lock().unwrap().push((
        *letter.message().downcast_ref::<usize>().unwrap(),
        letter.recipient().clone(),
        letter.sender().clone(),
      ));
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  let target = system.actor_of(Props::empty().with_dispatcher("ping"));
  system.run_until_idle();
  for id in 0usize..20 {
    target.tell(id, target.no_sender());
  }
  system.run_until_idle();
  let expected: Vec<_> = (10..20).map(|id| (id, target.clone(), system.dead_letters())).collect();
  assert_eq!(*dead.lock().unwrap(), expected);
}
