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
    actor_system::{ActorSystem, WeakActorSystem},
    dead_letter::DeadLetter,
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics, PushTimeout},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  event::EventClass,
  message::{Envelope, Message},
};
use fraktor_actor_port::{executor::ExecutorSettings, sync::LockFactory};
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

/// `CustomMailboxSpec.MyMailboxType` (`MailboxConfigSpec.scala:244-250`).
#[derive(Default)]
struct MyMailboxType {
  made: Mutex<Vec<Arc<MyMailbox>>>,
}

/// `CustomMailboxSpec.MyMailbox`, which keeps its owner (`MailboxConfigSpec.scala:252-254`).
struct MyMailbox {
  owner: ActorRef,
  queue: UnboundedQueue,
  taken: Mutex<usize>,
}

impl MessageQueueFactory for MyMailboxType {
  fn create_queue(
    &self,
    owner: Option<&ActorRef>,
    system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let owner = owner.expect("no mailbox owner given").clone();
    assert!(system.is_some(), "no actor system given");
    let queue = Arc::new(MyMailbox { owner, queue: UnboundedQueue::new(locks), taken: Mutex::new(0) });
    self.made.lock().unwrap().push(Arc::clone(&queue));
    queue
  }
}

impl MessageQueue for MyMailbox {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    *self.taken.lock().unwrap() += 1;
    self.queue.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }
}

fn custom_system(factory: Arc<MyMailboxType>) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("my-dispatcher", MailboxDefinition::default())
    .set_dispatcher_mailbox_kind("my-dispatcher", MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  ActorSystem::with_setup(
    "CustomMailbox",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  )
}

// Dispatcher configuration must: support custom mailboxType
//
// The original reads the class of the actor's queue. Here the queue that the mailbox type
// made for the actor is the one that takes what the actor is sent.
#[test]
fn support_custom_mailbox_type() {
  let factory = Arc::new(MyMailboxType::default());
  let mut system = custom_system(Arc::clone(&factory));
  let actor = system.actor_of(Props::empty().with_dispatcher("my-dispatcher"));
  system.run_until_idle();
  actor.tell("hello", actor.no_sender());

  let queues = factory.made.lock().unwrap();
  let [queue] = queues.as_slice() else { panic!("the actor has one queue, not {}", queues.len()) };
  assert_eq!((&queue.owner, *queue.taken.lock().unwrap()), (&actor, 1));
}

#[test]
fn a_stopped_actor_releases_the_factory_that_keeps_its_queue() {
  let factory = Arc::new(MyMailboxType::default());
  let mut system = custom_system(Arc::clone(&factory));
  let actor = system.actor_of(Props::empty().with_dispatcher("my-dispatcher"));
  system.run_until_idle();
  let queue = Arc::downgrade(&factory.made.lock().unwrap()[0]);
  assert_eq!(queue.upgrade().unwrap().owner, actor);

  system.stop(&actor);
  system.run_until_idle();
  assert!(actor.is_terminated());
  let retained = Arc::downgrade(&factory);
  drop((factory, system));
  assert!(retained.upgrade().is_none(), "the closed mailbox still holds the factory");
  assert!(queue.upgrade().is_none(), "the factory still holds the actor's queue");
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
