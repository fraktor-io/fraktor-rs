// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// actor-tests/src/test/scala/org/apache/pekko/dispatch/PriorityDispatcherSpec.scala

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarQueueConditionFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{
  BoundedPriorityQueue, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::sync::LockFactory;

// The original's `Result`.
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Copy, Debug)]
struct ResultRequest;

// The original's `PriorityGenerator`: an `Int` is its own rank (reverse
// order of arrival), `Result` goes last.
fn priority(message: &Message) -> MessagePriority {
  if let Some(rank) = message.downcast_ref::<i32>() {
    MessagePriority::new(*rank)
  } else if message.is::<ResultRequest>() {
    MessagePriority::new(i32::MAX)
  } else {
    panic!("compiler exhaustiveness check pleaser")
  }
}

// The original's `Unbounded`: `UnboundedPriorityMailbox`.
struct Unbounded;

impl MessageQueueFactory for Unbounded {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(PriorityQueue::new(priority, false, locks))
  }
}

// The original's `Bounded`: `BoundedPriorityMailbox(.., 1000, 10.seconds)`.
struct Bounded;

impl MessageQueueFactory for Bounded {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let capacity = NonZeroUsize::new(1000).expect("a positive capacity");
    Arc::new(BoundedPriorityQueue::new(
      priority,
      capacity,
      Duration::from_secs(10),
      locks,
      &CondvarQueueConditionFactory,
    ))
  }
}

// `scala.util.Random.shuffle`, with a fixed seed so that a failure repeats.
fn shuffled(messages: &[i32]) -> Vec<i32> {
  let mut shuffled = messages.to_vec();
  let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
  for at in (1..shuffled.len()).rev() {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    let other = usize::try_from(state % (at as u64 + 1)).expect("an index");
    shuffled.swap(at, other);
  }
  shuffled
}

struct Accumulator {
  shuffled: Vec<i32>,
  acc: Vec<i32>,
  reply: Arc<Mutex<Option<Vec<i32>>>>,
}

impl Actor for Accumulator {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let me = context.self_ref();
    for message in &self.shuffled {
      me.tell(*message, me.clone());
    }
    me.tell(ResultRequest, me.clone());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(value) = message.downcast_ref::<i32>() {
      self.acc.push(*value);
    } else if message.is::<ResultRequest>() {
      *self.reply.lock().unwrap() = Some(self.acc.clone());
    };
    Ok(())
  }
}

// It's important that the actor under test is not a top level actor, as in
// the original: it is the child of this parent.
struct Parent {
  dispatcher: &'static str,
  shuffled: Vec<i32>,
  reply: Arc<Mutex<Option<Vec<i32>>>>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let shuffled = self.shuffled.clone();
    let reply = Arc::clone(&self.reply);
    let props =
      Props::new(move || Accumulator { shuffled: shuffled.clone(), acc: Vec::new(), reply: Arc::clone(&reply) })
        .with_dispatcher(self.dispatcher);
    context.actor_of(props, "child").expect("the priority dispatcher is configured");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn test_ordering(dispatcher_key: &'static str) {
  let mut settings = DispatchSettings::new();
  settings
    .define_dispatcher("unbounded-prio-dispatcher", MailboxDefinition::default())
    .set_dispatcher_mailbox_kind(
      "unbounded-prio-dispatcher",
      MailboxKind::Custom(Arc::new(Unbounded), MailboxSemantics::Unbounded),
    )
    .define_dispatcher("bounded-prio-dispatcher", MailboxDefinition::default())
    .set_dispatcher_mailbox_kind(
      "bounded-prio-dispatcher",
      MailboxKind::Custom(Arc::new(Bounded), MailboxSemantics::Bounded),
    );
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let mut system = ActorSystem::with_setup("PriorityDispatcherSpec", Arc::new(ChannelBoundary::new()), setup);

  let msgs: Vec<i32> = (1..=100).collect();
  let reply = Arc::new(Mutex::new(None));
  let parent_reply = Arc::clone(&reply);
  let shuffled = shuffled(&msgs);
  system.actor_of(Props::new(move || Parent {
    dispatcher: dispatcher_key,
    shuffled: shuffled.clone(),
    reply: Arc::clone(&parent_reply),
  }));
  system.run_until_idle();

  assert_eq!(reply.lock().unwrap().as_deref(), Some(msgs.as_slice()));
}

// A PriorityDispatcher must: Order it's messages according to the specified
// comparator using an unbounded mailbox
#[test]
fn orders_its_messages_by_the_comparator_using_an_unbounded_mailbox() {
  test_ordering("unbounded-prio-dispatcher");
}

// A PriorityDispatcher must: Order it's messages according to the specified
// comparator using a bounded mailbox
#[test]
fn orders_its_messages_by_the_comparator_using_a_bounded_mailbox() {
  test_ordering("bounded-prio-dispatcher");
}
