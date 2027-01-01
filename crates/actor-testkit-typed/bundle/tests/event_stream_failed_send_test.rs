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
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! An event whose send to a typed subscriber fails, while a log handler panics at the report (#3991).
//!
//! The publication tells the subscriber the event (`event/EventStream.scala:51-54`). The cell of the
//! subscriber reports what its queue throws, and that report lets through what the handler throws
//! (`actor/dungeon/Dispatch.scala:136-148`). So the publisher gets it, and nobody reports it again.

use std::{
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    actor_system::WeakActorSystem,
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics},
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    Dropped as ClassicDropped,
  },
  dispatch::message_queue::{ClassifiedEnvelope, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue},
  event::EventClass,
  message::Envelope,
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::Behaviors,
  eventstream::{Dropped, EventStream},
  props::{MailboxSelector, Props},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const REFUSING: &str = "refusing-mailbox";
const FAILED_SEND: &str = "swallowing exception during message send";

/// A queue that throws at every message once it is told to.
struct Refusing {
  queue: PriorityQueue,
  refuses: Arc<AtomicBool>,
}

impl MessageQueue for Refusing {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.queue.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    assert!(!self.refuses.load(Ordering::SeqCst), "the queue throws (expected)");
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

struct Factory(Arc<AtomicBool>);

impl MessageQueueFactory for Factory {
  fn create_queue(
    &self,
    _owner: Option<&ClassicActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let queue = PriorityQueue::new(|_| MessagePriority::new(0), true, locks);
    Arc::new(Refusing { queue, refuses: Arc::clone(&self.0) })
  }
}

/// What the log handler throws.
struct HandlerPanic;

#[derive(Debug, PartialEq)]
struct Got(u32);

impl From<Dropped> for Got {
  fn from(event: Dropped) -> Self {
    Self(event.with_message::<u32, _>(|number| *number).expect("a number"))
  }
}

/// Subscribes what `subscribe` makes of an actor whose queue throws, and publishes an event.
fn publish_to(subscribe: impl FnOnce(&ActorTestKit, ActorRef<Got>, Props)) {
  let refuses = Arc::new(AtomicBool::new(false));
  let mut settings = DispatchSettings::new();
  let kind = MailboxKind::Custom(Arc::new(Factory(Arc::clone(&refuses))), MailboxSemantics::Unbounded);
  settings.define_mailbox(REFUSING, MailboxDefinition::default()).set_mailbox_kind(REFUSING, kind);
  let kit = ActorTestKit::with_setup("FailedEvent", ActorSystemSetup::empty().with_setup(settings));
  let classic = kit.system().classic();
  let in_refusing = || Props::empty().with_mailbox(MailboxSelector::from_config(REFUSING));
  let subscriber = kit.spawn_with_props(Behaviors::ignore::<Got>(), in_refusing());
  subscribe(&kit, subscriber, in_refusing());
  // The stream has carried out the subscription once it publishes this.
  let probe = kit.create_test_probe::<u8>();
  kit.system().event_stream().tell(EventStream::subscribe(probe.actor_ref().clone()));
  kit.system().event_stream().tell(EventStream::publish(1_u8));
  probe.expect_message(1);

  let reports = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&reports);
  let handler = classic.downgrade().function_ref("handler", move |_, message| {
    if message.downcast_ref::<Error>().is_some_and(|error| error.message() == Some(FAILED_SEND)) {
      counted.fetch_add(1, Ordering::SeqCst);
      panic_any(HandlerPanic);
    }
  });
  assert!(classic.event_stream().subscribe(Some(handler.clone()), EventClass::of::<Error>()));
  refuses.store(true, Ordering::SeqCst);
  let event = ClassicDropped::new(1_u32, "published by the test", None, classic.dead_letters());
  let published = catch_unwind(AssertUnwindSafe(|| classic.event_stream().publish(event)));
  refuses.store(false, Ordering::SeqCst);
  classic.event_stream().unsubscribe_all(Some(handler));

  assert_eq!(reports.load(Ordering::SeqCst), 1, "the failed send is reported once");
  assert!(published.expect_err("the publisher gets the panic").is::<HandlerPanic>());
}

#[test]
fn the_panic_of_a_log_handler_reaches_the_publisher_of_an_event_for_a_typed_actor() {
  publish_to(|kit, _, props| {
    let subscriber = kit.spawn_with_props(Behaviors::ignore::<Dropped>(), props);
    kit.system().event_stream().tell(EventStream::subscribe(subscriber));
  });
}

#[test]
fn the_panic_of_a_log_handler_reaches_the_publisher_of_an_event_for_a_narrowed_reference() {
  publish_to(|kit, subscriber, _| {
    kit.system().event_stream().tell(EventStream::subscribe(subscriber.narrow::<Dropped>()));
  });
}
