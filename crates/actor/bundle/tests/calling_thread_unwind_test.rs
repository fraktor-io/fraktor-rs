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

//! A run of a calling-thread actor that unwinds out of its queue reserves
//! the mailbox again for a later drive, and does not run it again inside the
//! unwind (#259): a queue that keeps failing would otherwise recurse until
//! the stack runs out before the failure reaches the system's fatal handling.
//! Pekko's `runQueue` stops at the failure and rethrows it
//! (`CallingThreadDispatcher.scala:279-306`) to the send, whose cell catches
//! and logs it (`actor/dungeon/Dispatch.scala:136-148,172-179`).

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::FatalErrorSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  DispatcherConfig, DispatcherKind, Dispatchers,
};
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const FAILING_MAILBOX: &str = "dequeue-fails-once";

/// An unbounded queue whose first `dequeue` panics.
struct FailsOnce {
  queue: UnboundedQueue,
  failures: Arc<AtomicUsize>,
}

impl MessageQueue for FailsOnce {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    assert!(
      self.failures.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_err(),
      "the queue fails on purpose"
    );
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

struct FailsOnceFactory {
  failures: Arc<AtomicUsize>,
}

impl MessageQueueFactory for FailsOnceFactory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(FailsOnce { queue: UnboundedQueue::new(locks), failures: Arc::clone(&self.failures) })
  }
}

struct Counts {
  handled: Arc<AtomicUsize>,
}

impl Actor for Counts {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.handled.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn a_run_that_unwinds_out_of_its_queue_does_not_run_again_inside_the_unwind() {
  let failures = Arc::new(AtomicUsize::new(0));
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(
    FAILING_MAILBOX,
    MailboxKind::Custom(Arc::new(FailsOnceFactory { failures: Arc::clone(&failures) }), MailboxSemantics::Unbounded),
  );
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_string(),
    kind: DispatcherKind::CallingThread,
  }]);
  let mut spec = FraktorSpec::with_setup(
    "CallingThreadUnwindTest",
    ActorSystemSetup::empty().with_setup(settings).with_setup(dispatchers).with_setup(FatalErrorSettings::new(false)),
  );
  let handled = Arc::new(AtomicUsize::new(0));
  let target = spec.system_mut().actor_of(
    Props::new({
      let handled = Arc::clone(&handled);
      move || Counts { handled: Arc::clone(&handled) }
    })
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID)
    .with_mailbox(FAILING_MAILBOX),
  );
  spec.system_mut().run_until_idle();

  failures.store(1, Ordering::SeqCst);
  let sent = catch_unwind(AssertUnwindSafe(|| target.tell("first", target.clone())));

  assert!(sent.is_ok(), "the cell of the receiver keeps the failure of the queue from the sender");
  assert_eq!(failures.load(Ordering::SeqCst), 0, "the queue failed");
  assert_eq!(handled.load(Ordering::SeqCst), 0, "the run ran again inside the unwind of the failed one");
}
