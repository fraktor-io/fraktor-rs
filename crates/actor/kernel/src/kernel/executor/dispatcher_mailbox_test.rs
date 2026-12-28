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

// Replays two contexts on a host that answers `Some(usize::MAX)` (#2456).
mod calling_context_sentinel_mbt_test;
mod single_consumer_mailbox_mbt_test;
mod typed_default_mailbox_mbt_test;
use super::SharedTables;
use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::{next_actor_ref, ActorRef},
    actor_system::ActorSystem,
    dispatch_settings::{DispatchSettings, PushTimeout},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{message_queue::MessageQueue, DispatcherConfig, DispatcherKind, Dispatchers},
  executor::{NoOpBoundary, ShardBoundary},
  message::{Envelope, Message},
  sync::{Arc, LockCell, SpinLockFactory},
  tests::{on_a_host_that_answers_usize_max, ChannelBoundary},
};
use alloc::{collections::BTreeSet, vec, vec::Vec};
use core::time::Duration;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::LockFactory;
use portable_atomic::{AtomicUsize, Ordering};
use std::thread;

const UNBOUNDED: &str = "org.apache.pekko.dispatch.SingleConsumerOnlyUnboundedMailbox";
const BOUNDED: &str = "org.apache.pekko.dispatch.NonBlockingBoundedMailbox";

fn queue(name: &str, limit: usize, timeout: PushTimeout) -> Arc<dyn MessageQueue> {
  let settings = DispatchSettings::new();
  let kind = settings.mailbox_kind(name).expect("mailbox-type");
  let control = Arc::new(LockCell::new(SpinLockFactory.new_lock(), "control", BTreeSet::new()));
  SharedTables::new_queue(kind, limit, timeout, &control, &SpinLockFactory)
}

fn envelope(id: usize) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "mailbox-config"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
  Envelope::new(actor.clone(), Message::new(id), actor)
}

fn number(message: Envelope) -> usize {
  *message.message().downcast_ref::<usize>().unwrap()
}

fn size(q: &dyn MessageQueue, expected: usize) {
  assert_eq!(q.number_of_messages(), expected);
  assert_eq!(q.has_messages(), expected != 0);
}

fn counts(name: &str, capacity: usize) {
  let q = queue(name, capacity, PushTimeout::Finite(Duration::from_millis(10)));
  size(&*q, 0);
  assert!(q.dequeue().is_none());
  for id in 0..100 {
    assert!(q.enqueue(envelope(id)).is_ok());
    size(&*q, id + 1);
  }
  for id in 0..100 {
    assert_eq!(q.dequeue().map(number), Some(id));
    size(&*q, 99 - id);
  }
  assert!(q.dequeue().is_none());
}

fn parallel(name: &str, timeout: PushTimeout) {
  let q = queue(name, 10000, timeout);
  size(&*q, 0);
  thread::scope(|scope| {
    let mut producers = Vec::new();
    for start in (0..10000).step_by(500) {
      let producer = &q;
      producers.push(scope.spawn(move || {
        for id in start..start + 500 {
          assert!(producer.enqueue(envelope(id)).is_ok());
        }
      }));
    }
    let mut seen = BTreeSet::new();
    while producers.iter().any(|p| !p.is_finished()) || q.has_messages() {
      if let Some(message) = q.dequeue() {
        assert!(seen.insert(number(message)));
      } else {
        thread::yield_now();
      }
    }
    assert!(seen.into_iter().eq(0..10000));
  });
}

fn burst(name: &str, timeout: PushTimeout, offered: usize) {
  let q = queue(name, 10, timeout);
  let accepted = if name == BOUNDED { 10 } else { offered };
  for id in 0..offered {
    assert_eq!(q.enqueue(envelope(id)).err().map(number), (id >= accepted).then_some(id));
  }
  size(&*q, accepted);
  for id in 0..accepted {
    assert_eq!(q.dequeue().map(number), Some(id));
    size(&*q, accepted - id - 1);
  }
}

fn empty(name: &str) {
  let q = queue(name, 10, PushTimeout::DEFAULT);
  size(&*q, 0);
  assert!(q.enqueue_first(vec![envelope(1)]).is_err());
}

// name should: create an unbounded mailbox
#[test]
fn unbounded_initially_empty() {
  empty(UNBOUNDED);
}

#[test]
fn bounded_initially_empty() {
  empty(BOUNDED);
}

// name should: UnboundedMailbox.numberOfMessages should be consistent with queue size
#[test]
fn unbounded_count_after_each_operation() {
  counts(UNBOUNDED, 100);
}

#[test]
fn bounded_count_after_each_operation() {
  counts(BOUNDED, 100);
}

// name should: BoundedMailbox.numberOfMessages should be consistent with queue size
#[test]
fn bounded_count_with_large_capacity() {
  counts(BOUNDED, 1000);
}

#[test]
fn unbounded_count_with_large_capacity() {
  counts(UNBOUNDED, 1000);
}

// name should: create a bounded mailbox with 10 capacity and with push timeout
#[test]
fn bounded_capacity_ten() {
  burst(BOUNDED, PushTimeout::Finite(Duration::from_millis(10)), 11);
}

#[test]
fn unbounded_capacity_ten() {
  burst(UNBOUNDED, PushTimeout::Finite(Duration::from_millis(10)), 11);
}

// name should: dequeue what was enqueued properly for unbounded mailboxes
#[test]
fn unbounded_concurrent_default() {
  parallel(UNBOUNDED, PushTimeout::DEFAULT);
}

#[test]
fn bounded_concurrent_default() {
  parallel(BOUNDED, PushTimeout::DEFAULT);
}

// name should: dequeue what was enqueued properly for bounded mailboxes
#[test]
fn bounded_concurrent_infinite_timeout() {
  parallel(BOUNDED, PushTimeout::Infinite);
}

#[test]
fn unbounded_concurrent_infinite_timeout() {
  parallel(UNBOUNDED, PushTimeout::Infinite);
}

// name should: dequeue what was enqueued properly for bounded mailboxes with 0 pushTimeout
#[test]
fn bounded_zero_timeout() {
  burst(BOUNDED, PushTimeout::ZERO, 20);
}

#[test]
fn unbounded_zero_timeout() {
  burst(UNBOUNDED, PushTimeout::ZERO, 20);
}

// name should: dequeue what was enqueued properly for bounded mailboxes with pushTimeout
#[test]
fn bounded_concurrent_positive_timeout() {
  parallel(BOUNDED, PushTimeout::Finite(Duration::from_millis(100)));
}

#[test]
fn unbounded_concurrent_positive_timeout() {
  parallel(UNBOUNDED, PushTimeout::Finite(Duration::from_millis(100)));
}

/// A boundary that names the context which `named` holds.
struct NamingBoundary {
  inner: ChannelBoundary,
  named: Arc<AtomicUsize>,
}

impl ShardBoundary for NamingBoundary {
  fn reentry_context_id(&self) -> Option<usize> {
    Some(self.named.load(Ordering::SeqCst))
  }

  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// A calling-thread actor whose mailbox is suspended, below a boundary that names the contexts.
fn suspended_calling_actor(named: Arc<AtomicUsize>) -> (ActorSystem, ActorRef) {
  const CALLING: &str = "calling";
  let boundary = NamingBoundary { inner: ChannelBoundary::new(), named };
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(DispatcherConfig { id: CALLING.into(), kind: DispatcherKind::CallingThread });
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("CallingThreadContexts", Arc::new(boundary), setup);
  let actor = system.actor_of(Props::new(|| Idle).with_dispatcher(CALLING));
  system.run_until_idle();
  assert!(actor.mailbox_endpoint().expect("an actor has a mailbox").suspend());
  (system, actor)
}

/// A calling-thread mailbox keeps one queue per context. The boundary names the
/// contexts when the host answers `usize::MAX`, as when it answers `None` (#2456).
#[test]
fn a_calling_thread_mailbox_asks_the_boundary_when_the_host_answers_usize_max() {
  on_a_host_that_answers_usize_max(|| {
    let named = Arc::new(AtomicUsize::new(1));
    let (system, actor) = suspended_calling_actor(Arc::clone(&named));
    let mailbox = actor.mailbox_endpoint().expect("an actor has a mailbox");
    actor.tell(7_usize, system.dead_letters());

    let queue = mailbox.unstarted_queue().expect("an attached actor");
    named.store(2, Ordering::SeqCst);
    assert!(queue.dequeue().is_none(), "context 2 takes a message that context 1 sent");
    named.store(1, Ordering::SeqCst);
    assert_eq!(queue.dequeue().map(number), Some(7));
  });
}
