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

//! A queue of the user that stops its own actor from inside its methods. In
//! Pekko nothing keeps it from doing so, because a system message takes no
//! lock (`Mailbox.scala:106`, `:500-512`), and its sender does not ask the
//! queue whether the mailbox needs a run (`:255-260`).

use super::*;
use alloc::collections::BTreeMap;
use portable_atomic::{AtomicBool, Ordering};

/// Stops the actor it belongs to from each of its methods, the first time that
/// is called.
struct StopsItsActor {
  inner: UnboundedQueue,
  mailbox: Slot,
  /// For each method that has sent, whether the mailbox took the message.
  taken: Mutex<BTreeMap<&'static str, bool>>,
  sending: AtomicBool,
}

impl StopsItsActor {
  fn stop_the_actor(&self, method: &'static str) {
    assert!(!self.sending.swap(true, Ordering::SeqCst), "a send of a system message calls {method}");
    if !self.taken.lock().unwrap().contains_key(method) {
      let mailbox = self.mailbox.get().and_then(Weak::upgrade).expect("the mailbox");
      let sent = Mailbox::system_send(&mailbox, SystemMessage::Terminate);
      self.taken.lock().unwrap().insert(method, sent.is_ok());
    }
    self.sending.store(false, Ordering::SeqCst);
  }
}

impl MessageQueue for StopsItsActor {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.stop_the_actor("enqueue_classified");
    self.inner.enqueue_classified(envelope)
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> result::Result<(), Vec<Envelope>> {
    self.stop_the_actor("enqueue_first");
    self.inner.enqueue_first(envelopes)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.stop_the_actor("dequeue");
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.stop_the_actor("has_messages");
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.stop_the_actor("number_of_messages");
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.stop_the_actor("drain");
    self.inner.drain()
  }
}

// The gate is held around one of the calls: a router's head takes it for a
// normal message until it routes. `CheckedLocks` panics when a thread takes a
// lock that it holds.
#[test]
fn a_queue_stops_its_own_actor_from_every_method() {
  let manual = Arc::new(ManualExecutor::new(0, None, &CheckedLocks));
  let slot = Slot::default();
  let queue = Arc::new(StopsItsActor {
    inner: UnboundedQueue::new(&CheckedLocks),
    mailbox: Arc::clone(&slot),
    taken: Mutex::default(),
    sending: AtomicBool::new(false),
  });
  let mailbox = Arc::new(Mailbox::for_actor(
    Arc::clone(&queue) as Arc<dyn MessageQueue>,
    RunLimits::new(Throughput::new(5)),
    &CheckedLocks,
    Arc::downgrade(&manual),
    Mailbox::<Keeper>::recording_refused_route(),
  ));
  mailbox.put_back_cell(Box::new(Keeper::default()));
  slot.set(Arc::downgrade(&mailbox)).expect("set once");
  mailbox.mark_routing_head();

  assert!(mailbox.enqueue(envelope(2)).is_ok());
  assert!(Mailbox::send_first(&mailbox, vec![envelope(1)]).is_ok());
  assert_eq!(mailbox.number_of_messages(), 2);
  let run = ManualExecutor::pop_run(&manual).expect("the first system message schedules the actor");
  assert_eq!(run.run(&mut (), None).delivered, 2);
  let held = mailbox.close();

  assert_eq!(held.cell.expect("the run put the cell back").handled, [1, 2]);
  assert!(matches!(held.system.as_slice(), [SystemMessage::Terminate]), "the run asks for messages at its end");
  let taken = [
    ("dequeue", true),
    ("drain", false),
    ("enqueue_classified", true),
    ("enqueue_first", true),
    ("has_messages", true),
    ("number_of_messages", true),
  ];
  assert_eq!(*queue.taken.lock().unwrap(), BTreeMap::from(taken), "only the closed mailbox turns a message away");
}
