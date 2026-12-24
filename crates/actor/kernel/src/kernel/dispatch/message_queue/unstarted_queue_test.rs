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

//! Unit tests for [`UnstartedQueue`]'s re-entrant move and timeout behavior.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::time::Duration;
use std::sync::{mpsc, Mutex};
use std::thread;

use super::UnstartedQueue;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::dispatch::message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue, UnstartedOffer};
use crate::kernel::executor::NoOpBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::dilated;
use fraktor_actor_kernel_domain::actor::Address;

impl UnstartedQueue {
  pub(crate) fn with_push_timeout(mut self, timeout: Duration) -> Self {
    self.push_timeout = timeout;
    self
  }
}

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "unstarted-queue-test"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(NoOpBoundary));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

fn number(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a u32 message")
}

struct BlockingReal {
  inner: UnboundedQueue,
  entered: Mutex<Option<mpsc::Sender<()>>>,
  release: Mutex<mpsc::Receiver<()>>,
}

impl MessageQueue for BlockingReal {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    if let Some(tx) = self.entered.lock().unwrap().take() {
      let _ = tx.send(());
      let _ = self.release.lock().unwrap().recv();
    }
    self.inner.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }

  fn closes_on_drain(&self) -> bool {
    true
  }
}

#[test]
fn external_sender_times_out_while_move_holds_reentrant_lock() {
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let real: Arc<dyn MessageQueue> = Arc::new(BlockingReal {
    inner: UnboundedQueue::new(&SpinLockFactory),
    entered: Mutex::new(Some(entered_tx)),
    release: Mutex::new(release_rx),
  });
  let built = Arc::clone(&real);
  let unstarted = Arc::new(
    UnstartedQueue::new(Box::new(move || Arc::clone(&built)), &SpinLockFactory)
      .with_push_timeout(dilated(Duration::from_millis(50))),
  );
  assert!(unstarted.enqueue(envelope(1)).is_ok());

  let mover = {
    let unstarted = Arc::clone(&unstarted);
    thread::spawn(move || {
      unstarted.build_and_move(|| false, || false, |q, e| q.enqueue_classified(e), |_| {});
    })
  };
  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("move entered real queue");

  let timed_out = unstarted.enqueue_while_unstarted(unstarted.classify(envelope(2)), false);
  let UnstartedOffer::Closed(refused) = timed_out else {
    panic!("external sender must time out to dead letters when move holds lock past push_timeout");
  };
  assert_eq!(number(&refused), 2);

  // `drain()` never waits on `move_lock`.
  let drained = unstarted.drain();
  assert!(drained.is_empty());

  release_tx.send(()).unwrap();
  mover.join().unwrap();
}
