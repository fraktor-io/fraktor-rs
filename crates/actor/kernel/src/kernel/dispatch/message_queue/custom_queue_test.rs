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

//! When a queue of the user's goes, and who drops it.

use alloc::boxed::Box;
use core::{iter::from_fn, time::Duration};
use std::{sync::Mutex, thread, vec::Vec};

use super::CustomQueue;
use crate::kernel::{
  actor::actor_ref::ActorRef,
  dispatch::{
    mailbox::{Mailbox, MailboxCell, Next, Refused},
    message_queue::{ClassifiedEnvelope, MessageQueue, UnboundedQueue, UnstartedQueue},
    RunLimits, SystemMessage, Throughput,
  },
  message::{Envelope, Message},
  sync::{Arc, SetOnce, SpinLockFactory, Weak},
};

/// What a queue does in its `enqueue`, once the message is in it.
type InEnqueue = Box<dyn Fn() + Send + Sync>;

/// A queue that keeps its owner, and a mark that tells whether the queue is still there.
struct Keeper {
  _owner: ActorRef,
  _mark: Arc<()>,
  inner: UnboundedQueue,
  in_enqueue: Option<InEnqueue>,
}

impl MessageQueue for Keeper {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.inner.enqueue_classified(envelope)?;
    if let Some(in_enqueue) = &self.in_enqueue {
      in_enqueue();
    }
    Ok(())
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
    // Leaves the queue open, as a queue written for Pekko does.
    from_fn(|| self.inner.dequeue()).collect()
  }
}

/// The place of a [`Keeper`] that is still to be made, and what tells whether it is there.
fn keeper(in_enqueue: Option<InEnqueue>) -> (Arc<CustomQueue>, Arc<Mutex<Weak<()>>>) {
  let mark = Arc::new(Mutex::new(Weak::new()));
  let made = Arc::clone(&mark);
  let make = move |owner: &ActorRef| {
    let mark = Arc::new(());
    *made.lock().unwrap() = Arc::downgrade(&mark);
    let inner = UnboundedQueue::new(&SpinLockFactory);
    Arc::new(Keeper { _owner: owner.clone(), _mark: mark, inner, in_enqueue }) as Arc<dyn MessageQueue>
  };
  (Arc::new(CustomQueue::new(Box::new(make), None)), mark)
}

fn is_there(mark: &Mutex<Weak<()>>) -> bool {
  mark.lock().unwrap().upgrade().is_some()
}

fn envelope(number: u32) -> Envelope {
  Envelope::without_recipient(Message::new(number), ActorRef::ignore())
}

fn numbers(envelopes: &[Envelope]) -> Vec<u32> {
  envelopes.iter().map(|envelope| *envelope.message().downcast_ref::<u32>().expect("a number")).collect()
}

struct Quiet;

impl MailboxCell for Quiet {
  type Env<'a> = ();

  fn invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _envelope: Envelope) -> Next {
    Next::Continue
  }

  fn system_invoke(&mut self, _env: &mut (), _mailbox: &Mailbox<Self>, _message: SystemMessage) {}
}

fn mailbox_on(custom: &Arc<CustomQueue>) -> Arc<Mailbox<Quiet>> {
  let limits = RunLimits::new(Throughput::new(5));
  let mailbox =
    Mailbox::for_actor(Arc::new(Arc::clone(custom)), limits, Weak::new(), Arc::new(|_refused: Envelope, _| {}));
  Arc::new(mailbox.with_custom_queue(Some(Arc::clone(custom))))
}

#[test]
fn a_queue_that_nobody_is_in_goes_with_the_release() {
  let (custom, mark) = keeper(None);
  assert!(custom.is_vacant() && custom.enter().is_none(), "nobody has made it");
  custom.make(&ActorRef::ignore());
  assert!(!custom.is_vacant() && is_there(&mark));

  let released = custom.release();
  assert!(released.is_some() && custom.is_vacant() && is_there(&mark), "the closer drops it");
  drop(released);
  assert!(!is_there(&mark));
  assert!(custom.release().is_none(), "nobody gets it twice");
}

#[test]
fn a_released_queue_stays_until_the_last_caller_leaves() {
  let (custom, mark) = keeper(None);
  custom.make(&ActorRef::ignore());

  let outer = custom.enter().expect("the queue is there");
  assert!(custom.release().is_none(), "somebody is inside");
  let inner = custom.enter().expect("a call out of the queue comes back in");
  drop(outer);
  assert!(is_there(&mark), "one is still inside");
  drop(inner);
  assert!(!is_there(&mark) && custom.enter().is_none());
}

#[test]
fn close_releases_the_maker_before_the_guardian_builds_the_queue() {
  let (custom, mark) = keeper(None);
  let captured = Arc::downgrade(&mark);
  drop(mark);
  let mailbox = mailbox_on(&custom);
  assert!(captured.upgrade().is_some());
  drop(mailbox.close());
  assert!(captured.upgrade().is_none(), "the closed mailbox still holds the unused maker");
  custom.make(&ActorRef::ignore());
  assert!(custom.is_vacant());
}

#[test]
fn a_queue_released_during_creation_goes_at_once() {
  let queue = Arc::new(UnboundedQueue::new(&SpinLockFactory));
  let retained = Arc::downgrade(&queue);
  let custom = Arc::new_cyclic(|weak: &Weak<CustomQueue>| {
    let weak = weak.clone();
    let make = move |_: &ActorRef| {
      assert!(weak.upgrade().unwrap().release().is_none());
      queue as Arc<dyn MessageQueue>
    };
    CustomQueue::new(Box::new(make), None)
  });
  custom.make(&ActorRef::ignore());
  assert!(retained.upgrade().is_none() && custom.is_vacant());
}

#[test]
fn a_queue_that_is_gone_holds_nothing_and_takes_nothing() {
  let (custom, _) = keeper(None);
  custom.make(&ActorRef::ignore());
  assert!(custom.enqueue(envelope(1)).is_ok());
  drop(custom.release());

  assert_eq!(numbers(&[custom.enqueue(envelope(2)).unwrap_err()]), [2]);
  assert_eq!(numbers(&custom.enqueue_first(Vec::from([envelope(3), envelope(4)])).unwrap_err()), [3, 4]);
  assert_eq!(numbers(&[custom.enqueue_classified(custom.classify(envelope(5))).unwrap_err()]), [5]);
  assert!(!custom.has_messages() && !custom.has_own_messages() && custom.dequeue().is_none());
  assert!(custom.number_of_messages() == 0 && custom.drain().is_empty() && custom.closes_on_drain());
  let mut spent = Duration::ZERO;
  assert!(!custom.wait_for_room(&mut spent) && spent.is_zero());
}

#[test]
fn the_release_takes_every_caller_on_every_thread_into_account() {
  for _ in 0..200 {
    let (custom, mark) = keeper(None);
    custom.make(&ActorRef::ignore());
    thread::scope(|scope| {
      for _ in 0..3 {
        scope.spawn(|| (0..20).for_each(|number| drop(custom.enqueue(envelope(number)))));
      }
      scope.spawn(|| drop(custom.release()));
    });
    assert!(!is_there(&mark) && custom.is_vacant());
  }
}

#[test]
fn the_close_of_a_mailbox_lets_go_of_the_owner_that_the_queue_keeps() {
  let (custom, mark) = keeper(None);
  let mailbox = mailbox_on(&custom);
  assert!(mailbox.awaits_queue());
  assert!(mailbox.make_queue(&ActorRef::ignore()).is_ok() && !mailbox.awaits_queue());
  mailbox.enqueue(envelope(1)).unwrap_or_else(|_| panic!("the queue takes it"));

  let drain = mailbox.close();
  assert_eq!(numbers(&drain.messages), [1]);
  assert!(is_there(&mark), "the caller routes what the mailbox held before the queue goes");
  drop(drain);
  assert!(!is_there(&mark) && !mailbox.awaits_queue(), "a closed mailbox waits for no queue");
  let Err(Refused::Closed(refused)) = mailbox.enqueue(envelope(2)) else { panic!("a closed mailbox takes nothing") };
  assert_eq!(numbers(&[refused]), [2]);
}

#[test]
fn a_queue_factory_that_throws_leaves_a_closed_mailbox() {
  let custom = Arc::new(CustomQueue::new(Box::new(|_: &ActorRef| panic!("no queue")), None));
  let mailbox = mailbox_on(&custom);

  let thrown = mailbox.make_queue(&ActorRef::ignore()).expect_err("the factory throws");
  assert_eq!(thrown.downcast_ref::<&str>(), Some(&"no queue"));
  assert!(mailbox.is_closed() && custom.is_vacant());
}

/// The queue closes its own mailbox from its `enqueue`, after it took the message. The
/// sender further out finds the message late, and only then does the queue go.
#[test]
fn a_queue_that_closes_its_own_mailbox_loses_nothing() {
  let own = Arc::new(SetOnce::<Weak<Mailbox<Quiet>>>::new());
  let (closer, drained) = (Arc::clone(&own), Arc::new(Mutex::new(Vec::new())));
  let in_close = Arc::clone(&drained);
  let (custom, mark) = keeper(Some(Box::new(move || {
    let mailbox = closer.get().and_then(Weak::upgrade).expect("the mailbox");
    let drain = mailbox.close();
    assert!(drain.queue.is_none(), "the sender is still inside");
    in_close.lock().unwrap().extend(numbers(&drain.messages));
  })));
  let mailbox = mailbox_on(&custom);
  drop(own.set(Box::new(Arc::downgrade(&mailbox))));
  assert!(mailbox.make_queue(&ActorRef::ignore()).is_ok());

  assert!(mailbox.enqueue(envelope(1)).is_ok());
  assert_eq!(*drained.lock().unwrap(), [1], "the close took it");
  assert!(!is_there(&mark), "the sender was the last one out");
}

/// The mailbox closes while a sender has put its message on a queue that leaves its
/// drain open. The sender takes the message back out before the queue goes.
#[test]
fn a_message_that_comes_after_the_last_drain_is_not_lost_with_the_queue() {
  struct Late(Mutex<Vec<Envelope>>, InEnqueue);

  impl MessageQueue for Late {
    fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
      (self.1)();
      self.0.lock().unwrap().push(envelope.into_envelope());
      Ok(())
    }

    fn dequeue(&self) -> Option<Envelope> {
      self.0.lock().unwrap().pop()
    }

    fn has_messages(&self) -> bool {
      !self.0.lock().unwrap().is_empty()
    }

    fn number_of_messages(&self) -> usize {
      self.0.lock().unwrap().len()
    }

    fn drain(&self) -> Vec<Envelope> {
      self.0.lock().unwrap().drain(..).collect()
    }
  }

  let own = Arc::new(SetOnce::<Weak<Mailbox<Quiet>>>::new());
  let closer = Arc::clone(&own);
  let make = move |_: &ActorRef| {
    let closer = Arc::clone(&closer);
    let close = Box::new(move || drop(closer.get().and_then(Weak::upgrade).expect("the mailbox").close()));
    Arc::new(Late(Mutex::default(), close)) as Arc<dyn MessageQueue>
  };
  let custom = Arc::new(CustomQueue::new(Box::new(make), None));
  let mailbox = mailbox_on(&custom);
  drop(own.set(Box::new(Arc::downgrade(&mailbox))));
  assert!(mailbox.make_queue(&ActorRef::ignore()).is_ok());

  let Err(Refused::Late(late)) = mailbox.enqueue(envelope(7)) else { panic!("the sender finds its message") };
  assert_eq!(numbers(&late), [7]);
  assert!(custom.is_vacant());
}

#[test]
fn an_attached_actor_gets_its_queue_with_its_owner_when_it_starts() {
  let (custom, mark) = keeper(None);
  let unstarted = Arc::new(UnstartedQueue::custom(Arc::clone(&custom), &SpinLockFactory));
  let limits = RunLimits::new(Throughput::new(5));
  let mailbox = Mailbox::<Quiet>::for_actor(
    Arc::new(Arc::clone(&unstarted)),
    limits,
    Weak::new(),
    Arc::new(|_refused: Envelope, _| {}),
  )
  .with_custom_queue(Some(Arc::clone(&custom)))
  .with_unstarted_queue(unstarted);
  let mailbox = Arc::new(mailbox);
  assert!(mailbox.make_queue(&ActorRef::ignore()).is_ok() && custom.is_vacant(), "its guardian makes it");
  assert!(!mailbox.awaits_queue(), "it keeps what it is sent meanwhile");
  mailbox.enqueue(envelope(1)).unwrap_or_else(|_| panic!("the mailbox keeps it"));

  assert!(mailbox
    .build_unstarted_queue(&ActorRef::ignore(), |_| panic!("nothing is refused"), |_| {})
    .creation_failure
    .is_none());
  assert!(is_there(&mark) && custom.number_of_messages() == 1);
  assert_eq!(numbers(&mailbox.close().messages), [1]);
  assert!(!is_there(&mark));
}
