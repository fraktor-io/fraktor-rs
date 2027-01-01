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
use alloc::string::String;
use alloc::vec::Vec;
use core::{
  cell::{Cell, RefCell},
  hint,
  time::Duration,
};
use std::panic::resume_unwind;
use std::sync::{mpsc, Mutex};
use std::thread;

use portable_atomic::{AtomicBool, Ordering};

use super::UnstartedQueue;
use crate::kernel::actor::actor_path::{ActorPath, RootActorPath};
use crate::kernel::actor::actor_ref::next_actor_ref;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::dispatch::mailbox::Refused;
use crate::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, MessagePriority, MessageQueue, UnboundedQueue, UnstartedOffer,
};
use crate::kernel::execution_host::describe_panic_payload;
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::message::{Envelope, Message};
use crate::kernel::sync::{Arc, SpinLockFactory};
use crate::kernel::tests::{dilated, finishes_within, on_a_host_that_answers_usize_max, Moved, SectionLocks};
use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::PanicPayload;

// Replays the sends beside a move on a host that answers `Some(usize::MAX)` (#2456).
mod unstarted_queue_sentinel_mbt_test;

impl UnstartedQueue {
  pub(crate) fn without_blocking_host(mut self) -> Self {
    self.can_block = false;
    self
  }

  /// Keeps `envelope` as one that comes while the move runs on a host that cannot block.
  pub(crate) fn keep_late(&self, envelope: Envelope) {
    self.moving.store(true, Ordering::SeqCst);
    let kept = self.enqueue_while_unstarted(self.classify(envelope), true);
    assert!(matches!(kept, UnstartedOffer::Accepted), "the queue keeps what comes during a move");
  }

  /// Builds the real queue and moves what was kept into it at once.
  pub(crate) fn build_and_move(
    &self,
    owner: &ActorRef,
    mailbox_is_closed: impl Fn() -> bool,
    mailbox_is_drained: impl Fn() -> bool,
    put: impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope>,
    refused: impl FnMut(Refused),
    failed: impl FnMut(PanicPayload),
  ) -> Moved {
    let creation_failure = self.build(owner);
    Moved::new(creation_failure, self.move_kept(mailbox_is_closed, mailbox_is_drained, put, || {}, refused, failed))
  }
}

fn envelope(value: u32) -> Envelope {
  let root = RootActorPath::new(Address::new("fraktor", "unstarted-queue-test"));
  let actor = next_actor_ref(ActorPath::from_root(root), Arc::new(FunctionBoundary::ignoring()));
  Envelope::new(actor.clone(), Message::new(value), actor)
}

fn number(envelope: &Envelope) -> u32 {
  *envelope.message().downcast_ref::<u32>().expect("a u32 message")
}

/// Looks at the two places of the start themselves. A settled queue asks the
/// real queue alone, so its count says nothing about them.
fn assert_nothing_kept(queue: &UnstartedQueue, when: &str) {
  assert!(!queue.buffer.has_messages(), "{when}: `buffer` keeps a message");
  assert!(queue.late.with(|late| late.is_empty()), "{when}: `late` keeps a message");
}

/// The name of a case and how it makes its queue with the given locks.
type NamedQueue = (&'static str, fn(&SectionLocks) -> UnstartedQueue);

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
      unstarted.build_and_move(&ActorRef::ignore(), || false, || false, |q, e| q.enqueue_classified(e), |_| {}, |_| {});
    })
  };
  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("move entered real queue");

  let timed_out = unstarted.enqueue_while_unstarted(unstarted.classify(envelope(2)), false);
  let UnstartedOffer::TimedOut(refused) = timed_out else {
    panic!("external sender must time out to dead letters when move holds lock past push_timeout");
  };
  assert_eq!(number(&refused), 2);

  // `drain()` never waits on `move_lock`.
  let drained = unstarted.drain();
  assert!(drained.is_empty());

  release_tx.send(()).unwrap();
  mover.join().unwrap();
}

struct PanickingReal {
  inner: UnboundedQueue,
  panic_once: AtomicBool,
  entered: Mutex<Option<mpsc::Sender<()>>>,
  release: Mutex<Option<mpsc::Receiver<()>>>,
  close_before_panic: Option<Arc<AtomicBool>>,
}

impl PanickingReal {
  fn new(entered: Option<mpsc::Sender<()>>, release: Option<mpsc::Receiver<()>>) -> Self {
    Self {
      inner: UnboundedQueue::new(&SpinLockFactory),
      panic_once: AtomicBool::new(true),
      entered: Mutex::new(entered),
      release: Mutex::new(release),
      close_before_panic: None,
    }
  }
}

impl MessageQueue for PanickingReal {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    if self.panic_once.swap(false, Ordering::AcqRel) {
      if let Some(tx) = self.entered.lock().unwrap().take() {
        tx.send(()).expect("signal move entered put");
      }
      if let Some(rx) = self.release.lock().unwrap().take() {
        rx.recv().expect("wait for test release");
      }
      if let Some(closed) = &self.close_before_panic {
        closed.store(true, Ordering::SeqCst);
      }
      panic!("simulated custom queue enqueue unwind");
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
fn non_blocking_shared_early_drain_refuses_send_without_spinning() {
  finishes_within(dilated(Duration::from_secs(2)), "early-drained shared non-blocking enqueue", || {
    let team_queue: Arc<dyn MessageQueue> = Arc::new(UnboundedQueue::new(&SpinLockFactory));
    let unstarted = UnstartedQueue::shared(Arc::clone(&team_queue), &SpinLockFactory).without_blocking_host();
    assert!(unstarted.enqueue(envelope(1)).is_ok());

    let drained = unstarted.drain();
    assert_eq!(drained.iter().map(number).collect::<Vec<_>>(), [1]);

    let offer = unstarted.enqueue_while_unstarted(unstarted.classify(envelope(2)), false);
    let UnstartedOffer::Closed(refused) = offer else {
      panic!("early-drained shared queue must refuse sends before build_and_move");
    };
    assert_eq!(number(&refused), 2);

    assert!(unstarted
      .build_and_move(&ActorRef::ignore(), || false, || false, |q, e| q.enqueue_classified(e), |_| {}, |_| {})
      .creation_failure
      .is_none());
    assert!(unstarted.is_settled());

    let after = unstarted.enqueue_while_unstarted(unstarted.classify(envelope(3)), true);
    let UnstartedOffer::Settled(classified) = after else {
      panic!("shared queue must settle onto team queue once build_and_move finishes");
    };
    assert_eq!(number(&classified.into_envelope()), 3);
  });
}

#[test]
fn non_blocking_move_drains_late_sends_in_order_and_settles() {
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let real: Arc<dyn MessageQueue> = Arc::new(BlockingReal {
    inner: UnboundedQueue::new(&SpinLockFactory),
    entered: Mutex::new(Some(entered_tx)),
    release: Mutex::new(release_rx),
  });
  let built = Arc::clone(&real);
  let unstarted =
    Arc::new(UnstartedQueue::new(Box::new(move || Arc::clone(&built)), &SpinLockFactory).without_blocking_host());
  assert!(unstarted.enqueue(envelope(1)).is_ok());

  let mover = {
    let unstarted = Arc::clone(&unstarted);
    thread::spawn(move || {
      unstarted.build_and_move(&ActorRef::ignore(), || false, || false, |q, e| q.enqueue_classified(e), |_| {}, |_| {});
    })
  };
  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("move entered real queue");

  assert!(matches!(unstarted.enqueue_while_unstarted(unstarted.classify(envelope(2)), true), UnstartedOffer::Accepted));
  assert!(matches!(unstarted.enqueue_while_unstarted(unstarted.classify(envelope(3)), true), UnstartedOffer::Accepted));

  release_tx.send(()).unwrap();
  mover.join().unwrap();

  assert!(unstarted.is_settled());
  assert!(!unstarted.moving.load(Ordering::Acquire));
  assert_eq!(real.drain().iter().map(number).collect::<Vec<_>>(), [1, 2, 3]);
  let after = unstarted.enqueue_while_unstarted(unstarted.classify(envelope(4)), true);
  let UnstartedOffer::Settled(classified) = after else {
    panic!("settled non-blocking queue must forward straight to real queue");
  };
  assert_eq!(number(&classified.into_envelope()), 4);
}

#[test]
fn non_blocking_enqueue_preserves_priority_when_racing_move_settle() {
  let expected_priority = MessagePriority::new(7);
  for _ in 0..2_000 {
    let real: Arc<dyn MessageQueue> = Arc::new(UnboundedQueue::new(&SpinLockFactory));
    let built = Arc::clone(&real);
    let unstarted =
      Arc::new(UnstartedQueue::new(Box::new(move || Arc::clone(&built)), &SpinLockFactory).without_blocking_host());
    let ready = Arc::new(AtomicBool::new(false));
    let go = Arc::new(AtomicBool::new(false));

    let sender = {
      let unstarted = Arc::clone(&unstarted);
      let ready = Arc::clone(&ready);
      let go = Arc::clone(&go);
      thread::spawn(move || {
        ready.store(true, Ordering::Release);
        while !go.load(Ordering::Acquire) {
          hint::spin_loop();
        }
        loop {
          match unstarted.enqueue_while_unstarted(ClassifiedEnvelope::new(envelope(42), expected_priority), true) {
            | UnstartedOffer::Accepted => {},
            | UnstartedOffer::Settled(classified) => {
              assert_eq!(classified.priority(), expected_priority, "real-queue priority must survive buffer retry");
              break;
            },
            | UnstartedOffer::Closed(_) | UnstartedOffer::TimedOut(_) => {
              panic!("open non-blocking queue must not refuse sends")
            },
            | UnstartedOffer::Repointed(_) => panic!("pointed_before=true must not request repoint"),
          }
        }
      })
    };

    while !ready.load(Ordering::Acquire) {
      hint::spin_loop();
    }
    go.store(true, Ordering::Release);
    unstarted.build_and_move(&ActorRef::ignore(), || false, || false, |q, e| q.enqueue_classified(e), |_| {}, |_| {});
    sender.join().unwrap();
  }
}

#[test]
fn a_blocking_move_that_breaks_off_settles_queue_and_wakes_external_sender() {
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let real: Arc<dyn MessageQueue> = Arc::new(PanickingReal::new(Some(entered_tx), Some(release_rx)));
  let built = Arc::clone(&real);
  let unstarted = Arc::new(
    UnstartedQueue::new(Box::new(move || Arc::clone(&built)), &SpinLockFactory)
      .with_push_timeout(dilated(Duration::from_secs(5))),
  );
  assert!(unstarted.enqueue(envelope(1)).is_ok());
  assert!(unstarted.enqueue(envelope(2)).is_ok());

  let mover = {
    let unstarted = Arc::clone(&unstarted);
    thread::spawn(move || {
      let mut refused = Vec::new();
      let refuse = |kept: Refused| refused.push(number(&kept.into_one()));
      let moved = unstarted.build_and_move(
        &ActorRef::ignore(),
        || false,
        || false,
        |q, e| q.enqueue_classified(e),
        refuse,
        |thrown| resume_unwind(thrown),
      );
      (moved.broken_by.is_some(), refused)
    })
  };
  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("move entered put");

  let external = {
    let unstarted = Arc::clone(&unstarted);
    thread::spawn(move || unstarted.enqueue_while_unstarted(unstarted.classify(envelope(3)), false))
  };

  release_tx.send(()).unwrap();
  let (unwound, refused) = mover.join().unwrap();
  assert!(unwound, "the panic of a report comes back to the caller");
  assert!(unstarted.is_settled(), "a move that breaks off must still settle onto real queue");
  assert_eq!(refused, Vec::<u32>::new(), "nobody gets what lies behind the report");
  assert_nothing_kept(&unstarted, "after the unwind");

  let UnstartedOffer::Repointed(repointed) = external.join().unwrap() else {
    panic!("external sender must wake and repoint onto settled real queue");
  };
  assert_eq!(number(&repointed), 3);

  assert!(unstarted.enqueue(envelope(4)).is_ok());
  assert_eq!(real.dequeue().map(|env| number(&env)), Some(4));
}

#[test]
fn a_non_blocking_move_that_breaks_off_settles_queue_and_clears_moving() {
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let real: Arc<dyn MessageQueue> = Arc::new(PanickingReal::new(Some(entered_tx), Some(release_rx)));
  let built = Arc::clone(&real);
  let unstarted =
    Arc::new(UnstartedQueue::new(Box::new(move || Arc::clone(&built)), &SpinLockFactory).without_blocking_host());
  assert!(unstarted.enqueue(envelope(1)).is_ok());
  assert!(unstarted.enqueue(envelope(2)).is_ok());

  let mover = {
    let unstarted = Arc::clone(&unstarted);
    thread::spawn(move || {
      let mut refused = Vec::new();
      let refuse = |kept: Refused| refused.push(number(&kept.into_one()));
      let moved = unstarted.build_and_move(
        &ActorRef::ignore(),
        || false,
        || false,
        |q, e| q.enqueue_classified(e),
        refuse,
        |thrown| resume_unwind(thrown),
      );
      (moved.broken_by.is_some(), refused)
    })
  };
  entered_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("move entered put");

  assert!(matches!(unstarted.enqueue_while_unstarted(unstarted.classify(envelope(3)), true), UnstartedOffer::Accepted));

  release_tx.send(()).unwrap();
  let (unwound, refused) = mover.join().unwrap();
  assert!(unwound, "the panic of a report comes back to the caller");
  assert!(unstarted.is_settled(), "a non-blocking move that breaks off must still settle");
  assert!(!unstarted.moving.load(Ordering::Acquire), "non-blocking unwind must clear moving flag");
  assert_eq!(refused, Vec::<u32>::new(), "nobody gets what lies behind the report");
  assert_nothing_kept(&unstarted, "after the unwind");

  assert!(unstarted.enqueue(envelope(4)).is_ok());
  assert_eq!(real.dequeue().map(|env| number(&env)), Some(4));
}

#[test]
fn a_move_that_breaks_off_while_closed_marks_closed_without_settling() {
  for blocking in [true, false] {
    let mailbox_closed = Arc::new(AtomicBool::new(false));
    let mut panicking = PanickingReal::new(None, None);
    panicking.close_before_panic = Some(Arc::clone(&mailbox_closed));
    let real: Arc<dyn MessageQueue> = Arc::new(panicking);
    let built = Arc::clone(&real);
    let mut queue = UnstartedQueue::new(Box::new(move || Arc::clone(&built)), &SpinLockFactory);
    if !blocking {
      queue = queue.without_blocking_host();
    }
    assert!(queue.enqueue(envelope(1)).is_ok());
    assert!(queue.enqueue(envelope(2)).is_ok());

    let moved = queue.build_and_move(
      &ActorRef::ignore(),
      || mailbox_closed.load(Ordering::SeqCst),
      || false,
      |q, e| q.enqueue_classified(e),
      |_| {},
      |thrown| resume_unwind(thrown),
    );
    assert!(moved.broken_by.is_some());
    assert!(!queue.is_settled(), "closed mailbox must not settle on unwind (blocking={blocking})");
    assert!(queue.is_closed_for_owner(), "closed mailbox must mark closed on unwind (blocking={blocking})");
    assert!(!queue.moving.load(Ordering::Acquire), "moving flag must clear on unwind (blocking={blocking})");
    assert_eq!(queue.number_of_messages(), 0, "no envelope may remain after closed unwind (blocking={blocking})");

    let offer = queue.enqueue_while_unstarted(queue.classify(envelope(3)), true);
    let UnstartedOffer::Closed(refused) = offer else {
      panic!("closed queue must refuse sends after unwind (blocking={blocking})");
    };
    assert_eq!(number(&refused), 3);
  }
}

struct PanickingClassifyReal {
  inner: UnboundedQueue,
  bad_value: u32,
}

impl MessageQueue for PanickingClassifyReal {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    assert!(envelope.message().downcast_ref::<u32>() != Some(&self.bad_value), "classify boom for {}", self.bad_value);
    self.inner.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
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
fn classify_panic_surfaces_payload_and_migrates_remaining_envelopes() {
  for blocking in [true, false] {
    let real: Arc<dyn MessageQueue> =
      Arc::new(PanickingClassifyReal { inner: UnboundedQueue::new(&SpinLockFactory), bad_value: 2 });
    let built = Arc::clone(&real);
    let mut queue = UnstartedQueue::new(Box::new(move || Arc::clone(&built)), &SpinLockFactory);
    if !blocking {
      queue = queue.without_blocking_host();
    }
    assert!(queue.enqueue(envelope(1)).is_ok());
    assert!(queue.enqueue(envelope(2)).is_ok());
    assert!(queue.enqueue(envelope(3)).is_ok());

    let mut classify_errors = Vec::new();
    let moved = queue.build_and_move(
      &ActorRef::ignore(),
      || false,
      || false,
      |q, e| q.enqueue_classified(e),
      |_| panic!("valid envelopes must not be refused"),
      |payload| {
        let (_, message) = describe_panic_payload(payload.as_ref());
        classify_errors.push(message.unwrap_or_default());
      },
    );
    assert!(moved.creation_failure.is_none(), "classify panic is not a factory failure (blocking={blocking})");
    assert!(queue.is_settled(), "queue must settle after classify panic (blocking={blocking})");
    assert_eq!(classify_errors, ["classify boom for 2"], "classify panic must be surfaced (blocking={blocking})");
    assert_eq!(
      real.drain().iter().map(number).collect::<Vec<_>>(),
      [1, 3],
      "remaining envelopes must finish migrating in order (blocking={blocking})"
    );
  }
}

/// What a move reported to its caller, in the order of the calls.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Reported {
  Refused(u32),
  Failed(String),
}

fn failed(text: &str) -> Reported {
  Reported::Failed(String::from(text))
}

/// Moves 1 to 4 to a queue whose `classify` panics for 2, with `put`, and
/// returns what was reported and the text of the panic that came back. The report
/// `panics_at` panics after it was noted.
fn reports_of_move(
  blocking: bool,
  put: impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope>,
  panics_at: Option<Reported>,
) -> (Vec<Reported>, Option<String>) {
  let real: Arc<dyn MessageQueue> =
    Arc::new(PanickingClassifyReal { inner: UnboundedQueue::new(&SpinLockFactory), bad_value: 2 });
  let mut queue = UnstartedQueue::new(Box::new(move || Arc::clone(&real)), &SpinLockFactory);
  if !blocking {
    queue = queue.without_blocking_host();
  }
  for value in 1..=4 {
    assert!(queue.enqueue(envelope(value)).is_ok());
  }
  let reports = RefCell::new(Vec::new());
  let note = |reported: Reported| {
    reports.borrow_mut().push(reported.clone());
    assert!(panics_at.as_ref() != Some(&reported), "report boom");
  };
  let moved = queue.build_and_move(
    &ActorRef::ignore(),
    || false,
    || false,
    put,
    |refused| note(Reported::Refused(number(&refused.into_one()))),
    |payload| note(Reported::Failed(describe_panic_payload(payload.as_ref()).1.unwrap_or_default())),
  );
  assert!(queue.is_settled(), "the real queue takes over (blocking={blocking})");
  assert_nothing_kept(&queue, "after the move");
  let thrown = moved.broken_by.as_ref().and_then(|payload| describe_panic_payload(payload.as_ref()).1);
  (reports.into_inner(), thrown)
}

/// Refuses every envelope, and panics for 3 instead when it `panics`.
fn refusing(panics: bool) -> impl Fn(&dyn MessageQueue, ClassifiedEnvelope) -> Result<(), Envelope> {
  move |_, classified| {
    let envelope = classified.into_envelope();
    assert!(!panics || number(&envelope) != 3, "put boom for 3");
    Err(envelope)
  }
}

/// Pekko forwards one kept envelope after the other
/// (`RepointableActorRef.scala:242-246`), so a dead letter and a swallowed
/// send failure come out in the order of the envelopes.
#[test]
fn move_reports_refusals_and_classify_panics_in_envelope_order() {
  for blocking in [true, false] {
    let (reports, thrown) = reports_of_move(blocking, refusing(false), None);
    assert_eq!(thrown, None, "blocking={blocking}");
    let expected = [Reported::Refused(1), failed("classify boom for 2"), Reported::Refused(3), Reported::Refused(4)];
    assert_eq!(reports, expected, "blocking={blocking}");
  }
}

/// `put` runs inside the `try` of its send as `classify` does
/// (`dungeon/Dispatch.scala:172-179`), so its panic costs one envelope (#4012).
#[test]
fn a_panic_of_put_is_a_failed_send_and_the_move_goes_on() {
  for blocking in [true, false] {
    let (reports, thrown) = reports_of_move(blocking, refusing(true), None);
    assert_eq!(thrown, None, "blocking={blocking}");
    let expected =
      [Reported::Refused(1), failed("classify boom for 2"), failed("put boom for 3"), Reported::Refused(4)];
    assert_eq!(reports, expected, "blocking={blocking}");
  }
}

/// The dead letters get a refused envelope inside the `try` of its send as well
/// (`dispatch/Mailboxes.scala:54-55`).
#[test]
fn a_panic_of_the_dead_letters_is_a_failed_send_and_the_move_goes_on() {
  for blocking in [true, false] {
    let (reports, thrown) = reports_of_move(blocking, refusing(false), Some(Reported::Refused(1)));
    assert_eq!(thrown, None, "blocking={blocking}");
    let expected = [
      Reported::Refused(1),
      failed("report boom"),
      failed("classify boom for 2"),
      Reported::Refused(3),
      Reported::Refused(4),
    ];
    assert_eq!(reports, expected, "blocking={blocking}");
  }
}

/// A report that panics leaves the loop of `replaceWith`, and nobody gets the
/// envelopes behind it (`RepointableActorRef.scala:241-249`, #4012).
#[test]
fn a_report_that_panics_ends_the_move() {
  for blocking in [true, false] {
    let at = failed("put boom for 3");
    let (reports, thrown) = reports_of_move(blocking, refusing(true), Some(at.clone()));
    assert_eq!(thrown.as_deref(), Some("report boom"), "blocking={blocking}");
    assert_eq!(reports, [Reported::Refused(1), failed("classify boom for 2"), at], "blocking={blocking}");
  }
}

/// The cell has its failed `Create` before `replaceWith` sends anything
/// (`RepointableActorRef.scala:115-131`), so a report that panics then is a failure of its
/// own beside the one of the queue factory.
#[test]
fn a_report_that_panics_does_not_take_the_place_of_the_failed_creation() {
  for blocking in [true, false] {
    let mut queue = UnstartedQueue::new(Box::new(|| resume_unwind(Box::new("no queue"))), &SpinLockFactory);
    if !blocking {
      queue = queue.without_blocking_host();
    }
    assert!(queue.enqueue(envelope(1)).is_ok());
    let moved = queue.build_and_move(
      &ActorRef::ignore(),
      || true,
      || false,
      |_, _| panic!("a closed mailbox takes nothing"),
      |_| resume_unwind(Box::new("the dead letters panic")),
      |_| resume_unwind(Box::new("the report panics")),
    );
    let texts = [moved.creation_failure, moved.broken_by]
      .map(|payload| payload.as_ref().and_then(|payload| describe_panic_payload(payload.as_ref()).1));
    assert_eq!(texts, [Some("no queue".into()), Some("the report panics".into())], "blocking={blocking}");
  }
}

#[test]
fn unstarted_classify_panic_reports_failed_send_error_on_event_stream() {
  use alloc::vec;
  use core::any::Any;
  use fraktor_actor_port::sync::LockFactory;

  use crate::kernel::{
    actor::{
      actor_system::ActorSystem,
      dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
      logging::{EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup},
      setup::ActorSystemSetup,
      supervision::ActorError,
      Actor, ActorContext, Props,
    },
    dispatch::message_queue::MessageQueueFactory,
    tests::ChannelBoundary,
  };

  struct PanickingClassifyFactory;
  impl MessageQueueFactory for PanickingClassifyFactory {
    fn create_queue(
      &self,
      _owner: Option<&ActorRef>,
      _system: Option<&WeakActorSystem>,
      locks: &dyn LockFactory,
    ) -> Arc<dyn MessageQueue> {
      Arc::new(PanickingClassifyReal { inner: UnboundedQueue::new(locks), bad_value: 2 })
    }
  }

  struct CollectorActor {
    seen: Arc<Mutex<Vec<u32>>>,
  }
  impl Actor for CollectorActor {
    fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(v) = message.downcast_ref::<u32>() {
        self.seen.lock().unwrap().push(*v);
      }
      Ok(())
    }
  }

  type RecordedError = (Option<String>, Option<String>);

  struct ErrorRecorder {
    errors: Arc<Mutex<Vec<RecordedError>>>,
  }
  impl EventSink for ErrorRecorder {
    fn publish(&self, event: &dyn LogEvent) {
      if event.level() == LogLevel::Error {
        self.errors.lock().unwrap().push((event.message().map(String::from), event.cause_message().map(String::from)));
      }
    }

    fn as_any(&self) -> &(dyn Any + Send + Sync) {
      self
    }
  }

  let mut dispatch_settings = DispatchSettings::new();
  dispatch_settings.set_mailbox_kind(
    "panicking-classify-mailbox",
    MailboxKind::Custom(Arc::new(PanickingClassifyFactory), MailboxSemantics::Unbounded),
  );
  let setup = ActorSystemSetup::empty()
    .with_setup(dispatch_settings)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let mut system = ActorSystem::with_setup("UnstartedClassifyPanic", Arc::new(ChannelBoundary::new()), setup);

  let errors = Arc::new(Mutex::new(Vec::new()));
  system.set_event_sink(Arc::new(ErrorRecorder { errors: Arc::clone(&errors) }));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let child = system.actor_of(
    Props::new({
      let seen = Arc::clone(&seen);
      move || CollectorActor { seen: Arc::clone(&seen) }
    })
    .with_mailbox("panicking-classify-mailbox"),
  );

  // Send three messages while the child is still attached (UnstartedQueue),
  // before `/user` processes `Supervise` and builds the custom mailbox queue.
  child.tell(1_u32, child.no_sender());
  child.tell(2_u32, child.no_sender());
  child.tell(3_u32, child.no_sender());
  system.run_until_idle();

  assert_eq!(*seen.lock().unwrap(), [1, 3], "remaining pre-start messages must still be delivered");
  let recorded = errors.lock().unwrap();
  assert!(
    recorded.iter().any(|(msg, cause)| {
      msg.as_deref() == Some("swallowing exception during message send")
        && cause.as_deref() == Some("classify boom for 2")
    }),
    "classify panic during unstarted migration must report a failed-send Error, got: {recorded:?}"
  );
  drop(recorded);
  drop(system.terminate());
}

/// A look asks the real queue alone once that has taken over, as Pekko's
/// `underlying` is the real cell then (`RepointableActorRef.scala:70`,
/// `:247-249`). Before #2945 it took two locks of the start for good.
#[test]
fn a_look_after_the_takeover_takes_no_lock_of_the_start() {
  fn real() -> Arc<dyn MessageQueue> {
    Arc::new(UnboundedQueue::new(&SpinLockFactory))
  }
  let queues: [NamedQueue; 4] = [
    ("a host that can block", |locks| UnstartedQueue::new(Box::new(real), locks)),
    ("a host that cannot block", |locks| UnstartedQueue::new(Box::new(real), locks).without_blocking_host()),
    ("a balancing team", |locks| UnstartedQueue::shared(real(), locks)),
    ("a factory that throws", |locks| UnstartedQueue::new(Box::new(|| resume_unwind(Box::new("throws"))), locks)),
  ];
  for (name, queue) in queues {
    let locks = SectionLocks::default();
    let queue = queue(&locks);
    let look = || (queue.has_messages(), queue.has_own_messages(), queue.number_of_messages());
    assert!(queue.enqueue(envelope(1)).is_ok(), "{name}: the queue keeps a message");
    assert_eq!(look(), (true, true, 1), "{name}: before the takeover");
    drop(queue.build_and_move(
      &ActorRef::ignore(),
      || false,
      || false,
      |real, kept| real.enqueue_classified(kept),
      |_| {},
      |_| {},
    ));
    let sections = locks.count();
    assert_eq!(look(), (true, true, 1), "{name}: after the takeover");
    assert_eq!(queue.dequeue().as_ref().map(number), Some(1), "{name}: the real queue has the message");
    assert_eq!(look(), (false, false, 0), "{name}: with nothing left");
    assert_eq!(locks.count(), sections, "{name}: the locks of the start");
  }

  // A move that breaks off at a report takes over as well. Message 4 comes during the
  // move, so it is in `late` on a host that cannot block.
  for (name, queue) in [queues[0], queues[1]] {
    let locks = SectionLocks::default();
    let queue = queue(&locks);
    let look = || (queue.has_messages(), queue.has_own_messages(), queue.number_of_messages());
    for value in 1..=3 {
      assert!(queue.enqueue(envelope(value)).is_ok(), "{name}: the queue keeps message {value}");
    }
    let puts = Cell::new(0);
    let put = |real: &dyn MessageQueue, kept: ClassifiedEnvelope| {
      puts.set(puts.get() + 1);
      if puts.get() == 2 {
        assert!(queue.enqueue(envelope(4)).is_ok(), "{name}: the queue keeps a message during the move");
        assert_eq!(queue.late.with(|late| late.len()), usize::from(!queue.can_block), "{name}: `late`");
        resume_unwind(Box::new("put throws for 2"));
      }
      real.enqueue_classified(kept)
    };
    let mut refused = Vec::new();
    let moved = queue.build_and_move(
      &ActorRef::ignore(),
      || false,
      || false,
      put,
      |kept| refused.push(number(&kept.into_one())),
      |thrown| resume_unwind(thrown),
    );
    let thrown = moved.broken_by.into_inner().expect("the panic of the report comes back");
    assert_eq!(thrown.downcast_ref::<&str>(), Some(&"put throws for 2"), "{name}");
    assert_eq!(refused, Vec::<u32>::new(), "{name}: nobody gets what the move left behind");
    assert_nothing_kept(&queue, name);
    let sections = locks.count();
    assert_eq!(look(), (true, true, 1), "{name}: after the unwound takeover");
    assert_eq!(queue.dequeue().as_ref().map(number), Some(1), "{name}: the real queue has message 1");
    assert_eq!(look(), (false, false, 0), "{name}: with nothing left after the unwind");
    assert_eq!(locks.count(), sections, "{name}: the locks of the start after the unwind");
  }
}

/// `replaceWith` takes the lock of the `UnstartedCell` once, also when nobody has sent anything
/// (`RepointableActorRef.scala:224-250`). One entry is two sections, for its begin and its end,
/// and the look at what is kept is the third.
#[test]
fn a_start_with_nothing_kept_takes_its_lock_once() {
  fn real() -> Arc<dyn MessageQueue> {
    Arc::new(UnboundedQueue::new(&SpinLockFactory))
  }
  let queues: [NamedQueue; 2] = [
    ("a queue of its own", |locks| UnstartedQueue::new(Box::new(real), locks)),
    ("a balancing team", |locks| UnstartedQueue::shared(real(), locks)),
  ];
  for (name, queue) in queues {
    let locks = SectionLocks::default();
    let queue = queue(&locks);
    assert!(queue.build(&ActorRef::ignore()).is_none(), "{name}: the queue is there");
    let before = locks.count();
    let publish = || {
      assert!(!queue.is_settled(), "{name}: the actor counts as started before its queue takes over");
      true
    };
    assert!(queue.settle_if_nothing_kept(|| false, publish), "{name}: nothing is kept");
    assert_eq!(locks.count() - before, 3, "{name}: one entry and one look");
    assert!(queue.is_settled(), "{name}: the real queue has taken over");
    let offer = queue.enqueue_while_unstarted(queue.classify(envelope(1)), true);
    assert!(matches!(offer, UnstartedOffer::Settled(_)), "{name}: the next message goes to the real queue");
  }
}

/// Whatever the short way cannot do is left to `move_kept`, with the actor not marked as started.
#[test]
fn a_start_with_something_to_do_is_left_to_the_move() {
  let new = || UnstartedQueue::new(Box::new(|| Arc::new(UnboundedQueue::new(&SpinLockFactory))), &SpinLockFactory);
  let built = |queue: UnstartedQueue| {
    assert!(queue.build(&ActorRef::ignore()).is_none(), "the queue is there");
    queue
  };
  let (keeps_one, drained) = (built(new()), built(new()));
  assert!(keeps_one.enqueue(envelope(1)).is_ok(), "the queue keeps a message");
  assert!(drained.drain().is_empty(), "the queue keeps nothing");
  let cases = [
    ("the queue is not built", new(), 0, false),
    ("the host cannot block", built(new().without_blocking_host()), 0, false),
    ("a message is kept", keeps_one, 1, false),
    ("the queue has been drained", drained, 0, false),
    ("the mailbox has closed", built(new()), 0, true),
  ];
  for (name, queue, kept, mailbox_is_closed) in cases {
    let publish = || panic!("{name}: the actor counts as started");
    assert!(!queue.settle_if_nothing_kept(|| mailbox_is_closed, publish), "{name}");
    assert!(!queue.is_settled(), "{name}: the move is still to come");
    assert_eq!(queue.number_kept(), kept, "{name}: what is kept stays");
  }

  let queue = built(new());
  assert!(!queue.settle_if_nothing_kept(|| false, || false), "a send has been left to the start");
  assert!(!queue.is_settled(), "a send has been left to the start: the move is still to come");
}

/// A context named `usize::MAX` cannot take the move's lock again, so a send
/// from inside the move must not wait for that lock (#2456).
#[test]
fn a_send_from_the_move_is_kept_on_a_host_that_answers_usize_max() {
  on_a_host_that_answers_usize_max(|| {
    let real: Arc<dyn MessageQueue> = Arc::new(UnboundedQueue::new(&SpinLockFactory));
    let built = Arc::clone(&real);
    let unstarted = UnstartedQueue::new(Box::new(move || Arc::clone(&built)), &SpinLockFactory)
      .with_push_timeout(dilated(Duration::from_millis(50)));
    assert!(unstarted.enqueue(envelope(1)).is_ok());

    let sends_again = Cell::new(true);
    let put = |queue: &dyn MessageQueue, moved: ClassifiedEnvelope| {
      if sends_again.replace(false) {
        let offer = unstarted.enqueue_while_unstarted(unstarted.classify(envelope(2)), true);
        assert!(matches!(offer, UnstartedOffer::Accepted), "the send from inside the move is refused");
      }
      queue.enqueue_classified(moved)
    };
    assert!(unstarted
      .build_and_move(&ActorRef::ignore(), || false, || false, put, |_| {}, |_| {})
      .creation_failure
      .is_none());
    assert_eq!(real.drain().iter().map(number).collect::<Vec<_>>(), [1, 2]);
  });
}
