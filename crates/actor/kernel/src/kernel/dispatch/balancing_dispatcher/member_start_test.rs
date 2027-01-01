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

//! A member of a balancing team whose first run is still under way when its start puts what
//! the member has kept on the shared queue (#3932).
//!
//! The queue calls the test between the look of the run at the system messages and the
//! message that the run takes. No other place shows the order of the two.

use super::*;
use crate::kernel::dispatch::message_queue::{MessagePriority, PriorityQueue};

type Hook = Box<dyn FnOnce() + Send>;

/// Calls `before` and `behind` around the first message that is taken.
struct Watched {
  inner: Arc<dyn MessageQueue>,
  before: Mutex<Option<Hook>>,
  behind: Mutex<Option<Hook>>,
}

impl Watched {
  fn call(hook: &Mutex<Option<Hook>>) {
    let hook = hook.lock().unwrap().take();
    if let Some(hook) = hook {
      hook();
    }
  }
}

impl MessageQueue for Watched {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> result::Result<(), Envelope> {
    self.inner.enqueue_classified(envelope)
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> result::Result<(), Vec<Envelope>> {
    self.inner.enqueue_first(envelopes)
  }

  fn dequeue(&self) -> Option<Envelope> {
    Self::call(&self.before);
    let taken = self.inner.dequeue();
    Self::call(&self.behind);
    taken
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
}

/// What becomes of the messages that a member has kept.
#[derive(Debug, PartialEq)]
struct Outcome {
  by_itself: Vec<u32>,
  by_teammate: Vec<u32>,
  refused: Vec<u32>,
}

/// Starts a member that has kept `kept`. Its first run has looked at the system messages when
/// `system` comes, and then the start moves what was kept. `meanwhile` comes to the team once
/// the run has taken a message. The run has the only thread of the executor, and a teammate
/// is idle.
fn start_during_the_first_run(
  inner: Arc<dyn MessageQueue>,
  kept: &[u32],
  system: Option<SystemMessage>,
  meanwhile: Option<u32>,
) -> Outcome {
  let queue = Arc::new(Watched { inner, before: Mutex::new(None), behind: Mutex::new(None) });
  let bench = Bench::new(Arc::from(Box::new(Arc::clone(&queue)) as Box<dyn MessageQueue>), true);
  let teammate = bench.member();
  bench.full.store(true, Ordering::SeqCst);
  let refused = Arc::new(Mutex::new(Vec::new()));
  let route = {
    let refused = Arc::clone(&refused);
    move |envelope: Envelope, _| refused.lock().unwrap().push(number(&envelope))
  };
  let mailbox = attached_with(&bench, Arc::from(Box::new(route) as Box<RefusedRoute>));
  kept.iter().for_each(|value| send(&mailbox, *value));

  *queue.before.lock().unwrap() = Some({
    let mailbox = Arc::clone(&mailbox);
    Box::new(move || {
      if let Some(system) = system {
        assert!(mailbox.system_enqueue(system).is_ok(), "the member is open");
      }
      let refused = |refused: Refused| panic!("the team refuses {}", number(&refused.into_one()));
      assert!(mailbox.build_unstarted_queue(&ActorRef::ignore(), refused, |_| {}).creation_failure.is_none());
    })
  });
  *queue.behind.lock().unwrap() = meanwhile.map(|value| {
    let team = Arc::clone(&bench.team);
    Box::new(move || assert!(team.queue().enqueue(envelope(value)).is_ok(), "there is room again")) as Hook
  });

  let by_itself = Mutex::new(Vec::new());
  let by_teammate = Mutex::new(Vec::new());
  let replace = || {
    let run = bench.run_of(&mailbox).expect("the executor has taken the first run");
    by_itself.lock().unwrap().extend(catch_unwind(AssertUnwindSafe(|| run_until_idle(run))).unwrap_or_default());
    // Before the start asks for the run of any message.
    by_teammate.lock().unwrap().extend(bench.run_of(&teammate).map(run_until_idle).unwrap_or_default());
  };
  assert!(Mailbox::start(&mailbox, replace, |_| {}));

  let outcome = Outcome {
    by_itself: by_itself.into_inner().unwrap(),
    by_teammate: by_teammate.into_inner().unwrap(),
    refused: mem::take(&mut *refused.lock().unwrap()),
  };
  assert!(!queue.has_messages(), "nobody is left to take what lies on the queue: {outcome:?}");
  outcome
}

fn unbounded() -> Arc<dyn MessageQueue> {
  Arc::new(UnboundedQueue::new(&SpinLockFactory))
}

/// `replaceWith` hands the system messages to the cell first (`RepointableActorRef.scala:224-250`).
/// So the member takes `Suspend` ahead of what it has kept, although its run had looked at the
/// system messages before. The team then takes both messages, in their order.
#[test]
fn a_run_that_overlaps_the_start_takes_no_kept_message_ahead_of_a_system_message() {
  let outcome = start_during_the_first_run(unbounded(), &[1, 2], Some(SystemMessage::Suspend), None);

  assert_eq!(outcome, Outcome { by_itself: vec![], by_teammate: vec![1, 2], refused: vec![] });
}

/// `Create` stands for any system message that lets the member go on.
#[test]
fn a_run_that_overlaps_the_start_takes_the_kept_message_behind_a_system_message() {
  for system in [None, Some(SystemMessage::Create { failure: None })] {
    let outcome = start_during_the_first_run(unbounded(), &[1, 2], system, None);

    assert_eq!(outcome, Outcome { by_itself: vec![1, 2], by_teammate: vec![], refused: vec![] });
  }
}

/// A queue that lets nothing go first takes the message as a new one.
#[test]
fn a_kept_message_goes_back_to_a_queue_that_lets_nothing_go_first() {
  let by_number =
    |message: &Message| MessagePriority::new(message.downcast_ref::<u32>().map_or(0, |value| value.cast_signed()));
  let queue = PriorityQueue::new(by_number, true, &SpinLockFactory);
  let outcome = start_during_the_first_run(Arc::new(queue), &[2, 1], Some(SystemMessage::Suspend), None);

  assert_eq!(outcome, Outcome { by_itself: vec![], by_teammate: vec![1, 2], refused: vec![] });
}

/// The queue is full again, so the message is refused as when the start moves it to a full
/// queue (`BoundedMailbox` with a push time-out of zero).
#[test]
fn a_kept_message_that_finds_the_queue_full_again_is_refused() {
  let queue = Arc::new(BoundedQueue::new(1, &SpinLockFactory));
  let outcome = start_during_the_first_run(queue, &[1], Some(SystemMessage::Suspend), Some(7));

  assert_eq!(outcome, Outcome { by_itself: vec![], by_teammate: vec![7], refused: vec![1] });
}

/// The run unwinds with the message in its hand.
#[test]
fn a_kept_message_goes_back_when_a_system_message_unwinds_the_run() {
  let outcome = start_during_the_first_run(unbounded(), &[1, 2], Some(SystemMessage::Terminate), None);

  assert_eq!(outcome, Outcome { by_itself: vec![], by_teammate: vec![1, 2], refused: vec![] });
}
