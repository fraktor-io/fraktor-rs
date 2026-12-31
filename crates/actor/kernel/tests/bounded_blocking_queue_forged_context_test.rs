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

//! A `BoundedBlockingQueue` whose elements are not `Sync`, on a host of safe
//! code that gives every thread the same name (#3866).
//!
//! `ExecutionHost::context_id` is the word of the host, and nothing checks it. The
//! queue lends its backing queue to the holder of its lock, so a second thread that
//! came in by that name would share the elements with the first one.

use std::cell::Cell;
use std::collections::VecDeque;
use std::env;
use std::mem;
use std::num::NonZeroUsize;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{channel, Sender};
use std::sync::{Condvar, Mutex, OnceLock};
use std::thread;
use std::time::Duration;

use fraktor_actor_kernel::kernel::collections::bounded_blocking_queue::BoundedBlockingQueue;
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::{
  define_execution_host, ConditionTicket, ExecutionHost, PanicPayload, QueueCondition, QueueConditionFactory,
  WakeSignal,
};

/// What a thread does with the queue.
#[derive(Debug, PartialEq, Eq)]
enum Event {
  /// It has the elements, and compares one.
  Compares,
  /// It finds the lock held, and asks the host for a signal to sleep on.
  Waits,
}

static EVENTS: Mutex<Option<Sender<Event>>> = Mutex::new(None);
static GO_ON: OnceLock<()> = OnceLock::new();

fn tell(event: Event) {
  if let Some(events) = &*EVENTS.lock().expect("the events") {
    match events.send(event) {
      | Ok(()) | Err(_) => {},
    }
  }
}

struct ForgingHost;

impl ExecutionHost for ForgingHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    tell(Event::Waits);
    Some(Box::new(Signal { raised: Mutex::new(false), wakeup: Condvar::new() }))
  }
}

define_execution_host!(ForgingHost);

struct Signal {
  raised: Mutex<bool>,
  wakeup: Condvar,
}

impl WakeSignal for Signal {
  fn notify(&self) {
    *self.raised.lock().expect("the signal") = true;
    self.wakeup.notify_all();
  }

  fn wait(&self, max: Duration) -> bool {
    let raised = self.raised.lock().expect("the signal");
    let (mut raised, _) = self.wakeup.wait_timeout_while(raised, max, |raised| !*raised).expect("the signal");
    mem::take(&mut *raised)
  }
}

/// The queue of the test is never full or empty when it matters, so nobody waits here.
struct NobodyWaits;

impl QueueCondition for NobodyWaits {
  fn enroll(&self) -> ConditionTicket {
    ConditionTicket::new(0)
  }

  fn await_signal(&self, _ticket: ConditionTicket) {}

  fn await_signal_for(&self, _ticket: ConditionTicket, timeout: Duration) -> Duration {
    timeout
  }

  fn signal(&self) {}

  fn signal_all(&self) {}
}

impl QueueConditionFactory for NobodyWaits {
  fn new_condition(&self) -> Box<dyn QueueCondition> {
    Box::new(NobodyWaits)
  }
}

/// An element that counts, without any synchronization, how often it was compared.
struct Counting(Cell<usize>);

impl PartialEq for Counting {
  fn eq(&self, _other: &Self) -> bool {
    tell(Event::Compares);
    GO_ON.wait();
    self.0.set(self.0.get() + 1);
    true
  }
}

fn patience() -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|factor| factor.parse().ok()).unwrap_or(1.0);
  Duration::from_secs(10).mul_f64(factor)
}

#[test]
fn a_second_thread_of_the_same_name_does_not_share_the_elements() {
  let (events, seen) = channel();
  *EVENTS.lock().expect("the events") = Some(events);
  let queue: BoundedBlockingQueue<Counting, VecDeque<_>> =
    BoundedBlockingQueue::new(NonZeroUsize::MIN, VecDeque::new(), &SpinLockFactory, &NobodyWaits)
      .expect("a new backing queue is empty");
  assert!(queue.offer(Counting(Cell::new(0))).is_ok(), "the queue has room");

  let compare = || queue.contains(&Counting(Cell::new(0)));
  let (first, second) = thread::scope(|scope| {
    scope.spawn(compare);
    let first = seen.recv_timeout(patience());
    scope.spawn(compare);
    let second = seen.recv_timeout(patience());
    GO_ON.set(()).expect("the threads go on once");
    (first, second)
  });

  assert_eq!(first, Ok(Event::Compares), "the first thread has the elements");
  assert_eq!(second, Ok(Event::Waits), "the second thread must not have them at the same time");
  assert_eq!(queue.poll().map(|element| element.0.get()), Some(2), "each thread compared the element once");
}
