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

use alloc::{boxed::Box, collections::VecDeque, vec::Vec};
use core::{num::NonZeroUsize, time::Duration};
use std::{
  sync::{mpsc, Arc},
  thread,
};

use fraktor_actor_port::{ConditionTicket, QueueCondition};

use super::BoundedBlockingQueue;
use crate::kernel::{
  collections::bounded_blocking_queue::{
    BackingQueue, BoundedBlockingQueueError, DrainTarget, QueueDrainError, QueueOfferError, Tagged,
  },
  sync::SpinLockFactory,
};

// A condition for calls that never wait.
struct NeverWaits;

impl QueueCondition for NeverWaits {
  fn enroll(&self) -> ConditionTicket {
    ConditionTicket::new(0)
  }

  fn await_signal(&self, _ticket: ConditionTicket) {
    panic!("these tests never wait");
  }

  fn await_signal_for(&self, _ticket: ConditionTicket, _timeout: Duration) -> Duration {
    panic!("these tests never wait");
  }

  fn signal(&self) {}

  fn signal_all(&self) {}
}

type Queue = BoundedBlockingQueue<u32, VecDeque<Tagged<u32>>>;

fn queue(capacity: usize) -> Queue {
  over(capacity, VecDeque::new()).expect("a new backing queue is empty")
}

fn over<B: BackingQueue<Tagged<u32>>>(
  capacity: usize,
  backing: B,
) -> Result<BoundedBlockingQueue<u32, B>, BoundedBlockingQueueError> {
  BoundedBlockingQueue::with_conditions(
    NonZeroUsize::new(capacity).expect("a positive capacity"),
    backing,
    &SpinLockFactory,
    Box::new(NeverWaits),
    Box::new(NeverWaits),
  )
}

struct Reading<'a> {
  source: &'a Queue,
  sizes: Vec<usize>,
}

impl DrainTarget<u32> for Reading<'_> {
  fn add(&mut self, element: u32) -> Result<(), u32> {
    self.sizes.push(self.source.len());
    if element == 1 {
      assert_eq!(self.source.offer(9), Ok(()));
    }
    Ok(())
  }

  fn storage_address(&self) -> *const () {
    (self as *const Self).cast()
  }
}

#[test]
fn a_drain_target_calls_the_queue_it_drains() {
  let source = queue(3);
  source.put(1).expect("room");
  source.put(2).expect("room");
  let mut target = Reading { source: &source, sizes: Vec::new() };
  assert_eq!(source.drain_to(&mut target), Ok(3));
  assert_eq!(target.sizes, [1, 1, 0]);
  assert!(source.is_empty());
}

#[test]
fn threads_take_turns_on_the_queue() {
  let shared = Arc::new(queue(64));
  let (done_tx, done_rx) = mpsc::channel();
  let mut workers = Vec::new();
  for worker in 0..2 {
    let queue = Arc::clone(&shared);
    let done = done_tx.clone();
    workers.push(thread::spawn(move || {
      for value in 0..4 {
        assert_eq!(queue.offer(worker * 10 + value), Ok(()));
        let _seen = queue.len();
      }
      done.send(()).expect("the test waits");
    }));
  }
  for worker in workers {
    worker.join().expect("a worker");
  }
  drop(done_rx);
  assert_eq!(shared.len(), 8);
}

// A backing queue that breaks its contract: it refuses every element although
// it has no limit, and says that it holds one although `poll` gives none.
struct Faulty {
  is_empty: bool,
}

impl BackingQueue<Tagged<u32>> for Faulty {
  fn offer(&mut self, element: Tagged<u32>) -> Result<(), Tagged<u32>> {
    Err(element)
  }

  fn poll(&mut self) -> Option<Tagged<u32>> {
    None
  }

  fn peek(&self) -> Option<Tagged<u32>> {
    None
  }

  fn size(&self) -> usize {
    0
  }

  fn is_empty(&self) -> bool {
    self.is_empty
  }

  fn clear(&mut self) {}

  fn remove_first(&mut self, _matches: &mut dyn FnMut(&Tagged<u32>) -> bool) -> bool {
    false
  }

  fn any(&self, _matches: &mut dyn FnMut(&Tagged<u32>) -> bool) -> bool {
    false
  }

  fn retain_where(&mut self, _keep: &mut dyn FnMut(&Tagged<u32>) -> bool) -> bool {
    false
  }

  fn to_vec(&self) -> Vec<Tagged<u32>> {
    Vec::new()
  }
}

// `require(backing.offer(e))` (`BoundedBlockingQueue.scala:57,92,105`).
#[test]
fn a_refusal_of_the_backing_queue_hands_the_element_back() {
  let queue = over(1, Faulty { is_empty: true }).expect("the backing queue is empty");
  assert_eq!(queue.put(1), Err(QueueOfferError::Refused(1)));
  assert_eq!(queue.offer(2), Err(QueueOfferError::Refused(2)));
  assert_eq!(queue.offer_timeout(3, Duration::ZERO), Err(QueueOfferError::Refused(3)));
}

// `require(e ne null)` (`BoundedBlockingQueue.scala:74`).
#[test]
fn a_backing_queue_that_gives_no_element_fails_the_take() {
  let queue = over(1, Faulty { is_empty: false }).expect("the backing queue is empty");
  assert_eq!(queue.take(), Err(BoundedBlockingQueueError::BackingGaveNoElement));
}

// `c.add(e)` (`BoundedBlockingQueue.scala:203`) on a full queue.
#[test]
fn a_drain_into_a_full_queue_hands_back_the_element_it_refused() {
  let source = queue(3);
  for element in 1..=3 {
    source.put(element).expect("room");
  }
  let small = queue(1);
  let mut target: &Queue = &small;
  assert_eq!(source.drain_to(&mut target), Err(QueueDrainError::TargetRefused(2)));
  assert_eq!((small.to_vec(), source.to_vec()), (Vec::from([1]), Vec::from([3])));
}
