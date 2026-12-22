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
use core::time::Duration;
use std::{
  sync::{mpsc, Arc},
  thread,
};

use fraktor_actor_port::{ConditionTicket, QueueCondition};

use super::BoundedBlockingQueue;
use crate::kernel::{
  collections::bounded_blocking_queue::{DrainTarget, Tagged},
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
  BoundedBlockingQueue::with_conditions(
    capacity,
    Some(VecDeque::new()),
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
  fn add(&mut self, element: u32) {
    self.sizes.push(self.source.len());
    if element == 1 {
      assert_eq!(self.source.offer(9), Ok(()));
    }
  }

  fn storage_address(&self) -> *const () {
    (self as *const Self).cast()
  }
}

#[test]
fn a_drain_target_calls_the_queue_it_drains() {
  let source = queue(3);
  source.put(1);
  source.put(2);
  let mut target = Reading { source: &source, sizes: Vec::new() };
  assert_eq!(source.drain_to(Some(&mut target)), 3);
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
