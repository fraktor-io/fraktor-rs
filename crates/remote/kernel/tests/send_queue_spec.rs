// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/SendQueueSpec.scala`
//! (Pekko v2.0.0) onto `SendQueue` and `SendQueueBuffer`.

extern crate fraktor_remote_testkit;

use std::{
  collections::BTreeMap,
  ops::Range,
  sync::{Arc, Mutex},
  thread,
};

use fraktor_remote_kernel::kernel::artery::send_queue::{SendQueue, SendQueueBuffer, SendQueueError};

#[derive(Debug, Clone, PartialEq, Eq)]
struct Msg {
  from_producer: String,
  value: usize,
}

fn spawn_and_join<T: Send + Sync + 'static>(
  producers: usize,
  range: Range<usize>,
  target: &Arc<Mutex<T>>,
  offer: fn(&mut T, Msg),
) {
  let handles: Vec<_> = (0..producers)
    .map(|i| {
      let (shared, range, id) = (Arc::clone(target), range.clone(), format!("producer-{i}"));
      thread::spawn(move || {
        for value in range {
          offer(&mut shared.lock().expect("lock"), Msg { from_producer: id.clone(), value });
        }
      })
    })
    .collect();
  handles.into_iter().for_each(|handle| handle.join().expect("producer join"));
}

fn assert_drained(send_queue: &mut SendQueue<Msg>, producers: usize, demand: usize, expected: Range<usize>) {
  send_queue.request(demand);
  let mut by_producer: BTreeMap<String, Vec<usize>> = BTreeMap::new();
  for msg in send_queue.drain_demanded() {
    by_producer.entry(msg.from_producer).or_default().push(msg.value);
  }
  let want: Vec<usize> = expected.collect();
  for i in 0..producers {
    assert_eq!(by_producer.get(&format!("producer-{i}")).cloned().unwrap_or_default(), want);
  }
}

#[test]
fn deliver_all_messages() {
  let mut send_queue = SendQueue::new();
  send_queue.request(10);
  send_queue.inject(SendQueueBuffer::new(128)).expect("inject");
  assert_eq!((send_queue.offer("a"), send_queue.offer("b"), send_queue.offer("c")), (Ok(()), Ok(()), Ok(())));
  assert_eq!(
    [send_queue.poll_next(), send_queue.poll_next(), send_queue.poll_next()],
    [Some("a"), Some("b"), Some("c")]
  );
  assert!(send_queue.stop().is_empty());
}

#[test]
fn deliver_messages_enqueued_before_materialization() {
  let mut queue = SendQueueBuffer::new(128);
  assert_eq!((queue.offer("a"), queue.offer("b")), (Ok(()), Ok(())));
  let mut send_queue = SendQueue::new();
  send_queue.request(10);
  assert_eq!(send_queue.poll_next(), None);
  assert_eq!(send_queue.offer("early"), Err((SendQueueError::NotInjected, "early")));
  assert!(send_queue.inject(queue).expect("inject"));
  assert!(send_queue.take_wakeup() && !send_queue.take_wakeup());
  assert_eq!([send_queue.poll_next(), send_queue.poll_next(), send_queue.poll_next()], [Some("a"), Some("b"), None]);
  assert_eq!(send_queue.offer("c"), Ok(()));
  assert!(send_queue.take_wakeup() && !send_queue.take_wakeup());
  assert_eq!(send_queue.poll_next(), Some("c"));
  assert!(send_queue.stop().is_empty());
}

#[test]
fn deliver_bursts_of_messages() {
  let burst_size = 100;
  let mut send_queue = SendQueue::new();
  send_queue.request(10 * burst_size);
  send_queue.inject(SendQueueBuffer::new(128)).expect("inject");
  for round in 1..=2000_usize {
    for n in 1..=burst_size {
      assert_eq!(send_queue.offer(round * 1000 + n), Ok(()), "offer failed at round {round} message {n}");
    }
    let expected: Vec<usize> = (1..=burst_size).map(|n| round * 1000 + n).collect();
    assert_eq!(send_queue.drain_demanded(), expected, "burst mismatch at round {round}");
    assert_eq!(send_queue.poll_next(), None);
    assert!(send_queue.needs_wakeup());
    send_queue.request(burst_size);
  }
  assert!(send_queue.stop().is_empty());
}

#[test]
fn support_multiple_producers() {
  let producers = 5;
  let pre_queue = Arc::new(Mutex::new(SendQueueBuffer::new(producers * 512)));
  spawn_and_join(producers, 0..100, &pre_queue, |q, msg| assert_eq!(q.offer(msg), Ok(())));
  let taken = Arc::try_unwrap(pre_queue).expect("unique").into_inner().expect("mutex");
  let send_queue = Arc::new(Mutex::new(SendQueue::new()));
  send_queue.lock().expect("lock").inject(taken).expect("inject");
  spawn_and_join(producers, 100..200, &send_queue, |sq, msg| assert_eq!(sq.offer(msg), Ok(())));
  assert_drained(&mut send_queue.lock().expect("lock"), producers, producers * 200, 0..200);
  spawn_and_join(producers, 200..700, &send_queue, |sq, msg| assert_eq!(sq.offer(msg), Ok(())));
  let mut guard = send_queue.lock().expect("lock");
  assert_drained(&mut guard, producers, producers * 1000, 200..700);
  assert!(guard.stop().is_empty());
}

#[test]
fn deliver_first_message() {
  let orderings: [&[u8]; 6] = [b"qri", b"qir", b"rqi", b"iro", b"rio", b"ior"];
  for steps in orderings {
    for _ in 0..100 {
      let mut queue = Some(SendQueueBuffer::new(16));
      let mut sq = SendQueue::new();
      for &step in steps {
        match step {
          | b'q' => assert_eq!(queue.as_mut().expect("queue").offer("a"), Ok(())),
          | b'r' => sq.request(10),
          | b'i' => assert!(sq.inject(queue.take().expect("queue")).is_ok()),
          | _ => assert_eq!(sq.offer("a"), Ok(())),
        }
      }
      assert_eq!(sq.poll_next(), Some("a"));
      assert_eq!(sq.offer("b"), Ok(()));
      assert_eq!(sq.poll_next(), Some("b"));
      assert_eq!((sq.offer("c"), sq.offer("d")), (Ok(()), Ok(())));
      assert_eq!([sq.poll_next(), sq.poll_next()], [Some("c"), Some("d")]);
      assert!(sq.stop().is_empty());
    }
  }
}

#[test]
fn return_rejected_messages_to_caller() {
  let mut buffer = SendQueueBuffer::new(1);
  assert_eq!(buffer.offer(String::from("first")), Ok(()));
  assert_eq!(buffer.offer(String::from("overflow")), Err(String::from("overflow")));
  let mut send_queue = SendQueue::new();
  assert_eq!(send_queue.offer(String::from("early")), Err((SendQueueError::NotInjected, String::from("early"))));
  send_queue.inject(buffer).expect("inject");
  assert_eq!(send_queue.offer(String::from("full")), Err((SendQueueError::Full, String::from("full"))));
  assert_eq!(send_queue.stop(), vec![String::from("first")]);
  assert_eq!(send_queue.offer(String::from("stopped")), Err((SendQueueError::Stopped, String::from("stopped"))));
}
