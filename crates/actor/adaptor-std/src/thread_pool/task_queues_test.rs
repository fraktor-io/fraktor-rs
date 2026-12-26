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

use std::{
  sync::mpsc::{channel, Sender},
  thread,
  time::Duration,
};

use fraktor_actor_port::{executor::TaskPeekingMode, Runnable};

use super::{
  super::{fork_join_decision::PoolView, pool_gate::PoolGate},
  TaskQueues, NO_TASK,
};
use crate::tests::dilated;

const OUTSIDE: Option<usize> = None;

/// A pool that takes tasks and whose workers are all busy.
const OPEN: PoolView = PoolView {
  asleep: 0,
  signalled: 0,
  starting: 0,
  unspawned: 0,
  looking: false,
  closed: false,
  surplus: false,
  full: true,
};

fn push(queues: &TaskQueues, origin: Option<usize>, name: &'static str, ran: &Sender<&'static str>) -> u64 {
  let ran = ran.clone();
  let task = Runnable::new(move || ran.send(name).unwrap());
  queues.push(origin, task, &PoolGate::new(&OPEN)).unwrap_or_else(|_| panic!("the gate is open")).stamp
}

/// The names of the tasks that the worker `slot` claims until none is left.
fn claims(queues: &TaskQueues, slot: usize, ran: impl Iterator<Item = &'static str>) -> Vec<&'static str> {
  let gate = PoolGate::new(&OPEN);
  while let Some(task) = queues.claim(slot, &gate) {
    task.run();
  }
  ran.collect()
}

#[test]
fn fifo_serves_the_oldest_own_task_and_the_outside_after_three() {
  let queues = TaskQueues::new(1, TaskPeekingMode::Fifo);
  let (sent, received) = channel();
  push(&queues, OUTSIDE, "outside", &sent);
  ["one", "two", "three", "four"].iter().for_each(|name| {
    push(&queues, Some(0), name, &sent);
  });

  assert_eq!(claims(&queues, 0, received.try_iter()), ["one", "two", "three", "outside", "four"]);
}

#[test]
fn lifo_serves_the_newest_own_task_and_the_outside_after_three() {
  let queues = TaskQueues::new(1, TaskPeekingMode::Lifo);
  let (sent, received) = channel();
  push(&queues, OUTSIDE, "outside", &sent);
  ["one", "two", "three", "four"].iter().for_each(|name| {
    push(&queues, Some(0), name, &sent);
  });

  assert_eq!(claims(&queues, 0, received.try_iter()), ["four", "three", "two", "outside", "one"]);
}

#[test]
fn workers_with_equally_old_tasks_take_turns() {
  let queues = TaskQueues::new(3, TaskPeekingMode::Fifo);
  let (sent, received) = channel();
  for (slot, name) in [(0, "a1"), (0, "a2"), (0, "a3"), (1, "b1"), (1, "b2")] {
    push(&queues, Some(slot), name, &sent);
  }
  push(&queues, OUTSIDE, "outside", &sent);

  assert_eq!(claims(&queues, 2, received.try_iter()), ["a1", "b1", "a2", "b2", "a3", "outside"]);
}

#[test]
fn the_lane_of_a_compensating_worker_is_served_like_the_others() {
  let queues = TaskQueues::new(1, TaskPeekingMode::Fifo);
  let (sent, received) = channel();
  push(&queues, Some(8), "eighth", &sent);
  push(&queues, OUTSIDE, "outside", &sent);
  push(&queues, Some(3), "third", &sent);

  assert_eq!(queues.waiting([3, 8].into_iter()), 3);
  assert_eq!(claims(&queues, 0, received.try_iter()), ["eighth", "outside", "third"]);
}

#[test]
fn a_withdrawn_task_comes_back_and_leaves_the_others() {
  let queues = TaskQueues::new(1, TaskPeekingMode::Fifo);
  let (sent, received) = channel();
  push(&queues, OUTSIDE, "first", &sent);
  let stamp = push(&queues, OUTSIDE, "second", &sent);
  push(&queues, OUTSIDE, "third", &sent);

  queues.queue(OUTSIDE).lock().withdraw(stamp).expect("the task waits").run();
  assert!(queues.queue(OUTSIDE).lock().withdraw(stamp).is_none());
  assert_eq!(claims(&queues, 0, received.try_iter()), ["second", "first", "third"]);
}

#[test]
fn a_closed_gate_hands_the_task_back_and_a_surplus_worker_claims_nothing() {
  let queues = TaskQueues::new(1, TaskPeekingMode::Fifo);
  let (sent, received) = channel();
  let closed = PoolGate::new(&PoolView { closed: true, ..OPEN });
  let refused = queues.push(OUTSIDE, Runnable::new(|| {}), &closed);
  assert!(refused.is_err());
  assert_eq!(queues.queue(OUTSIDE).lock().len(), 0);

  push(&queues, Some(0), "own", &sent);
  assert!(queues.claim(0, &PoolGate::new(&PoolView { surplus: true, ..OPEN })).is_none());
  assert_eq!(claims(&queues, 0, received.try_iter()), ["own"]);
}

#[test]
fn a_worker_whose_choice_was_taken_does_not_run_a_younger_task_before_an_older_one() {
  let queues = TaskQueues::new(2, TaskPeekingMode::Fifo);
  let (sent, received) = channel();
  push(&queues, Some(1), "taken by another", &sent);
  let outside = push(&queues, OUTSIDE, "outside", &sent);
  let younger = sent.clone();
  let younger = Runnable::new(move || younger.send("younger").unwrap());

  thread::scope(|scope| {
    let mut lane = queues.queue(Some(1)).lock();
    let worker = scope.spawn(|| queues.claim(0, &PoolGate::new(&OPEN)).map(Runnable::run));
    // The worker chooses the lane and then waits for its lock.
    thread::sleep(dilated(Duration::from_millis(100)));
    lane.pop_oldest(NO_TASK).expect("the oldest task waits").run();
    lane.push(outside + 1, younger);
    drop(lane);
    worker.join().unwrap().expect("two tasks wait");
  });

  assert_eq!(received.try_iter().collect::<Vec<_>>(), ["taken by another", "outside"]);
  assert_eq!(claims(&queues, 0, received.try_iter()), ["younger"]);
}
