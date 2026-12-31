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
  iter, ptr,
  sync::{
    atomic::Ordering,
    mpsc::{channel, Sender},
  },
  thread,
  time::Duration,
};

use fraktor_actor_port::{executor::TaskPeekingMode, Runnable};

use super::{
  super::{fork_join_decision::PoolView, pool_gate::PoolGate, task_queue::TaskQueue},
  Lane, TaskQueues, NO_TASK,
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
fn an_outside_task_waits_for_three_own_ones_after_each_outside_task_ahead_of_it() {
  let queues = TaskQueues::new(1, TaskPeekingMode::Fifo);
  let (sent, received) = channel();
  let own = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10"];
  own.iter().for_each(|name| {
    push(&queues, Some(0), name, &sent);
  });
  let gate = PoolGate::new(&OPEN);
  // With no other work the worker claims its own tasks, and counts three of them.
  (0..4).for_each(|_| queues.claim(0, &gate).expect("ten tasks wait").run());
  ["first", "second", "third"].iter().for_each(|name| {
    push(&queues, OUTSIDE, name, &sent);
  });

  let expected = ["1", "2", "3", "4", "first", "5", "6", "7", "second", "8", "9", "10", "third"];
  assert_eq!(claims(&queues, 0, received.try_iter()), expected);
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

fn every_lane(queues: &TaskQueues) -> impl Iterator<Item = &Lane> {
  iter::successors(Some(&queues.lanes), |lanes| lanes.more.get().map(Box::as_ref)).flat_map(|lanes| lanes.first.iter())
}

/// What `oldest_foreign` has to answer, stated as one minimum over all queues:
/// the smallest stamp, then the outside queue, then the lane whose turn it is.
fn minimum_of_all_queues(queues: &TaskQueues, slot: usize, served: usize) -> Option<(u64, Option<usize>, &TaskQueue)> {
  let peers = every_lane(queues).enumerate().filter(|(peer, _)| *peer != slot);
  let peers = peers.map(|(peer, lane)| (lane.queue.oldest(), Some(peer), &lane.queue));
  let outside = (queues.outside.queue.oldest(), None, &queues.outside.queue);
  let (stamp, peer, queue) = iter::once(outside)
    .chain(peers)
    .min_by_key(|(stamp, peer, _)| (*stamp, peer.map(|peer| (peer <= served, peer))))?;
  (stamp != NO_TASK).then_some((stamp, peer, queue))
}

fn start_with(queue: &TaskQueue, stamp: u64) {
  let mut queue = queue.lock();
  while queue.pop_oldest(NO_TASK).is_some() {}
  if stamp != NO_TASK {
    queue.push(stamp, Runnable::new(|| {}));
  }
}

/// Compares the choice of every worker, whatever slot it served last, and
/// returns the number of comparisons.
fn compare_every_choice(queues: &TaskQueues, parallelism: usize) -> usize {
  let stamps: Vec<_> = every_lane(queues).map(|lane| lane.queue.oldest()).collect();
  let outside = queues.outside.queue.oldest();
  for slot in 0..stamps.len() {
    for served in (0..stamps.len()).chain([usize::MAX]) {
      queues.lanes.lane(slot).served.store(served, Ordering::Relaxed);
      let choice = |(stamp, peer, queue)| (stamp, peer, ptr::from_ref::<TaskQueue>(queue));
      assert_eq!(
        queues.oldest_foreign(slot).map(choice),
        minimum_of_all_queues(queues, slot, served).map(choice),
        "parallelism {parallelism}, lanes {stamps:?}, outside {outside}, slot {slot}, served {served}"
      );
    }
  }
  stamps.len() * (stamps.len() + 1)
}

/// `filled` are the lanes that take every stamp. The other lanes stay empty.
/// Lanes past `parallelism` are in later segments. The pool never gives the
/// outside queue the stamp of a lane, but the choice is defined for that too.
#[test]
fn the_oldest_foreign_task_is_the_minimum_for_every_arrangement() {
  const LANE_STAMPS: [u64; 3] = [NO_TASK, 1, 3];
  const OUTSIDE_STAMPS: [u64; 5] = [NO_TASK, 1, 2, 3, 4];
  let pools: [(usize, &[usize], usize); 7] = [
    (1, &[0], 1),
    (3, &[0, 1, 2], 3),
    (4, &[0, 1, 2, 3], 4),
    (1, &[0, 1, 2], 3),
    (1, &[0, 1, 2, 3, 6], 7),
    (3, &[0, 2, 3, 8], 9),
    (4, &[0, 3, 4, 11], 12),
  ];
  for (parallelism, filled, lanes) in pools {
    let queues = TaskQueues::new(parallelism, TaskPeekingMode::Fifo);
    let mut compared = 0;
    for arrangement in 0..LANE_STAMPS.len().pow(filled.len() as u32) {
      let mut rest = arrangement;
      for slot in filled {
        start_with(queues.queue(Some(*slot)), LANE_STAMPS[rest % LANE_STAMPS.len()]);
        rest /= LANE_STAMPS.len();
      }
      for stamp in OUTSIDE_STAMPS {
        start_with(queues.queue(OUTSIDE), stamp);
        compared += compare_every_choice(&queues, parallelism);
      }
    }
    let arrangements = LANE_STAMPS.len().pow(filled.len() as u32) * OUTSIDE_STAMPS.len();
    assert_eq!(compared, arrangements * lanes * (lanes + 1), "parallelism {parallelism}, filled lanes {filled:?}");
  }
}
