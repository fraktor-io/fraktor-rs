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

//! Replays `bounded_blocking_queue_iterator_contract.qnt` on the iterator of the bounded blocking queue.

// Replays the runs of `../kernel/specs/interface/bounded_blocking_queue_iterator_contract.qnt` (#1953)
// from the fixture `bounded_blocking_queue_iterator_traces.json` (written by
// scripts/quint_run_fixtures.py) on a real `BoundedBlockingQueue` of `Arc`
// elements given their identity (`with_identity(Arc::ptr_eq)`).
//
// An object of the spec is an `Arc` here, and its value the number inside.
// The replay names each `Arc` by the object number the spec gave it, and
// compares the queue as [value, object] pairs. The iterator lives across
// steps, so each run leaks its queue, a few elements large, to borrow it for
// the run.

use std::collections::VecDeque;
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;

use fraktor_actor as _;
use fraktor_actor_adaptor_std::condvar::CondvarQueueConditionFactory;
use fraktor_actor_kernel::kernel::collections::bounded_blocking_queue::{
  BoundedBlockingQueue, BoundedBlockingQueueIterator, Tagged,
};
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use serde::Deserialize;

const CAPACITY: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1);

type Backing = VecDeque<Tagged<Arc<i64>>>;
type Queue = BoundedBlockingQueue<Arc<i64>, Backing>;
type Iterating = BoundedBlockingQueueIterator<'static, Arc<i64>, Backing>;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  queue: Vec<(i64, i64)>,
}

struct World {
  queue: &'static Queue,
  iterator: Option<Iterating>,
  // Each object the run made, by its number.
  objects: Vec<Arc<i64>>,
  taken: Vec<Arc<i64>>,
}

impl World {
  fn new() -> Self {
    let queue: Queue =
      BoundedBlockingQueue::new(CAPACITY, VecDeque::new(), &SpinLockFactory, &CondvarQueueConditionFactory)
        .expect("a new backing queue is empty")
        .with_identity(Arc::ptr_eq);
    Self { queue: Box::leak(Box::new(queue)), iterator: None, objects: Vec::new(), taken: Vec::new() }
  }

  fn new_object(&mut self, value: i64) -> Arc<i64> {
    let object = Arc::new(value);
    self.objects.push(Arc::clone(&object));
    object
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "putNew" => {
        let number = i64::try_from(self.objects.len()).expect("a few objects");
        let object = self.new_object(number);
        self.queue.put(object).expect("the queue has room");
      },
      | "iterateHead" => {
        let mut iterator = self.queue.iterator();
        assert!(iterator.next().is_some(), "the iterator returns the head");
        self.iterator = Some(iterator);
      },
      | "pollHead" => self.taken.push(self.queue.poll().expect("the head")),
      | "reinsertTaken" => {
        let object = self.taken.pop().expect("an object taken out");
        self.queue.put(object).expect("the queue has room");
      },
      | "putEqualCopy" => {
        let value = **self.taken.last().expect("an object taken out");
        let object = self.new_object(value);
        self.queue.put(object).expect("the queue has room");
      },
      | "iteratorRemove" => {
        self.iterator.as_mut().expect("an iterator").remove().expect("next returned an element");
      },
      | other => panic!("the replay has no call for `{other}`"),
    }
  }

  // The queue as [value, object] pairs, each object named by its number.
  fn observe(&self) -> Vec<(i64, i64)> {
    self
      .queue
      .to_vec()
      .iter()
      .map(|element| {
        let number = self.objects.iter().position(|object| Arc::ptr_eq(object, element)).expect("an object of the run");
        (**element, i64::try_from(number).expect("a few objects"))
      })
      .collect()
  }
}

struct Departure {
  index: usize,
  action: String,
  expected: Vec<(i64, i64)>,
  observed: Vec<(i64, i64)>,
}

impl fmt::Display for Departure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "step {} ({}): the run expects {:?}, the queue shows {:?}",
      self.index, self.action, self.expected, self.observed
    )
  }
}

fn replay(rows: &[Row]) -> Result<(), Departure> {
  let mut world = World::new();
  for (index, row) in rows.iter().enumerate() {
    world.apply(&row.action);
    let observed = world.observe();
    if observed != row.queue {
      return Err(Departure { index, action: row.action.clone(), expected: row.queue.clone(), observed });
    }
  }
  Ok(())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Runs {
  remove_while_held_test: Option<Vec<Row>>,
  reinserted_same_object_is_removed_test: Option<Vec<Row>>,
  equal_other_object_stays_test: Option<Vec<Row>>,
}

fn runs(json: &str) -> Vec<(&'static str, Vec<Row>)> {
  let runs: Runs = itf::from_str(json).expect("decode the iterator traces");
  [
    ("removeWhileHeldTest", runs.remove_while_held_test),
    ("reinsertedSameObjectIsRemovedTest", runs.reinserted_same_object_is_removed_test),
    ("equalOtherObjectStaysTest", runs.equal_other_object_stays_test),
  ]
  .into_iter()
  .filter_map(|(name, rows)| rows.map(|rows| (name, rows)))
  .collect()
}

#[test]
fn bounded_blocking_queue_iterator_replays_the_runs() {
  let runs = runs(include_str!("bounded_blocking_queue_iterator_traces.json"));
  assert_eq!(runs.len(), 3, "the fixture holds every positive run");
  for (run, rows) in runs {
    if let Err(departure) = replay(&rows) {
      panic!("{run}: {departure}");
    }
  }
}

#[test]
fn bounded_blocking_queue_iterator_rejects_each_mutant() {
  for (mutant, json, run_name) in [
    (
      "by_insert_only",
      include_str!("bounded_blocking_queue_iterator_by_insert_only_traces.json"),
      "reinsertedSameObjectIsRemovedTest",
    ),
    ("by_value", include_str!("bounded_blocking_queue_iterator_by_value_traces.json"), "equalOtherObjectStaysTest"),
  ] {
    let runs = runs(json);
    assert_eq!(runs.len(), 1, "{mutant}: the fixture holds the run of the mutant");
    for (run, rows) in runs {
      assert_eq!(run, run_name);
      // The mutant leaves the positive run at its last step, the remove: the
      // queue removes the same object where the mutant does not.
      match replay(&rows) {
        | Err(departure) => assert_eq!(
          (departure.index, departure.action.as_str()),
          (rows.len() - 1, "iteratorRemove"),
          "{mutant} {run}: departs at another step: {departure}"
        ),
        | Ok(()) => panic!("{mutant} {run}: the queue follows the mutant"),
      }
    }
  }
}
