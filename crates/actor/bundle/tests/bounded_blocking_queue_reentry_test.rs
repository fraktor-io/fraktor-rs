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

// The re-entrant lock of `BoundedBlockingQueue` (#1767): the caller that
// holds the queue may call it again, as Pekko's `ReentrantLock` allows
// (`BoundedBlockingQueue.scala:42-48`, `drainTo` at :189-212 calls `c.add`
// while it holds the lock). These run on the std host, which names each
// thread through `ExecutionHost::context_id`.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::panic::{self, AssertUnwindSafe};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

// The bundle defines the std execution host the kernel links against.
use fraktor_actor as _;
use fraktor_actor_adaptor_std::condvar::CondvarQueueConditionFactory;
use fraktor_actor_kernel::kernel::collections::bounded_blocking_queue::{BoundedBlockingQueue, DrainTarget, Tagged};
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;

use core::ptr;
type Queue<E> = BoundedBlockingQueue<E, VecDeque<Tagged<E>>>;

fn queue<E>(capacity: usize) -> Queue<E> {
  BoundedBlockingQueue::new(capacity, Some(VecDeque::new()), &SpinLockFactory, &CondvarQueueConditionFactory)
}

// A drain target that reads the size of the queue it drains.
struct SizeReadingTarget<'a> {
  source: &'a Queue<&'static str>,
  sizes: Vec<usize>,
  items: Vec<&'static str>,
}

impl DrainTarget<&'static str> for SizeReadingTarget<'_> {
  fn add(&mut self, element: &'static str) {
    self.sizes.push(self.source.len());
    self.items.push(element);
  }

  fn storage_address(&self) -> *const () {
    (self as *const Self).cast()
  }
}

#[test]
fn a_drain_target_reads_the_queue_it_drains() {
  let source = queue(3);
  for element in ["a", "b", "c"] {
    source.put(element);
  }
  let mut target = SizeReadingTarget { source: &source, sizes: Vec::new(), items: Vec::new() };
  assert_eq!(source.drain_to(Some(&mut target)), 3);
  assert_eq!(target.sizes, [2, 1, 0]);
  assert_eq!(target.items, ["a", "b", "c"]);
}

// A drain target that offers to the queue it drains.
struct RefillingTarget<'a> {
  source: &'a Queue<&'static str>,
  items: Vec<&'static str>,
}

impl DrainTarget<&'static str> for RefillingTarget<'_> {
  fn add(&mut self, element: &'static str) {
    if element == "a" {
      assert_eq!(self.source.offer("z"), Ok(()));
    }
    self.items.push(element);
  }

  fn storage_address(&self) -> *const () {
    (self as *const Self).cast()
  }
}

#[test]
fn a_drain_target_offers_to_the_queue_it_drains() {
  let source = queue(3);
  source.put("a");
  source.put("b");
  let mut target = RefillingTarget { source: &source, items: Vec::new() };
  assert_eq!(source.drain_to(Some(&mut target)), 3);
  assert_eq!(target.items, ["a", "b", "z"]);
}

// A drain target that stops inside `add` until the test lets it go, to look
// at the queue from another thread while the drain runs.
struct HeldTarget {
  entered: mpsc::Sender<()>,
  go_on: mpsc::Receiver<()>,
  items: Vec<&'static str>,
}

impl DrainTarget<&'static str> for HeldTarget {
  fn add(&mut self, element: &'static str) {
    self.entered.send(()).ok();
    self.go_on.recv_timeout(TestTimeFactor::from_env().dilated(PATIENCE)).expect("the test lets the drain go on");
    self.items.push(element);
  }

  fn storage_address(&self) -> *const () {
    (self as *const Self).cast()
  }
}

const PATIENCE: Duration = Duration::from_secs(5);
// How long the reader is given to show that it waits.
const WINDOW: Duration = Duration::from_millis(100);

#[test]
fn another_thread_waits_for_a_drain_to_end() {
  let source = Arc::new(queue(2));
  source.put("a");
  source.put("b");
  let (entered, started) = mpsc::channel();
  let (go_on_tx, go_on) = mpsc::channel();
  let draining = Arc::clone(&source);
  let drainer = thread::spawn(move || {
    let mut target = HeldTarget { entered, go_on, items: Vec::new() };
    draining.drain_to(Some(&mut target))
  });
  started.recv_timeout(TestTimeFactor::from_env().dilated(PATIENCE)).expect("the drain is inside its first add");
  let (size_tx, size_rx) = mpsc::channel();
  let reading = Arc::clone(&source);
  let reader = thread::spawn(move || size_tx.send(reading.len()).expect("the test reads the size"));
  assert!(
    size_rx.recv_timeout(TestTimeFactor::from_env().dilated(WINDOW)).is_err(),
    "the size read waits while the drain holds the queue"
  );
  go_on_tx.send(()).expect("the drain goes on");
  started.recv_timeout(TestTimeFactor::from_env().dilated(PATIENCE)).expect("the drain is inside its second add");
  assert!(size_rx.recv_timeout(TestTimeFactor::from_env().dilated(WINDOW)).is_err(), "the size read still waits");
  go_on_tx.send(()).expect("the drain goes on");
  assert_eq!(drainer.join().expect("the drain"), 2);
  assert_eq!(
    size_rx.recv_timeout(TestTimeFactor::from_env().dilated(PATIENCE)).expect("the size read ends after the drain"),
    0
  );
  reader.join().expect("the reader");
}

thread_local! {
  static WATCHED: RefCell<Option<Arc<Queue<Probe>>>> = const { RefCell::new(None) };
}

// An element whose equality reads the size of the queue that holds it.
#[derive(Clone, Debug)]
struct Probe(u32);

impl PartialEq for Probe {
  fn eq(&self, other: &Self) -> bool {
    WATCHED.with(|watched| {
      if let Some(queue) = watched.borrow().as_ref() {
        let _size = queue.len();
      }
    });
    self.0 == other.0
  }
}

// Pekko's `LinkedList.contains` walks the list while `equals` runs; an
// `equals` that changed the list would make the walk throw
// `ConcurrentModificationException`. The queue refuses a call from inside a
// call of its backing queue outright (docs/pekko-differences.md).
#[test]
fn a_call_from_inside_an_element_equality_panics() {
  let watched = Arc::new(queue(2));
  watched.put(Probe(1));
  WATCHED.with(|slot| *slot.borrow_mut() = Some(Arc::clone(&watched)));
  let inside = panic::catch_unwind(AssertUnwindSafe(|| watched.contains(&Probe(1))));
  WATCHED.with(|slot| *slot.borrow_mut() = None);
  assert!(inside.is_err(), "the call from inside the equality must panic");
  assert_eq!(watched.len(), 1, "the queue is usable again after the panic");
}

// The iterator's `remove` takes out the very element `next` returned, as
// Pekko's does by `eq` (`BoundedBlockingQueue.scala:265-276`, #1768): an
// equal element put in after the snapshot is another element and stays.
#[test]
fn iterator_remove_takes_out_the_element_it_returned_and_not_an_equal_one() {
  let source = queue(2);
  source.put(String::from("a"));
  let mut iterator = source.iterator();
  assert_eq!(iterator.next().as_deref(), Some("a"));
  assert_eq!(source.poll().as_deref(), Some("a"));
  source.put(String::from("a"));
  iterator.remove();
  assert_eq!(source.to_vec(), [String::from("a")], "the equal element put in later is not the one returned");
}

#[test]
fn iterator_remove_takes_out_the_element_it_returned_while_the_queue_holds_it() {
  let source = queue(3);
  for element in ["a", "b", "a"] {
    source.put(String::from(element));
  }
  let mut iterator = source.iterator();
  assert_eq!(iterator.next().as_deref(), Some("a"));
  assert_eq!(iterator.next().as_deref(), Some("b"));
  assert_eq!(iterator.next().as_deref(), Some("a"));
  iterator.remove();
  assert_eq!(source.to_vec(), [String::from("a"), String::from("b")], "the last `a` returned is the one removed");
}

// With the identity of its elements (`with_identity`), the iterator's
// `remove` removes the very object `next` returned, as Pekko's does by `eq`
// (`BoundedBlockingQueue.scala:265-276`), also when that object was taken out
// and put in again after the iterator was made (#1953).
#[test]
fn iterator_remove_with_identity_takes_out_the_same_object_put_in_again() {
  let source = queue::<Arc<String>>(2).with_identity(Arc::ptr_eq);
  let object = Arc::new(String::from("a"));
  source.put(Arc::clone(&object));
  let mut iterator = source.iterator();
  assert!(Arc::ptr_eq(&iterator.next().expect("the object"), &object));
  let taken = source.poll().expect("the object");
  source.put(taken);
  iterator.remove();
  assert!(source.is_empty(), "the same object put in again is the one `next` returned");
}

#[test]
fn iterator_remove_with_identity_leaves_an_equal_other_object() {
  let source = queue::<Arc<String>>(2).with_identity(Arc::ptr_eq);
  let object = Arc::new(String::from("a"));
  source.put(Arc::clone(&object));
  let mut iterator = source.iterator();
  assert!(iterator.next().is_some());
  drop(source.poll());
  let other = Arc::new(String::from("a"));
  source.put(Arc::clone(&other));
  iterator.remove();
  let left = source.to_vec();
  assert_eq!(left.len(), 1, "an equal object that is another object stays");
  assert!(Arc::ptr_eq(&left[0], &other));
}

// Without the identity, an object put in again is another insert and stays:
// the difference docs/pekko-differences.md records for a queue whose element
// type has no identity.
#[test]
fn iterator_remove_without_identity_leaves_the_same_object_put_in_again() {
  let source = queue::<Arc<String>>(2);
  let object = Arc::new(String::from("a"));
  source.put(Arc::clone(&object));
  let mut iterator = source.iterator();
  assert!(iterator.next().is_some());
  let taken = source.poll().expect("the object");
  source.put(taken);
  iterator.remove();
  assert_eq!(source.len(), 1, "without the identity, the object put in again is another insert");
}

// The identity sees the copy `next` returned. A `Box` copy is a new object,
// so an identity by address finds nothing more, and `remove` still removes
// the insert `next` returned, by its serial.
#[test]
fn iterator_remove_with_an_identity_a_copy_does_not_keep_still_takes_out_the_insert() {
  let source = queue::<Box<i64>>(2).with_identity(|left, right| ptr::eq(left.as_ref() as *const i64, right.as_ref()));
  source.put(Box::new(1));
  source.put(Box::new(2));
  let mut iterator = source.iterator();
  assert_eq!(iterator.next().as_deref(), Some(&1));
  iterator.remove();
  assert_eq!(source.to_vec().iter().map(|boxed| **boxed).collect::<Vec<_>>(), [2]);
}
