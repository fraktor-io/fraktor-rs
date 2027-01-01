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

//! Values of the user that panic as a collection lets go of them (#4089). A second panic while the
//! first one unwinds aborts the process. So every case runs in a child process of this binary,
//! whose end is part of the check.
//!
//! Not a port of a Pekko case: Pekko leaves these values to the garbage collector, which fails nobody.

use alloc::{boxed::Box, collections::VecDeque, format, string::String, sync::Arc, vec::Vec};
use core::{
  cmp::Ordering,
  fmt,
  num::NonZeroUsize,
  sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AtomicOrdering},
  time::Duration,
};
use std::{
  env,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  process::Command,
};

use fraktor_actor_port::{Clock, ConditionTicket, QueueCondition};

use super::{
  bounded_blocking_queue::{BackingQueue, BoundedBlockingQueue, PriorityBackingQueue, Tagged},
  double_linked_list::DoubleLinkedList,
  frequency_list::FrequencyList,
  index::Index,
  message_buffer::{MessageBuffer, MessageBufferMap},
  recency_list::RecencyList,
  segmented_recency_list::SegmentedRecencyList,
  typed_multi_map::{TypeFunction, TypedMultiMap},
  wildcard_index::WildcardIndex,
};
use crate::kernel::{drop_one_by_one::DropOneByOne, sync::SpinLockFactory};

const IN_CHILD: &str = "FRAKTOR_COLLECTIONS_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn(&Bombs)) {
  if env::var_os(IN_CHILD).is_some() {
    return body(&Bombs::default());
  }
  let (_, module) = module_path!().split_once("::").expect("the module has a crate before it");
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Whether the values that share it panic as they go, and how many have done so.
#[derive(Default)]
struct Fuse {
  armed: AtomicBool,
  drops: AtomicUsize,
}

/// The panic of an owner, which the values that it holds must not hide.
struct OwnPanic;

/// Makes the values of one case.
#[derive(Default)]
struct Bombs(Arc<Fuse>);

impl Bombs {
  fn bomb(&self, number: u8) -> Bomb {
    Bomb { number, fuse: Arc::clone(&self.0) }
  }

  /// Runs `body`, in which every drop of a value panics. No such panic may leave it.
  fn armed<R>(&self, body: impl FnOnce() -> R) -> R {
    self.0.armed.store(true, AtomicOrdering::SeqCst);
    let outcome = catch_unwind(AssertUnwindSafe(body));
    self.0.armed.store(false, AtomicOrdering::SeqCst);
    outcome.unwrap_or_else(|_| panic!("the drop of a value fails the caller"))
  }

  /// Lets `body` drop `count` values, all of which panic.
  #[track_caller]
  fn go_off(&self, count: usize, body: impl FnOnce()) {
    self.0.drops.store(0, AtomicOrdering::SeqCst);
    self.armed(body);
    assert_eq!(self.0.drops.load(AtomicOrdering::SeqCst), count, "each of these values goes once");
  }

  /// Drops what `make` makes, which holds `count` values: by itself, and behind a panic of its owner.
  #[track_caller]
  fn go_with<C>(&self, count: usize, make: impl Fn() -> C) {
    let made = make();
    self.go_off(count, || drop(made));
    let made = make();
    self.go_off(count, || {
      let outcome = catch_unwind(AssertUnwindSafe(|| {
        let _made = made;
        panic_any(OwnPanic);
      }));
      assert!(outcome.is_err_and(|payload| payload.is::<OwnPanic>()), "the panic of the owner goes on");
    });
  }
}

/// A value of the user whose drop panics once its fuse is armed, also while another panic unwinds.
#[derive(Clone)]
struct Bomb {
  number: u8,
  fuse: Arc<Fuse>,
}

impl Drop for Bomb {
  fn drop(&mut self) {
    if self.fuse.armed.load(AtomicOrdering::SeqCst) {
      self.fuse.drops.fetch_add(1, AtomicOrdering::SeqCst);
      panic!("the drop of value {} panics (expected)", self.number);
    }
  }
}

impl fmt::Debug for Bomb {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}", self.number)
  }
}

impl PartialEq for Bomb {
  fn eq(&self, other: &Self) -> bool {
    self.number == other.number
  }
}

impl Eq for Bomb {}

impl PartialOrd for Bomb {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Bomb {
  fn cmp(&self, other: &Self) -> Ordering {
    self.number.cmp(&other.number)
  }
}

fn numbers<'a>(values: impl IntoIterator<Item = &'a Bomb>) -> Vec<u8> {
  values.into_iter().map(|value| value.number).collect()
}

/// Checks the values that a collection handed out, whose drops belong to the caller.
#[track_caller]
fn assert_handed_out(values: Vec<Bomb>, expected: &[u8]) {
  assert_eq!(numbers(&values), expected);
  drop(DropOneByOne(values));
}

/// A condition for calls that never wait.
pub(super) struct NeverWaits;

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

/// A queue with the values 1, 2 and 3 over `backing`.
fn queue_over<B: BackingQueue<Tagged<Bomb>>>(bombs: &Bombs, backing: B) -> BoundedBlockingQueue<Bomb, B> {
  let (not_empty, not_full) = (Box::new(NeverWaits), Box::new(NeverWaits));
  let capacity = NonZeroUsize::new(4).expect("a positive capacity");
  let queue = BoundedBlockingQueue::with_conditions(capacity, backing, &SpinLockFactory, not_empty, not_full)
    .expect("a new backing queue is empty");
  for number in 1..=3 {
    queue.offer(bombs.bomb(number)).unwrap_or_else(|_| panic!("the queue has room"));
  }
  queue
}

#[test]
fn a_priority_queue() {
  in_a_child_process("a_priority_queue", |bombs| {
    bombs.go_with(3, || queue_over(bombs, PriorityBackingQueue::stable()));
    let queue = queue_over(bombs, PriorityBackingQueue::stable());
    bombs.go_off(3, || queue.clear());
    assert!(queue.is_empty());
    let queue = queue_over(bombs, PriorityBackingQueue::stable());
    let kept = [bombs.bomb(2)];
    bombs.go_off(2, || assert!(queue.retain_all(&kept)));
    assert_eq!(numbers(&queue.to_vec()), [2]);
  });
}

#[test]
fn a_queue_over_a_deque_removes_values() {
  in_a_child_process("a_queue_over_a_deque_removes_values", |bombs| {
    let queue = queue_over(bombs, VecDeque::new());
    bombs.go_off(3, || queue.clear());
    assert!(queue.is_empty());
    let queue = queue_over(bombs, VecDeque::new());
    let kept = [bombs.bomb(2)];
    bombs.go_off(2, || assert!(queue.retain_all(&kept)));
    assert_eq!(numbers(&queue.to_vec()), [2]);
    bombs.go_off(1, || assert!(queue.remove(&kept[0])));
    assert!(queue.is_empty());
  });
}

#[test]
fn an_iterator_of_a_queue() {
  in_a_child_process("an_iterator_of_a_queue", |bombs| {
    let queue = queue_over(bombs, PriorityBackingQueue::stable());
    bombs.go_with(3, || queue.iterator());
  });
}

#[test]
fn a_double_linked_list() {
  in_a_child_process("a_double_linked_list", |bombs| {
    bombs.go_with(2, || {
      let mut list = DoubleLinkedList::new();
      list.append(bombs.bomb(1));
      list.append(bombs.bomb(2));
      list
    });
  });
}

/// A clock that stands at the seconds it holds.
pub(super) struct SecondsClock(pub(super) AtomicU64);

impl Clock for SecondsClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(AtomicOrdering::SeqCst))
  }
}

pub(super) fn clock() -> Arc<SecondsClock> {
  Arc::new(SecondsClock(AtomicU64::new(0)))
}

/// A list that holds each of the values 1, 2 and 3 twice: by its value and by its recency.
fn recency_list(bombs: &Bombs) -> RecencyList<Bomb> {
  let mut list = RecencyList::new(clock());
  for number in 1..=3 {
    list.update(bombs.bomb(number));
  }
  list
}

#[test]
fn a_recency_list() {
  in_a_child_process("a_recency_list", |bombs| {
    bombs.go_with(6, || recency_list(bombs));
  });
}

#[test]
fn a_recency_list_lets_go_of_its_copies() {
  in_a_child_process("a_recency_list_lets_go_of_its_copies", |bombs| {
    let mut list = recency_list(bombs);
    let first = bombs.bomb(1);
    bombs.go_off(2, || assert_eq!(list.remove(&first).len(), 2));
    assert_handed_out(bombs.armed(|| list.remove_least_recent(1)), &[2]);
    bombs.armed(|| assert_eq!(list.update(bombs.bomb(3)).len(), 1));
    assert_eq!(numbers(list.least_to_most_recent()), [3]);
  });
}

/// A list that holds each of the values 1, 2 and 3 three times, the last one in another bucket.
fn frequency_list(bombs: &Bombs) -> FrequencyList<Bomb> {
  let mut list = FrequencyList::new(false, Some(clock()));
  for number in [1, 2, 3, 3] {
    list.update(bombs.bomb(number));
  }
  list
}

#[test]
fn a_frequency_list() {
  in_a_child_process("a_frequency_list", |bombs| {
    bombs.go_with(9, || frequency_list(bombs));
  });
}

#[test]
fn a_frequency_list_lets_go_of_its_copies() {
  in_a_child_process("a_frequency_list_lets_go_of_its_copies", |bombs| {
    let mut list = frequency_list(bombs);
    assert_handed_out(bombs.armed(|| list.remove_least_frequent(1)), &[1]);
    assert_handed_out(bombs.armed(|| list.remove_most_frequent(1)), &[3]);
    assert_eq!(numbers(list.overall_least_to_most_recent()), [2]);
  });
}

/// The caller hands over a value that is there already, or one that only names what has to go.
#[test]
fn a_frequency_list_lets_go_of_the_values_of_its_caller() {
  in_a_child_process("a_frequency_list_lets_go_of_the_values_of_its_caller", |bombs| {
    let mut list = frequency_list(bombs);
    bombs.go_off(1, || assert_eq!(list.update(bombs.bomb(1)).len(), 3));
    bombs.go_off(4, || assert_eq!(list.remove(bombs.bomb(1)).len(), 2));
    bombs.go_off(1, || assert_eq!(list.remove(bombs.bomb(1)).len(), 2));
    assert_eq!(numbers(list.overall_least_to_most_recent()), [2, 3]);
  });
}

/// A list that holds each of the values 1, 2 and 3 three times, the last one in another segment.
fn segmented_list(bombs: &Bombs, limits: &[usize], clock: Arc<SecondsClock>) -> SegmentedRecencyList<Bomb> {
  let mut list = SegmentedRecencyList::new(limits, Some(clock)).expect("the list has segments");
  for number in [1, 2, 3, 3] {
    list.update(bombs.bomb(number));
  }
  list
}

#[test]
fn a_segmented_recency_list() {
  in_a_child_process("a_segmented_recency_list", |bombs| {
    bombs.go_with(9, || segmented_list(bombs, &[4, 4], clock()));
  });
}

#[test]
fn a_segmented_recency_list_lets_go_of_its_copies() {
  in_a_child_process("a_segmented_recency_list_lets_go_of_its_copies", |bombs| {
    let mut list = segmented_list(bombs, &[0, 1], clock());
    assert_handed_out(bombs.armed(|| list.remove_least_recent_over_limit()), &[1, 2]);

    let clock = clock();
    let mut list = segmented_list(bombs, &[4, 4], clock.clone());
    clock.0.store(10, AtomicOrdering::SeqCst);
    let removed = bombs.armed(|| list.remove_overall_least_recent_outside(Duration::from_secs(5)));
    assert_handed_out(removed.expect("the list has a clock"), &[1, 2, 3]);
    assert!(list.is_empty());
  });
}

/// The upper segment has room for one value, so the next one there sends it back.
#[test]
fn a_segmented_recency_list_moves_values() {
  in_a_child_process("a_segmented_recency_list_moves_values", |bombs| {
    let mut list = segmented_list(bombs, &[4, 1], clock());
    bombs.go_off(2, || assert_eq!(list.update(bombs.bomb(1)).len(), 3));
    assert_eq!(numbers(list.least_to_most_recent_of(0)), [2, 3]);
    assert_eq!(numbers(list.least_to_most_recent_of(1)), [1]);
  });
}

/// A buffer with two entries, whose messages and senders all panic.
fn message_buffer(bombs: &Bombs) -> MessageBuffer<Bomb, Bomb> {
  let mut buffer = MessageBuffer::empty();
  buffer.append(bombs.bomb(1), bombs.bomb(2)).append(bombs.bomb(3), bombs.bomb(4));
  buffer
}

#[test]
fn a_message_buffer() {
  in_a_child_process("a_message_buffer", |bombs| {
    bombs.go_with(4, || message_buffer(bombs));
    bombs.go_with(4, || {
      let buffer = message_buffer(bombs);
      let copy = buffer.clone();
      assert_eq!(copy.size(), buffer.size());
      copy
    });
  });
}

#[test]
fn a_message_buffer_lets_go_of_entries() {
  in_a_child_process("a_message_buffer_lets_go_of_entries", |bombs| {
    let mut buffer = message_buffer(bombs);
    bombs.go_off(2, || buffer.drop_head());
    assert_eq!(buffer.head().map(|(message, sender)| (message.number, sender.number)), Some((3, 4)));
    let mut buffer = message_buffer(bombs);
    bombs.go_off(4, || buffer.filter_not(|_, _| true));
    assert!(buffer.is_empty());
  });
}

/// A map with two buffers, each with one entry.
fn message_buffer_map(bombs: &Bombs) -> MessageBufferMap<Bomb, Bomb, Bomb> {
  let mut map = MessageBufferMap::new();
  map.append(bombs.bomb(1), bombs.bomb(2), bombs.bomb(3));
  map.append(bombs.bomb(4), bombs.bomb(5), bombs.bomb(6));
  map
}

#[test]
fn a_message_buffer_map() {
  in_a_child_process("a_message_buffer_map", |bombs| {
    bombs.go_with(6, || message_buffer_map(bombs));
  });
}

#[test]
fn a_message_buffer_map_lets_go_of_ids_and_buffers() {
  in_a_child_process("a_message_buffer_map_lets_go_of_ids_and_buffers", |bombs| {
    let mut map = message_buffer_map(bombs);
    bombs.go_off(1, || map.append(bombs.bomb(1), bombs.bomb(7), bombs.bomb(8)));
    bombs.go_off(1, || map.add(bombs.bomb(1)));
    assert_eq!(map.total_size(), 3);
    let first = bombs.bomb(1);
    bombs.go_off(5, || map.remove(&first));
    assert!(!map.contains(&first) && map.size() == 1);
  });
}

/// An index with the values 1 and 2 at the key 1, and the value 2 at the key 2.
fn index(bombs: &Bombs) -> Index<Bomb, Bomb> {
  let index = Index::new(2, Bomb::cmp);
  for (key, value) in [(1, 1), (1, 2), (2, 2)] {
    assert!(index.put(bombs.bomb(key), bombs.bomb(value)));
  }
  index
}

#[test]
fn an_index() {
  in_a_child_process("an_index", |bombs| {
    bombs.go_with(5, || index(bombs));
    let index = index(bombs);
    bombs.go_off(5, || index.clear());
    assert!(index.is_empty());
  });
}

#[test]
fn an_index_lets_go_of_a_duplicate_and_of_copies() {
  in_a_child_process("an_index_lets_go_of_a_duplicate_and_of_copies", |bombs| {
    let index = index(bombs);
    bombs.go_off(2, || assert!(!index.put(bombs.bomb(1), bombs.bomb(1))));
    let mut pairs = Vec::new();
    bombs.go_off(6, || index.for_each(|key, value| pairs.push((key.number, value.number))));
    assert_eq!(pairs, [(1, 1), (1, 2), (2, 2)]);
    assert_handed_out(bombs.armed(|| index.values()), &[1, 2]);
  });
}

/// The type function of a map whose keys and values all panic.
struct BombToBomb;

impl TypeFunction<Bomb> for BombToBomb {
  type Value = Bomb;
}

#[test]
fn a_typed_multi_map() {
  in_a_child_process("a_typed_multi_map", |bombs| {
    bombs.go_with(5, || {
      let (one, two) = (bombs.bomb(1), bombs.bomb(2));
      let map = TypedMultiMap::<Bomb, BombToBomb>::empty().inserted(&one, bombs.bomb(3)).inserted(&one, bombs.bomb(4));
      map.inserted(&two, bombs.bomb(5))
    });
  });
}

/// Every call makes another map, and the one before goes behind it.
#[test]
fn a_typed_multi_map_lets_go_of_keys_and_values() {
  in_a_child_process("a_typed_multi_map_lets_go_of_keys_and_values", |bombs| {
    let (one, two, three, four) = (bombs.bomb(1), bombs.bomb(2), bombs.bomb(3), bombs.bomb(4));
    let values = |map: &TypedMultiMap<Bomb, BombToBomb>, key: &Bomb| numbers(map.get(key));
    let map = TypedMultiMap::<Bomb, BombToBomb>::empty().inserted(&one, bombs.bomb(3)).inserted(&two, bombs.bomb(4));

    let map = bombs.armed(|| map.inserted(&one, bombs.bomb(3)));
    assert_eq!(values(&map, &one), [3]);
    let map = bombs.armed(|| map.inserted(&one, bombs.bomb(4)).concat(&map).concat(&map));
    assert_eq!((values(&map, &one), values(&map, &two)), ([3].into(), [4].into()));
    let map = bombs.armed(|| map.set_all(&one, [bombs.bomb(4), bombs.bomb(4)]));
    assert_eq!(values(&map, &one), [4]);
    let map = bombs.armed(|| map.value_removed(&four).inserted(&two, bombs.bomb(3)).removed(&two, &three));
    assert_eq!(map.key_set().count(), 0);
    let map = map.inserted(&one, bombs.bomb(3));
    let map = bombs.armed(|| map.key_removed(&one));
    assert_eq!(map.key_set().count(), 0);
  });
}

#[test]
fn a_wildcard_index() {
  in_a_child_process("a_wildcard_index", |bombs| {
    bombs.go_with(6, || {
      let mut index = WildcardIndex::new();
      let paths: [&[&str]; 6] = [&["a"], &["a", "b"], &["a", "c"], &["d*"], &["e*"], &["f", "**"]];
      for (path, number) in paths.into_iter().zip(1..) {
        index.insert_mut(path, bombs.bomb(number)).expect("the path is valid");
      }
      index
    });
  });
}

#[test]
fn a_wildcard_index_lets_go_of_a_value() {
  in_a_child_process("a_wildcard_index_lets_go_of_a_value", |bombs| {
    let mut index = WildcardIndex::new();
    index.insert_mut(&["a"], bombs.bomb(1)).expect("the path is valid");
    bombs.go_off(1, || index.insert_mut(&["a"], bombs.bomb(2)).expect("the path is valid"));
    assert_eq!(index.find(&["a"]).map(|value| value.number), Some(2));
    bombs.go_off(1, || assert!(index.insert_mut(&["b**"], bombs.bomb(3)).is_err()));
    bombs.go_off(1, || index.insert_mut(&[], bombs.bomb(4)).expect("no path has no effect"));
  });
}

/// What the buffers print does not tell how they hold their entries.
#[test]
fn a_message_buffer_prints_its_entries() {
  let mut buffer = MessageBuffer::empty();
  buffer.append("message", 1).append("other", 2);
  assert_eq!(format!("{buffer:?}"), r#"MessageBuffer { entries: [("message", 1), ("other", 2)] }"#);
}
