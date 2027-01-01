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

//! The real collections behind the calls that the model knows.

use alloc::{boxed::Box, collections::VecDeque, sync::Arc, vec::Vec};
use core::{num::NonZeroUsize, sync::atomic::Ordering, time::Duration};
use std::collections::BTreeSet;

use serde::Deserialize;

use super::{
  super::{
    bounded_blocking_queue::{BackingQueue, BoundedBlockingQueue, PriorityBackingQueue, Tagged},
    double_linked_list::{DoubleLinkedList, NodeId},
    frequency_list::FrequencyList,
    index::Index,
    message_buffer::{MessageBuffer, MessageBufferMap},
    recency_list::RecencyList,
    segmented_recency_list::SegmentedRecencyList,
    typed_multi_map::{TypeFunction, TypedMultiMap},
    user_value_drop_test::{clock, NeverWaits, SecondsClock},
    wildcard_index::WildcardIndex,
  },
  brittle_test::{Brittle, Values},
};
use crate::kernel::sync::SpinLockFactory;

const NUMBERS: [u8; 3] = [1, 2, 3];

/// The collections of the model.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub(super) enum Kind {
  PriorityQueue,
  DequeQueue,
  LinkedList,
  Recency,
  Frequency,
  Segmented,
  Buffer,
  BufferMap,
  KeyIndex,
  MultiMap,
  Wildcard,
}

/// How something comes in.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub(super) enum Put {
  Fresh,
  Again,
  Another,
}

/// Which items a removal takes.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
pub(super) enum Removal {
  OneItem,
  TheHead,
  AllButOne,
  Everything,
}

/// Whether the owner still has the collection, or how it let go of it.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(super) enum Phase {
  Open,
  Unused,
  Unwound,
}

/// Lets go of `owned` as its owner does at `end`.
pub(super) fn let_go<C>(owned: C, end: Phase, values: &Values) {
  let _owned = owned;
  if end == Phase::Unwound {
    values.owner_panics();
  }
}

/// A collection that holds items. It gets the calls that the model knows for its kind, and no other.
pub(super) trait Subject {
  /// Puts in an item that is not there.
  fn put(&mut self, number: u8, values: &Values);

  /// Puts in an item that is there.
  fn put_again(&mut self, _number: u8, _values: &Values) {
    unknown()
  }

  /// Puts in another message for the buffer of an item.
  fn put_another(&mut self, _number: u8, _values: &Values) {
    unknown()
  }

  fn remove(&mut self, _removal: Removal, _number: u8, _values: &Values) {
    unknown()
  }

  /// Hands every item to the caller.
  fn take_all(&mut self, _values: &Values) -> Vec<Brittle> {
    unknown()
  }

  /// Makes a call that changes nothing, and lets go of values of its own.
  fn visit(&mut self, _values: &Values) {
    unknown()
  }

  /// Makes a copy, and lets go of it.
  fn pass_copy(&self, _end: Phase, _values: &Values) {
    unknown()
  }

  fn held(&self, values: &Values) -> BTreeSet<u8>;
}

fn unknown() -> ! {
  panic!("the model knows no such call for this collection")
}

/// An empty collection of `kind`.
pub(super) fn subject(kind: Kind) -> Box<dyn Subject> {
  match kind {
    | Kind::PriorityQueue => Box::new(queue_over(PriorityBackingQueue::stable())),
    | Kind::DequeQueue => Box::new(queue_over(VecDeque::new())),
    | Kind::LinkedList => Box::new(Linked { list: DoubleLinkedList::new(), nodes: Vec::new() }),
    | Kind::Recency => Box::new(RecencyList::new(clock())),
    | Kind::Frequency => Box::new(FrequencyList::new(false, Some(clock()))),
    | Kind::Segmented => {
      let clock = clock();
      let list = SegmentedRecencyList::new(&[3, 1], Some(clock.clone())).expect("the list has segments");
      Box::new(Segments { list, clock })
    },
    | Kind::Buffer => Box::new(MessageBuffer::empty()),
    | Kind::BufferMap => Box::new(MessageBufferMap::new()),
    | Kind::KeyIndex => Box::new(Index::new(2, Brittle::cmp)),
    | Kind::MultiMap => Box::new(TypedMultiMap::empty()),
    | Kind::Wildcard => Box::new(WildcardIndex::new()),
  }
}

fn queue_over<B: BackingQueue<Tagged<Brittle>>>(backing: B) -> BoundedBlockingQueue<Brittle, B> {
  let (not_empty, not_full) = (Box::new(NeverWaits), Box::new(NeverWaits));
  let capacity = NonZeroUsize::new(NUMBERS.len()).expect("a positive capacity");
  BoundedBlockingQueue::with_conditions(capacity, backing, &SpinLockFactory, not_empty, not_full)
    .expect("a new backing queue is empty")
}

/// The numbers for which `is_held` finds an item.
fn numbers_where(is_held: impl Fn(u8) -> bool) -> BTreeSet<u8> {
  NUMBERS.into_iter().filter(|number| is_held(*number)).collect()
}

impl<B: BackingQueue<Tagged<Brittle>>> Subject for BoundedBlockingQueue<Brittle, B> {
  fn put(&mut self, number: u8, values: &Values) {
    self.offer(values.brittle(number)).expect("the queue has room");
  }

  fn remove(&mut self, removal: Removal, number: u8, values: &Values) {
    match removal {
      | Removal::OneItem => assert!(BoundedBlockingQueue::remove(self, &values.probe(number)), "the item is there"),
      | Removal::AllButOne => {
        self.retain_all(&[values.probe(number)]);
      },
      | Removal::Everything => self.clear(),
      | Removal::TheHead => unknown(),
    }
  }

  fn take_all(&mut self, _values: &Values) -> Vec<Brittle> {
    let mut taken = Vec::new();
    self.drain_to(&mut taken).expect("a vector takes every item");
    taken
  }

  fn pass_copy(&self, end: Phase, values: &Values) {
    let_go(self.iterator(), end, values);
  }

  fn held(&self, values: &Values) -> BTreeSet<u8> {
    numbers_where(|number| self.contains(&values.probe(number)))
  }
}

struct Linked {
  list: DoubleLinkedList<Brittle>,
  nodes: Vec<NodeId>,
}

impl Subject for Linked {
  fn put(&mut self, number: u8, values: &Values) {
    self.nodes.push(self.list.append(values.brittle(number)));
  }

  fn take_all(&mut self, _values: &Values) -> Vec<Brittle> {
    self.nodes.drain(..).map(|node| self.list.remove(node).expect("the node is in the list")).collect()
  }

  fn held(&self, _values: &Values) -> BTreeSet<u8> {
    self.list.forward_iter().filter_map(|node| self.list.get(node)).map(Brittle::number).collect()
  }
}

impl Subject for RecencyList<Brittle> {
  fn put(&mut self, number: u8, values: &Values) {
    self.update(values.brittle(number));
  }

  fn put_again(&mut self, number: u8, values: &Values) {
    self.update(values.brittle(number));
  }

  fn remove(&mut self, _removal: Removal, number: u8, values: &Values) {
    RecencyList::remove(self, &values.probe(number));
  }

  fn take_all(&mut self, _values: &Values) -> Vec<Brittle> {
    self.remove_least_recent(NUMBERS.len())
  }

  fn held(&self, values: &Values) -> BTreeSet<u8> {
    numbers_where(|number| self.contains(&values.probe(number)))
  }
}

impl Subject for FrequencyList<Brittle> {
  fn put(&mut self, number: u8, values: &Values) {
    self.update(values.brittle(number));
  }

  fn put_again(&mut self, number: u8, values: &Values) {
    self.update(values.brittle(number));
  }

  fn remove(&mut self, _removal: Removal, number: u8, values: &Values) {
    FrequencyList::remove(self, values.brittle(number));
  }

  fn take_all(&mut self, _values: &Values) -> Vec<Brittle> {
    self.remove_least_frequent(NUMBERS.len())
  }

  fn held(&self, values: &Values) -> BTreeSet<u8> {
    numbers_where(|number| self.contains(&values.probe(number)))
  }
}

/// A list whose upper segment has room for one item, so that the next one there sends it back.
struct Segments {
  list: SegmentedRecencyList<Brittle>,
  clock: Arc<SecondsClock>,
}

impl Subject for Segments {
  fn put(&mut self, number: u8, values: &Values) {
    self.list.update(values.brittle(number));
  }

  fn put_again(&mut self, number: u8, values: &Values) {
    self.list.update(values.brittle(number));
  }

  fn take_all(&mut self, _values: &Values) -> Vec<Brittle> {
    self.clock.0.fetch_add(10, Ordering::SeqCst);
    self.list.remove_overall_least_recent_outside(Duration::from_secs(5)).expect("the list has a clock")
  }

  fn held(&self, values: &Values) -> BTreeSet<u8> {
    numbers_where(|number| self.list.contains(&values.probe(number)))
  }
}

impl Subject for MessageBuffer<Brittle, Brittle> {
  fn put(&mut self, number: u8, values: &Values) {
    self.append(values.brittle(number), values.brittle(number));
  }

  fn remove(&mut self, removal: Removal, number: u8, _values: &Values) {
    match removal {
      | Removal::OneItem => self.filter_not(|message, _| message.number() == number),
      | Removal::TheHead => self.drop_head(),
      | Removal::AllButOne => self.filter_not(|message, _| message.number() != number),
      | Removal::Everything => self.filter_not(|_, _| true),
    }
  }

  fn pass_copy(&self, end: Phase, values: &Values) {
    let_go(self.clone(), end, values);
  }

  fn held(&self, _values: &Values) -> BTreeSet<u8> {
    let mut held = BTreeSet::new();
    self.for_each(|message, _| {
      held.insert(message.number());
    });
    held
  }
}

impl Subject for MessageBufferMap<Brittle, Brittle, Brittle> {
  fn put(&mut self, number: u8, values: &Values) {
    self.append(values.brittle(number), values.brittle(number), values.brittle(number));
  }

  fn put_again(&mut self, number: u8, values: &Values) {
    self.add(values.brittle(number));
  }

  fn put_another(&mut self, number: u8, values: &Values) {
    self.append(values.brittle(number), values.brittle(number), values.brittle(number));
  }

  fn remove(&mut self, _removal: Removal, number: u8, values: &Values) {
    MessageBufferMap::remove(self, &values.probe(number));
  }

  fn pass_copy(&self, end: Phase, values: &Values) {
    let_go(self.clone(), end, values);
  }

  fn held(&self, values: &Values) -> BTreeSet<u8> {
    numbers_where(|number| self.contains(&values.probe(number)))
  }
}

impl Subject for Index<Brittle, Brittle> {
  fn put(&mut self, number: u8, values: &Values) {
    assert!(Index::put(self, values.brittle(number), values.brittle(number)), "the pair is new");
  }

  fn put_again(&mut self, number: u8, values: &Values) {
    assert!(!Index::put(self, values.brittle(number), values.brittle(number)), "the pair is there");
  }

  fn remove(&mut self, removal: Removal, number: u8, values: &Values) {
    if matches!(removal, Removal::Everything) {
      self.clear();
    } else {
      let probe = values.probe(number);
      assert!(Index::remove(self, &probe, &probe), "the pair is there");
    }
  }

  fn take_all(&mut self, values: &Values) -> Vec<Brittle> {
    NUMBERS.into_iter().filter_map(|number| self.remove_key(&values.probe(number))).flatten().collect()
  }

  fn visit(&mut self, values: &Values) {
    self.for_each(|_, _| {});
    for number in NUMBERS {
      assert!(self.find_value(&values.probe(number), |_| false).is_none(), "no value is wanted");
    }
  }

  fn held(&self, _values: &Values) -> BTreeSet<u8> {
    self.keys().into_iter().map(Brittle::into_number).collect()
  }
}

/// The type function of a map whose keys and values are both brittle.
struct BrittleToBrittle;

impl TypeFunction<Brittle> for BrittleToBrittle {
  type Value = Brittle;
}

impl Subject for TypedMultiMap<Brittle, BrittleToBrittle> {
  fn put(&mut self, number: u8, values: &Values) {
    *self = self.inserted(&values.probe(number), values.brittle(number));
  }

  fn put_again(&mut self, number: u8, values: &Values) {
    *self = self.inserted(&values.probe(number), values.brittle(number));
  }

  fn remove(&mut self, _removal: Removal, number: u8, values: &Values) {
    let probe = values.probe(number);
    *self = self.removed(&probe, &probe);
  }

  fn visit(&mut self, values: &Values) {
    *self = self.concat(self);
    for number in NUMBERS {
      drop(self.key_removed(&values.probe(number)));
    }
  }

  fn pass_copy(&self, end: Phase, values: &Values) {
    let_go(self.clone(), end, values);
  }

  fn held(&self, _values: &Values) -> BTreeSet<u8> {
    self.key_set().map(Brittle::number).collect()
  }
}

/// A child, a child with a suffix below it, and a path of the other tree.
const PATTERNS: [&[&str]; 3] = [&["a"], &["a", "b*"], &["f", "**"]];
const PATHS: [&[&str]; 3] = [&["a"], &["a", "bc"], &["f", "g"]];

impl Subject for WildcardIndex<Brittle> {
  fn put(&mut self, number: u8, values: &Values) {
    self.insert_mut(PATTERNS[usize::from(number) - 1], values.brittle(number)).expect("the pattern is valid");
  }

  fn put_again(&mut self, number: u8, values: &Values) {
    Subject::put(self, number, values);
  }

  fn visit(&mut self, values: &Values) {
    assert!(self.insert_mut(&["x**"], values.brittle(1)).is_err(), "the pattern is refused");
    self.insert_mut(&[], values.brittle(1)).expect("no pattern has no effect");
  }

  fn held(&self, _values: &Values) -> BTreeSet<u8> {
    PATHS.into_iter().filter_map(|path| self.find(path)).map(Brittle::number).collect()
  }
}
