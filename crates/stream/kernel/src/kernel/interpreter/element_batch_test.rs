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

extern crate fraktor_actor;

use alloc::{
  boxed::Box,
  string::{String, ToString},
  sync::Arc,
  vec,
  vec::Vec,
};
use core::{
  ptr::from_ref,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::panic;

use super::{ElementBatch, ElementCell, ElementPayload};
use crate::kernel::{
  error::StreamError,
  interpreter::{typed_cell::TypedCell, typed_run::TypedRun},
};

const CAPACITY: usize = 4;

fn typed<T: Send + 'static>(element: T) -> ElementPayload {
  ElementPayload::Cell(Box::new(TypedCell::new(element)))
}

fn boxed<T: Send + 'static>(element: T) -> ElementPayload {
  ElementPayload::Boxed(Box::new(element))
}

/// Returns the element as text, whatever holds it.
fn text(payload: ElementPayload) -> String {
  let element = match payload {
    | ElementPayload::Boxed(element) => element,
    | ElementPayload::Cell(mut cell) => cell.take_erased().expect("a full cell"),
  };
  match element.downcast::<u32>() {
    | Ok(number) => number.to_string(),
    | Err(other) => (*other.downcast::<&str>().expect("a number or a text")).into(),
  }
}

fn drained(mut batch: ElementBatch) -> Vec<String> {
  let mut texts = vec![];
  while let Some(payload) = batch.pop(&mut None) {
    texts.push(text(payload));
  }
  assert!(batch.is_empty());
  texts
}

/// Every mix of typed and boxed elements of two types, in every order.
fn mixes() -> impl Iterator<Item = ElementBatch> {
  (0..256_u32).map(|mix| {
    let mut batch = ElementBatch::new(CAPACITY);
    for position in 0..4_u32 {
      let cell = batch.push(match (mix >> (2 * position)) & 3 {
        | 0 => typed(position),
        | 1 => boxed(position),
        | 2 => typed(["0", "1", "2", "3"][position as usize]),
        | _ => boxed(["0", "1", "2", "3"][position as usize]),
      });
      drop(cell);
      assert_eq!(batch.len(), position as usize + 1);
    }
    batch
  })
}

#[test]
fn a_batch_keeps_the_order_of_every_mix() {
  for batch in mixes() {
    assert_eq!(drained(batch), ["0", "1", "2", "3"]);
  }
}

#[test]
fn elements_that_move_to_another_batch_keep_their_order() {
  let starts: [fn() -> Vec<ElementPayload>; 3] = [Vec::new, || vec![typed(9_u32)], || vec![boxed("9")]];
  for start in starts {
    for mut from in mixes() {
      let mut to = ElementBatch::new(CAPACITY);
      for payload in start() {
        drop(to.push(payload));
      }
      let before = to.len();
      while !from.is_empty() {
        to.push_first_of(&mut from);
      }
      assert_eq!(drained(to)[before..], ["0", "1", "2", "3"]);
    }
  }
}

#[test]
fn a_typed_element_leaves_its_cell_and_moves_into_the_spare() {
  let mut batch = ElementBatch::new(CAPACITY);
  let mut spare = batch.push(typed(1_u32));
  let address = |cell: &Option<Box<dyn ElementCell>>| cell.as_deref().map(|cell| from_ref(cell).addr());
  let emptied = address(&spare);
  assert!(emptied.is_some(), "the cell comes back");
  let Some(ElementPayload::Cell(mut cell)) = batch.pop(&mut spare) else { panic!("a typed element is in a cell") };
  assert!(spare.is_none());
  assert_eq!(cell.as_any_mut().downcast_mut::<TypedCell<u32>>().and_then(TypedCell::take), Some(1));
  assert_eq!(address(&Some(cell)), emptied);
}

#[test]
fn an_empty_batch_leaves_the_spare_alone() {
  let mut batch = ElementBatch::new(CAPACITY);
  let mut spare = batch.push(typed(1_u32));
  drop(batch.pop(&mut None));
  assert!(batch.pop(&mut spare).is_none() && spare.is_some());
}

#[test]
fn a_boxed_element_keeps_its_box() {
  let element = Box::new([7_u64; 9]);
  let address = from_ref(&*element).addr();
  let mut from = ElementBatch::new(CAPACITY);
  assert!(from.push(ElementPayload::Boxed(element)).is_none());
  let mut to = ElementBatch::new(CAPACITY);
  to.push_first_of(&mut from);
  let Some(ElementPayload::Boxed(element)) = to.pop(&mut None) else { panic!("the element is in its box") };
  assert_eq!(from_ref(element.downcast_ref::<[u64; 9]>().unwrap()).addr(), address);
}

/// Returns where the first element of the run lies.
fn run_address(batch: &mut ElementBatch) -> usize {
  let run = TypedRun::<u32>::open(&mut batch.run, CAPACITY).expect("a run of numbers");
  from_ref(run.front().expect("an element")).addr()
}

#[test]
fn an_element_beside_the_run_does_not_move_it() {
  for other in [|| boxed(9_u32), || typed("9")] {
    let mut batch = ElementBatch::new(CAPACITY);
    drop(batch.push(typed(0_u32)));
    let address = run_address(&mut batch);
    assert!(batch.push(other()).is_none(), "the element keeps its box or cell");
    assert!(batch.push(typed(1_u32)).is_some(), "the run goes on behind it");
    assert_eq!(run_address(&mut batch), address);
    assert_eq!(drained(batch), ["0", "9", "1"]);
  }
}

#[test]
fn a_taken_batch_holds_the_elements_and_a_dropped_one_drops_them() {
  let element = Arc::new(());
  for payload in [typed::<Arc<()>>, boxed::<Arc<()>>] {
    let mut batch = ElementBatch::new(CAPACITY);
    drop(batch.push(payload(element.clone())));
    drop(batch.push(payload(element.clone())));
    let taken = batch.take();
    assert!(batch.is_empty() && taken.len() == 2);
    assert_eq!(Arc::strong_count(&element), 3);
    drop(taken);
    assert_eq!(Arc::strong_count(&element), 1);
  }
}

/// Panics when it is dropped, also while another panic unwinds.
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
  fn drop(&mut self) {
    panic!("bomb {}", self.0.fetch_add(1, Ordering::SeqCst));
  }
}

/// A dropped batch drops each element alone, so that two panics never meet (#3885).
#[test]
fn a_dropped_batch_drops_every_element_when_every_destructor_panics() {
  let drops = Arc::new(AtomicUsize::new(0));
  let mut batch = ElementBatch::new(CAPACITY);
  for _ in 0..2 {
    batch.push(typed(Bomb(drops.clone())));
    batch.push(boxed(Bomb(drops.clone())));
  }
  let panic = panic::catch_unwind(panic::AssertUnwindSafe(|| drop(batch))).expect_err("the first panic goes on");
  assert_eq!(StreamError::from_panic_payload(panic).to_string(), "bomb 0");
  assert_eq!(drops.load(Ordering::SeqCst), 4);
}
