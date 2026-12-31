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

//! What a connection does with its cell. When an element is dropped is in `tests/element_drop_test.rs`.

extern crate fraktor_actor;

use std::{
  boxed::Box,
  error::Error,
  fmt,
  panic::{catch_unwind, AssertUnwindSafe},
  prelude::v1::*,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
  vec,
};

use fraktor_actor_kernel::kernel::message::Message;

use super::{Connection, ElementPayload, TypedCell};
use crate::kernel::{
  error::StreamError,
  interpreter::{ElementBatch, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{SharedSourceMessage, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

fn connection() -> Connection {
  Connection::new(Some((0, 0)), Some((1, 0)))
}

/// Returns whether the connection has an empty cell for `T`.
fn has_spare<T: Send + 'static>(connection: &mut Connection) -> bool {
  let Some(cell) = &mut connection.spare else { return false };
  let Some(cell) = cell.as_any_mut().downcast_mut::<TypedCell<T>>() else { return false };
  assert!(cell.take().is_none(), "a spare cell is empty");
  true
}

#[test]
fn every_way_out_of_a_slot_leaves_the_cell_empty_for_the_next_element() {
  let ways: [fn(&mut Connection); 8] = [
    |connection| assert_eq!(connection.take::<u32>(), Some(7)),
    |connection| assert_eq!(*connection.take_delivered_slot().unwrap().downcast::<u32>().unwrap(), 7),
    // The output boundary moves the element into its batch.
    |connection| {
      let payload = connection.take_payload().unwrap();
      let emptied = ElementBatch::new(1).push(payload).unwrap();
      connection.give_back(ElementPayload::Cell(emptied));
    },
    // The output boundary has ended and drops the element.
    |connection| {
      let payload = connection.take_payload().unwrap();
      connection.give_back(payload);
    },
    Connection::clear_delivered_slot,
    // Nothing is pending, so the delivered element is overwritten with nothing.
    Connection::deliver_slot,
    |connection| {
      connection.put(8_u32);
      connection.clear_delivered_slot();
      connection.discard_pending();
    },
    |connection| {
      connection.put(8_u32);
      connection.clear_delivered_slot();
      connection.set_slot(None);
    },
  ];
  for leave in ways {
    let mut connection = connection();
    connection.put(7_u32);
    connection.deliver_slot();
    assert!(connection.spare.is_none(), "the cell is in the slot");
    leave(&mut connection);
    assert!(!connection.has_any_payload());
    assert!(has_spare::<u32>(&mut connection));
  }
}

#[test]
fn a_connection_that_gets_a_filled_cell_keeps_no_other_one() {
  let mut connection = connection();
  connection.put(1_u32);
  connection.discard_pending();
  let mut lent = connection.lend_spare();
  connection.put_payload(ElementPayload::Cell(TypedCell::filled(&mut lent, 2_u32)));
  assert!(lent.is_none() && connection.spare.is_none(), "the lent cell is in the slot");
  connection.deliver_slot();
  assert_eq!(connection.take::<u32>(), Some(2));
  assert!(has_spare::<u32>(&mut connection));

  connection.put_payload(ElementPayload::Cell(Box::new(TypedCell::new(3_u32))));
  assert!(connection.spare.is_none(), "the cell of the batch replaces the spare");
  connection.put_payload(ElementPayload::Boxed(Box::new(4_u32)));
  assert!(has_spare::<u32>(&mut connection), "a box passes beside the spare");
}

#[test]
fn an_overwritten_element_is_dropped() {
  let element = Arc::new(());
  let mut connection = connection();
  connection.put(element.clone());
  connection.put(element.clone());
  assert_eq!(Arc::strong_count(&element), 2);
  connection.set_slot(Some(Box::new(element.clone())));
  assert_eq!(Arc::strong_count(&element), 2);
  connection.deliver_slot();
  connection.put(element.clone());
  assert_eq!(Arc::strong_count(&element), 3);
  connection.deliver_slot();
  assert_eq!(Arc::strong_count(&element), 2);
}

#[test]
fn a_cell_for_another_type_makes_way() {
  let mut connection = connection();
  connection.put(1_u32);
  connection.discard_pending();
  connection.put(true);
  connection.deliver_slot();
  assert_eq!(connection.take::<u32>(), None);
  assert!(connection.has_available_element(), "a miss leaves the element where it is");
  assert_eq!(connection.take::<bool>(), Some(true));
  assert!(has_spare::<bool>(&mut connection));
}

#[test]
fn an_element_that_is_large_or_has_no_size_gets_no_cell() {
  fn is_boxed<T: Send + 'static>(element: T) -> bool {
    let mut connection = connection();
    connection.put(element);
    let boxed = matches!(connection.slot, Some(ElementPayload::Boxed(_)));
    connection.discard_pending();
    assert_eq!(connection.spare.is_none(), boxed);
    boxed
  }
  assert!(!is_boxed([0_u8; 1]));
  assert!(!is_boxed([0_u8; 64]));
  assert!(is_boxed([0_u8; 65]));
  assert!(is_boxed(()));
}

#[test]
fn a_connection_that_no_stage_owns_keeps_no_cell() {
  let mut connection = connection();
  connection.put(1_u32);
  connection.discard_pending();
  connection.release_stage_owner(0);
  assert!(has_spare::<u32>(&mut connection), "the other stage still owns it");
  connection.release_stage_owner(1);
  assert!(connection.spare.is_none());

  let mut pending = self::connection();
  pending.put(1_u32);
  pending.release_stage_owner(0);
  assert!(pending.has_any_payload());
  pending.release_stage_owner(1);
  assert!(!pending.has_any_payload() && pending.spare.is_none());

  let mut delivered = self::connection();
  delivered.put(1_u32);
  delivered.deliver_slot();
  delivered.release_stage_owner(0);
  delivered.release_stage_owner(1);
  assert_eq!(delivered.take::<u32>(), Some(1), "a grabbable element outlives its stages");
  assert!(delivered.spare.is_none());
}

#[test]
fn a_cleared_connection_keeps_no_cell() {
  let mut spare = connection();
  spare.put(1_u32);
  spare.discard_pending();
  let mut pending = connection();
  pending.put(1_u32);
  let mut delivered = connection();
  delivered.put(1_u32);
  delivered.deliver_slot();
  for mut connection in [spare, pending, delivered] {
    connection.clear_all().expect("no destructor panics");
    assert!(!connection.has_any_payload() && connection.spare.is_none());
  }
}

/// Panics when it is dropped, but not while another panic unwinds.
struct Stubborn {
  _alive: Arc<()>,
}

impl Drop for Stubborn {
  fn drop(&mut self) {
    assert!(std::thread::panicking(), "the element does not want to go");
  }
}

#[test]
fn a_connection_works_after_a_panic_in_the_drop_of_an_element() {
  let element = Arc::new(());
  let mut connection = connection();
  connection.put(Stubborn { _alive: element.clone() });
  assert!(catch_unwind(AssertUnwindSafe(|| connection.discard_pending())).is_err());
  assert_eq!(Arc::strong_count(&element), 1, "the element is gone");
  assert!(!connection.has_any_payload());
  connection.put(5_u32);
  connection.deliver_slot();
  assert_eq!(connection.take::<u32>(), Some(5));
}

/// Counts itself and panics when it is dropped, also while another panic unwinds.
#[derive(Debug)]
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
  fn drop(&mut self) {
    let earlier = self.0.fetch_add(1, Ordering::SeqCst);
    assert_eq!(earlier, usize::MAX, "bomb {earlier}");
  }
}

impl fmt::Display for Bomb {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("bomb")
  }
}

impl Error for Bomb {}

/// Everything of the user in a connection goes, and no two destructors panic at once (#3885).
#[test]
fn a_cleared_connection_keeps_nothing_when_every_destructor_panics() {
  let drops = Arc::new(AtomicUsize::new(0));
  let mut connection = connection();
  connection.put(Bomb(drops.clone()));
  connection.deliver_slot();
  connection.set_slot(Some(Box::new(Bomb(drops.clone()))));
  connection.set_failure(Some(StreamError::from_error(Bomb(drops.clone()))));
  connection.set_cancel_cause(Some(StreamError::from_error(Bomb(drops.clone()))));
  let first = connection.clear_all().expect_err("every destructor panics");
  assert!(first.to_string().contains("bomb 0"), "the first panic is reported: {first}");
  assert_eq!(drops.load(Ordering::SeqCst), 4);
  assert!(!connection.has_any_payload() && connection.spare.is_none());
  assert!(connection.take_failure().is_none() && connection.take_cancel_cause().is_none());
  assert_eq!((connection.in_owner(), connection.out_owner()), (None, None));
}

/// Runs `act` in a sink that has just got what `push` pushed.
fn after_push<R>(push: impl FnOnce(&mut StageContext<'_>), act: impl FnOnce(&mut StageContext<'_>) -> R) -> R {
  let stages = vec![StageLogic::new(vec![], vec![0]), StageLogic::new(vec![0], vec![])];
  let mut graph = GraphInterpreter::new(stages, vec![connection()]);
  graph.init();
  graph.with_stage_context(1, |cx| cx.pull(IN).unwrap()).unwrap();
  graph.execute(10);
  graph.with_stage_context(0, push).unwrap();
  graph.execute(10);
  graph.with_stage_context(1, act).unwrap()
}

/// `SourceElement` pushes a shared message in a box. Nothing in the types keeps it out of a cell.
#[test]
fn a_grab_unwraps_a_shared_message_from_a_cell_and_from_a_box() {
  let message = || SharedSourceMessage(Message::new(5_i32));
  assert_eq!(after_push(|cx| cx.push(OUT, message()).unwrap(), |cx| cx.grab::<i32>(IN)).unwrap(), 5);
  assert_eq!(after_push(|cx| cx.push_any(OUT, Box::new(message())).unwrap(), |cx| cx.grab::<i32>(IN)).unwrap(), 5);
  let erased = after_push(|cx| cx.push(OUT, message()).unwrap(), |cx| cx.grab_any(IN)).unwrap();
  assert_eq!(*erased.downcast::<i32>().unwrap(), 5);
}

#[test]
fn a_shared_message_that_cannot_be_moved_out_is_no_element_of_its_payload_type() {
  let message = Message::new(5_i32);
  let shared = SharedSourceMessage(message.clone());
  let refused = after_push(|cx| cx.push(OUT, shared).unwrap(), |cx| cx.grab::<i32>(IN)).unwrap_err();
  assert_eq!(refused.to_string(), "stream element type mismatch on grab");
  let shared = SharedSourceMessage(message.clone());
  let seen = after_push(
    |cx| cx.push(OUT, shared).unwrap(),
    |cx| cx.grab_with(IN, |element| element.downcast_ref::<i32>().copied()),
  );
  assert_eq!(seen, Some(Some(5)));
  drop(message);
}
