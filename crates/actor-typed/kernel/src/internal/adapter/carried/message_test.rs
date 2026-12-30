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

extern crate std;

use core::mem::size_of;
use std::panic::{catch_unwind, AssertUnwindSafe};

use spin::Mutex;

use super::CarriedMessage;
use crate::internal::adapter::carried::CarriedSlot;

mod event_message_lending_mbt_test;

/// A message whose equality panics, as a user's `PartialEq` may.
#[derive(Debug)]
struct PanickingEq(u32);

impl PartialEq for PanickingEq {
  fn eq(&self, _other: &Self) -> bool {
    panic!("the user's PartialEq failed");
  }
}

#[test]
fn equal_envelopes_keep_their_messages() {
  let first = CarriedMessage::new(1_u32);
  let second = CarriedMessage::new(1_u32);
  assert!(first == second);
  assert_eq!(first.take(), Some(1));
  assert_eq!(second.take(), Some(1));
}

#[test]
fn different_envelopes_keep_their_messages() {
  let first = CarriedMessage::new(1_u32);
  let second = CarriedMessage::new(2_u32);
  assert!(first != second);
  assert_eq!(first.take(), Some(1));
  assert_eq!(second.take(), Some(2));
}

#[test]
fn an_empty_envelope_differs_from_a_full_one() {
  let empty = CarriedMessage::<u32>::empty();
  let full = CarriedMessage::new(1_u32);
  assert!(empty != full);
  assert_eq!(full.take(), Some(1));
}

#[test]
fn a_panicking_comparison_puts_both_messages_back() {
  let first = CarriedMessage::new(PanickingEq(1));
  let second = CarriedMessage::new(PanickingEq(2));
  let compared = catch_unwind(AssertUnwindSafe(|| first == second));
  assert!(compared.is_err(), "the user's PartialEq panics");
  assert_eq!(first.take().map(|message| message.0), Some(1));
  assert_eq!(second.take().map(|message| message.0), Some(2));
}

#[test]
fn concrete_carried_message_stores_only_the_lending_slot() {
  assert_eq!(size_of::<CarriedMessage<u64>>(), size_of::<Mutex<CarriedSlot<u64>>>());
  assert_eq!(size_of::<CarriedMessage<[u64; 8]>>(), size_of::<Mutex<CarriedSlot<[u64; 8]>>>());
}

#[test]
fn take_unique_moves_payload_once_without_locking() {
  let mut envelope = CarriedMessage::new(42_u64);
  assert_eq!(envelope.take_unique(), Some(42));
  assert_eq!(envelope.take_unique(), None);
}
