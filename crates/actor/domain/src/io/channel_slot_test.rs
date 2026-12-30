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

//! Unit tests for [`ChannelSlot`](super::ChannelSlot).

use super::ChannelSlot;
use crate::io::{ChannelInterest, ChannelPhase};

const READ: ChannelInterest = ChannelInterest::Read;
const WRITE: ChannelInterest = ChannelInterest::Write;

#[test]
fn a_channel_goes_through_its_phases_once() {
  let mut slot = ChannelSlot::NEW;
  assert_eq!(slot.phase(), ChannelPhase::Vacant);
  assert_eq!([slot.open(), slot.open()], [Some(1), None]);
  assert_eq!([slot.begin_close(1), slot.begin_close(1)], [true, false]);
  assert_eq!((slot.phase(), slot.open()), (ChannelPhase::Closing, None));
  assert_eq!([slot.vacate(1), slot.vacate(1)], [true, false]);
  assert_eq!((slot.open(), slot.generation(), slot.is_open(2)), (Some(2), 2, true));
}

#[test]
fn an_interest_is_asked_for_once_until_it_is_told() {
  let mut slot = ChannelSlot::NEW;
  assert_eq!(slot.open(), Some(1));
  assert_eq!(slot.request(1), Some(1));
  assert_eq!([slot.enable(1, READ), slot.enable(1, READ), slot.enable(1, WRITE)], [Some(2), None, Some(3)]);
  assert_eq!([slot.ready(1, READ, 2), slot.ready(1, READ, 2)], [true, false]);
  assert_eq!([slot.disable(1, READ), slot.disable(1, WRITE)], [false, true]);
  assert_eq!(slot.enable(1, READ), Some(4));
}

#[test]
fn an_earlier_generation_changes_nothing() {
  let mut slot = ChannelSlot::NEW;
  assert_eq!((slot.open(), slot.enable(1, READ)), (Some(1), Some(1)));
  assert!(slot.begin_close(1));
  assert!(!slot.ready(1, READ, 1));
  assert!(slot.vacate(1));
  assert_eq!((slot.open(), slot.enable(2, READ)), (Some(2), Some(1)));

  let now = slot;
  assert_eq!([slot.request(1), slot.enable(1, WRITE)], [None, None]);
  assert_eq!([slot.ready(1, READ, 1), slot.disable(1, READ), slot.begin_close(1), slot.vacate(1)], [false; 4]);
  assert_eq!(slot, now);
}

#[test]
fn a_slot_without_generations_stays_vacant_and_a_channel_without_numbers_asks_no_more() {
  let mut worn_out = ChannelSlot { generation: u64::MAX, ..ChannelSlot::NEW };
  assert_eq!((worn_out.open(), worn_out.phase()), (None, ChannelPhase::Vacant));

  let mut last = ChannelSlot { generation: u64::MAX - 1, ..ChannelSlot::NEW };
  assert_eq!(last.open(), Some(u64::MAX));
  last.requests = u64::MAX;
  assert_eq!((last.request(u64::MAX), last.enable(u64::MAX, READ)), (None, None));
}
