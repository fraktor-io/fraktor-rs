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

//! Unit tests for [`FsmDataSlot`](super::FsmDataSlot).

use core::cell::Cell;

use super::FsmDataSlot;

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn take_returns_the_value_once_and_none_thereafter() {
  let slot = FsmDataSlot::new(42u32);
  assert_eq!(slot.take(), Some(42));
  assert_eq!(slot.take(), None);
}

#[test]
fn slot_is_send_and_sync_when_data_is_only_send() {
  assert_send_sync::<FsmDataSlot<Cell<u32>>>();
  let slot = FsmDataSlot::new(Cell::new(7u32));
  assert_eq!(slot.take().map(Cell::into_inner), Some(7));
  assert!(slot.take().is_none());
}
