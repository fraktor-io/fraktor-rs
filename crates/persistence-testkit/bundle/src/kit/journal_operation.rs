// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Journal operations intercepted by [`ProcessingPolicy`](super::ProcessingPolicy)
//! (`EventStorage.scala:185-226`).

use std::mem;

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, message::Message};

/// Journal operation inspected by [`crate::kit::PersistenceTestKit`] policies
/// (`EventStorage.scala:185-226`).
#[derive(Clone)]
pub enum JournalOperation {
  /// Write of a batch of events (`WriteEvents`).
  WriteEvents(Vec<Message>),
  /// Replay read returning a batch of events (`ReadEvents`).
  ReadEvents(Vec<Message>),
  /// Highest sequence number query (`ReadSeqNum`).
  ReadSeqNum,
  /// Logical deletion up to `to_sequence_nr` (`DeleteEvents`).
  DeleteEvents(u64),
}

impl Drop for JournalOperation {
  /// Drops one event at a time and keeps the panic of each event inside.
  fn drop(&mut self) {
    match self {
      | Self::WriteEvents(events) | Self::ReadEvents(events) => drop(DropOneByOne(mem::take(events))),
      | Self::ReadSeqNum | Self::DeleteEvents(_) => {},
    }
  }
}
