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

//! Next candidate action for one tick of a tail-chopping request.

#[cfg(test)]
#[path = "tail_chopping_step_test.rs"]
mod tests;

/// The action decided by [`TailChoppingSchedule`](super::TailChoppingSchedule)
/// when the initial send or an interval tick fires.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TailChoppingStep {
  /// Send the message to the shuffled routee at this index.
  SendTo(usize),
  /// All shuffled routees have already been asked; keep waiting for a reply
  /// or the `within` deadline.
  Exhausted,
  /// A reply or timeout has already completed this request; do not send.
  AlreadyCompleted,
}
