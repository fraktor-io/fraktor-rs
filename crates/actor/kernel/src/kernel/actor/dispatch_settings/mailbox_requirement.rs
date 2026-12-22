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

//! The queue semantics an actor or dispatcher requires.

use super::MailboxSemantics;

/// The queue capability an actor or dispatcher needs before it can start.
///
/// Corresponds to the marker used by Pekko's `RequiresMessageQueue[T]` or
/// `mailbox-requirement` setting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MailboxRequirement {
  /// A queue that satisfies the given semantics or extends them.
  Semantics(MailboxSemantics),
  /// A queue that supports pushing messages to the front, such as for stashing.
  Deque,
  /// A queue that processes control messages ahead of ordinary messages.
  ControlAware,
  /// A queue that can be drained by more than one consumer.
  MultipleConsumer,
}

impl From<MailboxSemantics> for MailboxRequirement {
  fn from(semantics: MailboxSemantics) -> Self {
    Self::Semantics(semantics)
  }
}
