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

//! The ticket of one waiter on a queue condition.

/// Names one waiter that [`QueueCondition::enroll`](crate::queue_condition::QueueCondition::enroll)
/// put among the waiters of a condition, until its wait returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ConditionTicket(u64);

impl ConditionTicket {
  /// Returns the ticket that `value` names. A condition gives each waiter a
  /// value no other waiter of it holds at the same time.
  #[must_use]
  pub const fn new(value: u64) -> Self {
    Self(value)
  }

  /// Returns the value the condition gave this ticket.
  #[must_use]
  pub const fn value(self) -> u64 {
    self.0
  }
}
