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

//! The port that makes the wait conditions of a bounded blocking queue.

use alloc::boxed::Box;

use crate::queue_condition::QueueCondition;

/// Makes the wait conditions of a queue, Pekko's `lock.newCondition()` in
/// `BoundedBlockingQueue.createNotEmptyCondition` and
/// `createNotFullCondition`.
pub trait QueueConditionFactory: Send + Sync {
  /// Returns a new condition that no waiter has enrolled with.
  fn new_condition(&self) -> Box<dyn QueueCondition>;
}
