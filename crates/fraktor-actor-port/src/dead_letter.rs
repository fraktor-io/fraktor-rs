// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from
// Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The port that runs dead letter publications without nesting them.

use alloc::boxed::Box;

/// One dead letter publication, as a unit of work for a trampoline.
pub type DeadLetterJob = Box<dyn FnOnce() + Send + 'static>;

/// Runs dead letter publications one at a time on the calling path.
///
/// A publication that arrives while another publication is already running
/// on the same trampoline is queued behind it and returns at once; the
/// outermost run works the queue in first-in, first-out order, so a dead
/// letter subscriber that resends to a stopped actor does not nest its
/// delivery inside the delivery already under way.
pub trait DeadLetterTrampoline: Send + Sync {
  /// Runs `job` now, or queues it behind the run already under way and
  /// returns.
  fn run(&self, job: DeadLetterJob);
}
