// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Deterministic queue selection for [`AffinityPoolExecutor`](super::AffinityPoolExecutor).

use fraktor_actor_port::Runnable;

/// Selects which worker queue an incoming [`Runnable`] is routed to.
///
/// Mirrors Pekko v2.0.0's `org.apache.pekko.dispatch.affinity.QueueSelector`
/// (`AffinityPool.scala:380-396`). Implementations must be deterministic so
/// repeated runs of the same mailbox map to the same worker queue.
pub trait QueueSelector: Send + Sync {
  /// Returns a queue index in `0..queues` for `task`.
  fn select_queue(&self, task: &Runnable, queues: usize) -> usize;
}
