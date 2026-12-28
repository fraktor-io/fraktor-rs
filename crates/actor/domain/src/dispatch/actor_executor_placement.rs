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

//! Pure placement decision for an actor or internal system actor running on
//! the resolved default dispatcher (`Dispatchers.scala:270`, #1566).

/// How an actor's mailbox is placed on an executor for a resolved dispatcher.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub enum ActorExecutorPlacement {
  /// Shares the dispatcher's pooled executor slot.
  SharedPoolSlot,
  /// Allocates a dedicated single-thread pinned executor for this actor.
  DedicatedPinnedExecutor,
  /// Runs only when driven manually (no background executor).
  Manual,
}
