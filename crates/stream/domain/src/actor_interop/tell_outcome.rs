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

//! The outcome of a tell to a stage actor (`GraphStage.scala:396-404`).

/// What happens to a message told to a stage actor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TellOutcome {
  /// The stage completed or the dispatch stopped: the message is dropped.
  Dropped,
  /// The message is queued; a drain is already scheduled.
  Queued,
  /// The message is queued and this tell won the `IDLE -> SCHEDULED` election: schedule a drain.
  QueuedAndScheduleDrain,
}
