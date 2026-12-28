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

//! What a caller that waits for the end of a system finds when it looks
//! (#2242, #2480).

/// One look of a caller that waits for the end of its system, consulted by
/// [`PoolDrainDecision`](super::PoolDrainDecision).
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PoolDrainInput {
  /// Whether work waits that the caller runs by itself: a task of the system's
  /// list, an envelope at its boundary, an internal task, or a publication.
  pub work_waits: bool,
  /// Whether the caller is inside work of the system that goes on only after
  /// the caller returns, such as a run of an actor.
  pub inside_own_work: bool,
  /// How many runs of mailboxes and other tasks of the system have not ended,
  /// wherever they wait or run.
  pub live_work: usize,
  /// How many other contexts execute popped internal tasks.
  pub in_flight_workers: usize,
  /// How many other contexts finish termination callbacks, the publication of
  /// the completion, or the publication of an event outside the system.
  pub deferred_completions: usize,
  /// Whether some context holds the end: it is inside a run, drives the end or
  /// its callbacks, moves an envelope, or closes the system.
  pub end_held: bool,
  /// Whether a call that unwound left a part of the end to the next call into
  /// the system.
  pub end_left: bool,
  /// Whether something has happened since the last drive of the end that may
  /// let the next one move it on.
  pub end_due: bool,
  /// Whether an internal task or a deferred completion of any context has
  /// ended since the caller's last drive.
  pub completed_since_drive: bool,
}
