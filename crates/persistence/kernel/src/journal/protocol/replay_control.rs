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

//! What controls a replay in batches.

/// How the actor that asks for a replay controls its batches
/// (`JournalProtocol.scala:217-241`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayControl {
  /// The next [`ReplayMessages`](super::ReplayMessages) of the sender replays in
  /// batches. Ends the replays that the sender still has.
  WithBatching {
    /// The incarnation of the sender, which the responses repeat.
    actor_instance_id: i32,
  },
  /// The sender wants no replay any more.
  Cancel,
  /// The persistent actor has handled the last batch.
  BatchAck {
    /// The number from [`ReplayResponse::ReplayBatchReady`](super::ReplayResponse).
    replay_id: u64,
  },
  /// The filter has failed the replay, which nobody waits for any more.
  BatchCancel {
    /// The number from [`ReplayResponse::ReplayBatchReady`](super::ReplayResponse).
    replay_id: u64,
  },
}
