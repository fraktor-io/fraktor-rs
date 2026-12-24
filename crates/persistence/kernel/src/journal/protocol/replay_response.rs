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

//! The responses to a replay.

use fraktor_actor_kernel::kernel::{
  actor::{dead_letter::DeadLetterSuppression, supervision::ActorError},
  sync::Arc,
};

use crate::adapter::PersistentRepr;

/// What a journal answers to [`ReplayMessages`](super::ReplayMessages): the
/// events, and then one of the last two (`JournalProtocol.scala:243-274`).
#[derive(Clone)]
pub enum ReplayResponse {
  /// One event.
  ReplayedMessage(Arc<PersistentRepr>),
  /// All events of a batch are sent. The next batch waits for
  /// [`ReplayControl::BatchAck`](super::ReplayControl).
  ReplayBatchReady {
    /// Which replay goes on after the acknowledgement.
    replay_id: u64,
  },
  /// All events are sent.
  RecoverySuccess {
    /// The highest sequence number in the journal, also when the replay ended
    /// before it.
    highest_sequence_nr: u64,
  },
  /// The replay has failed.
  ReplayMessagesFailure {
    /// Why it failed.
    cause: ActorError,
  },
}

impl DeadLetterSuppression for ReplayResponse {}
