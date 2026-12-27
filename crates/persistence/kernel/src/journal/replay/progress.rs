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

//! What a journal tells itself about a replay in batches.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
};

/// The end of one call for the replay `replay_id` (`AsyncWriteJournal.scala:553-557`).
pub(super) enum Progress {
  Highest { replay_id: u64, sequence_nr: u64 },
  BatchCompleted { replay_id: u64, to_sequence_nr: u64, replayed: u64 },
  Failed { replay_id: u64, cause: ActorError },
}

impl Progress {
  pub(super) fn of(replay_id: u64, ended: Result<Self, ActorError>) -> Self {
    ended.unwrap_or_else(|cause| Self::Failed { replay_id, cause })
  }

  pub(super) const fn replay_id(&self) -> u64 {
    match self {
      | Self::Highest { replay_id, .. } | Self::BatchCompleted { replay_id, .. } | Self::Failed { replay_id, .. } => {
        *replay_id
      },
    }
  }

  /// Sends this to the journal. Nothing reads the sender.
  pub(super) fn report_to(self, journal: &ActorRef) {
    journal.tell(Message::new(self), journal.no_sender());
  }
}
