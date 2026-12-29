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

//! The actor of a journal on the journal in memory (#2587).

mod journal_spec;
mod replay_batching_spec;
mod replay_test;
mod stepping_journal;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message, sync::Arc};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  journal::protocol::{AtomicWrite, PersistentEnvelope, ReplayMessages, ReplayResponse, WriteMessages},
};

const WRITER: &str = "writer";

/// The event `a-<sequence_nr>` of `persistence_id`.
fn repr_of(persistence_id: &str, sequence_nr: u64, sender: Option<ActorRef>) -> Arc<PersistentRepr> {
  Arc::new(PersistentRepr {
    persistence_id: persistence_id.into(),
    sequence_nr,
    writer_uuid: WRITER.into(),
    timestamp_millis: 0,
    manifest: Arc::default(),
    tags: Vec::new(),
    deleted: false,
    payload: Message::new(format!("a-{sequence_nr}")),
    sender,
  })
}

/// A request to write the events 1 to `last`, each on its own.
fn write_up_to(last: u64, persistence_id: &str, persistent_actor: ActorRef) -> WriteMessages {
  let write = |sequence_nr| AtomicWrite::new(vec![repr_of(persistence_id, sequence_nr, None)]).expect("one event");
  WriteMessages::new((1..=last).map(|nr| PersistentEnvelope::Atomic(write(nr))).collect(), persistent_actor, 1)
}

fn replay_all(persistence_id: &str, persistent_actor: ActorRef) -> ReplayMessages {
  ReplayMessages {
    from_sequence_nr: 1,
    to_sequence_nr: u64::MAX,
    max: u64::MAX,
    persistence_id: persistence_id.into(),
    persistent_actor,
  }
}

/// A response in short form.
fn text_of(response: &ReplayResponse) -> String {
  match response {
    | ReplayResponse::ReplayedMessage(event) => {
      let payload = event.payload.downcast_ref::<String>().expect("a text");
      assert_eq!(*payload, format!("a-{}", event.sequence_nr), "the payload belongs to the event");
      assert_eq!(event.writer_uuid.as_ref(), WRITER);
      assert!(!event.deleted && event.sender.is_none(), "neither deleted nor with a sender");
      payload.clone()
    },
    | ReplayResponse::ReplayBatchReady { .. } => "ready".into(),
    | ReplayResponse::RecoverySuccess { highest_sequence_nr } => format!("success {highest_sequence_nr}"),
    | ReplayResponse::ReplayMessagesFailure { cause } => format!("failure: {cause}"),
  }
}
