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

//! The journal actor preserves metadata and order while adapting records for replay.

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, ReadEventAdapter},
  journal::{
    protocol::{ReplayMessages, ReplayResponse, WriteMessages},
    JournalSettings, ReplayFilterSettings,
  },
  replay::ReplayFilterMode,
};

use super::{
  held_journal::HeldJournal,
  journal_world::{write_of, JournalWorld},
};

#[derive(Clone, Copy)]
enum Read {
  Emit(usize),
  Fail,
  Panic,
}

impl ReadEventAdapter for Read {
  fn from_journal(&self, _: &Message, manifest: &str) -> Result<Vec<Message>, ActorError> {
    assert_eq!(manifest, "read");
    match *self {
      | Self::Fail => Err(ActorError::message("adapter error")),
      | Self::Panic => panic!("adapter panic"),
      | Self::Emit(n) => Ok((1..=n).map(|i| Message::new(i.to_string())).collect()),
    }
  }
}

fn replay(adapter: Option<Read>) -> ([usize; 4], Vec<ReplayResponse>) {
  let mut adapters = EventAdapterSettings::new();
  if let Some(read) = adapter {
    adapters = adapters
      .with_adapter("read", move |_| Ok(EventAdapter::read_only(read)))
      .with_binding("java.lang.String", ["read"]);
  }
  let settings =
    JournalSettings::new().with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off));
  let mut world = JournalWorld::with_adapters(HeldJournal::holding_replays(), settings, adapters);
  world.held.capture_buffers();
  world.tell(WriteMessages::new(vec![write_of("entity", 1)], world.listener(), 1));
  assert_eq!(world.settle().len(), 2);
  world.tell(ReplayMessages {
    from_sequence_nr: 1,
    to_sequence_nr: u64::MAX,
    max: u64::MAX,
    persistence_id: "entity".into(),
    persistent_actor: world.listener(),
  });
  for i in 0..2 {
    assert!(world.settle().is_empty());
    world.held.end(i, true);
  }
  let replies = world.settle().iter().map(|m| m.downcast_ref::<ReplayResponse>().expect("replay").clone()).collect();
  (world.held.replay_buffers(), replies)
}

fn check_events(adapter: Option<Read>, expected: &[&str]) {
  let (buffers, replies) = replay(adapter);
  let (end, rows) = replies.split_last().expect("completion");
  assert!(matches!(end, ReplayResponse::RecoverySuccess { highest_sequence_nr: 1 }));
  assert_eq!(rows.len(), expected.len());
  for (i, (reply, value)) in rows.iter().zip(expected).enumerate() {
    let ReplayResponse::ReplayedMessage(e) = reply else { panic!("missing event") };
    assert_eq!(e.payload.downcast_ref::<String>().unwrap(), value);
    assert_eq!((&*e.persistence_id, e.sequence_nr, &*e.writer_uuid, &*e.manifest), ("entity", 1, "writer", "read"));
    assert_eq!(e.timestamp_millis, 0);
    assert_eq!(e.tags, ["tag"]);
    assert!(!e.deleted && e.sender.is_none());
    assert_eq!(e.persistence_id.as_ptr() as usize, buffers[0]);
    assert_eq!(e.writer_uuid.as_ptr() as usize, buffers[1]);
    assert_eq!(e.manifest.as_ptr() as usize, buffers[2]);
    if i + 1 == rows.len() {
      assert_eq!(e.tags.as_ptr() as usize, buffers[3]);
    }
  }
}

#[test]
fn should_move_journal_record_without_cloning_on_single_event_replay() {
  check_events(None, &["event 1"]);
  check_events(Some(Read::Emit(1)), &["1"]);
}

#[test]
fn should_preserve_order_and_metadata_for_zero_and_multi_event_read_adapters() {
  check_events(Some(Read::Emit(0)), &[]);
  check_events(Some(Read::Emit(3)), &["1", "2", "3"]);
}

#[test]
fn should_fail_replay_with_the_original_adapter_error_or_panic() {
  for (adapter, reason) in [(Read::Fail, "adapter error"), (Read::Panic, "adapter panic")] {
    let (_, replies) = replay(Some(adapter));
    let [ReplayResponse::ReplayMessagesFailure { cause }] = replies.as_slice() else {
      panic!("expected only a replay failure")
    };
    assert!(cause.to_string().contains(reason), "{cause}");
  }
}
