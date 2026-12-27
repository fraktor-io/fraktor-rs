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

//! Port of Pekko v2.0.0
//! `persistence/src/test/scala/org/apache/pekko/persistence/AtomicWriteSpec.scala`.
//!
//! All three cases are ported here.

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::{message::Message, sync::Arc};
use fraktor_persistence_kernel::{adapter::PersistentRepr, journal::protocol::AtomicWrite};

fn repr(sequence_nr: u64, persistence_id: &str) -> Arc<PersistentRepr> {
  Arc::new(PersistentRepr {
    persistence_id: persistence_id.into(),
    sequence_nr,
    writer_uuid: Default::default(),
    timestamp_millis: 0,
    manifest: Default::default(),
    tags: Vec::new(),
    deleted: false,
    payload: Message::new(String::new()),
    sender: None,
  })
}

// AtomicWrite must: only contain messages for the same persistence id
#[test]
fn an_atomic_write_only_contains_messages_for_the_same_persistence_id() {
  let write = AtomicWrite::new(vec![repr(1, "p1"), repr(2, "p1")]).expect("one persistence id");
  assert_eq!(write.persistence_id(), "p1");

  let refused = AtomicWrite::new(vec![repr(1, "p1"), repr(2, "p1"), repr(3, "p2")]).err().expect("two persistence ids");
  assert!(refused.to_string().contains("messages for the same persistenceId"), "{refused}");
}

// AtomicWrite must: have highestSequenceNr
#[test]
fn an_atomic_write_has_its_highest_sequence_nr() {
  let write = AtomicWrite::new(vec![repr(1, "p1"), repr(2, "p1"), repr(3, "p1")]).expect("one persistence id");
  assert_eq!(write.highest_sequence_nr(), 3);
}

// AtomicWrite must: have lowestSequenceNr
#[test]
fn an_atomic_write_has_its_lowest_sequence_nr() {
  let write = AtomicWrite::new(vec![repr(2, "p1"), repr(3, "p1"), repr(4, "p1")]).expect("one persistence id");
  assert_eq!(write.lowest_sequence_nr(), 2);
}
