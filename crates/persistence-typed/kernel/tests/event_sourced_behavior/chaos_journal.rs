// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The journal of `EventSourcedBehaviorFailureSpec.scala:44-79`, whose answers depend on the persistence id.

use std::{
  collections::HashMap,
  future::{ready, Future},
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
  },
};

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_port::journal::{JournalError, JournalPort, JournalWriteBatch, RecoveryCallback, WriteResult};
use fraktor_persistence_testkit::memory::InMemoryJournal;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

const PLUGIN: &str = "failure-journal";

/// Counts the writes of each persistence id, and fails or rejects the ones the specs name.
#[derive(Default)]
struct ChaosJournal {
  inner: InMemoryJournal,
  counts: Mutex<HashMap<String, u32>>,
  recovery_failed: AtomicBool,
  rejected: AtomicBool,
}

impl JournalPort for ChaosJournal {
  type DeleteFuture<'a> = <InMemoryJournal as JournalPort>::DeleteFuture<'a>;
  type HighestSeqNrFuture<'a> = Pin<Box<dyn Future<Output = Result<u64, JournalError>> + Send + 'a>>;
  type ReplayFuture<'a> = <InMemoryJournal as JournalPort>::ReplayFuture<'a>;
  type WriteFuture<'a> = Pin<Box<dyn Future<Output = WriteResult> + Send + 'a>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let id = batches[0].persistence_id().to_owned();
    let count = {
      let mut counts = self.counts.lock().expect("the counts");
      let count = counts.entry(id.clone()).or_default();
      *count += 1;
      *count
    };
    if (id == "fail-first-2" && count <= 2) || (id.starts_with("fail-fifth") && count == 5) {
      return Box::pin(ready(Err(JournalError::IoFailure("database says no".into()))));
    }
    if id == "reject-first" && !self.rejected.swap(true, Ordering::Relaxed) {
      let rejection = || Err(JournalError::Rejected("I don't like it".into()));
      return Box::pin(ready(Ok(batches.iter().map(|_| rejection()).collect())));
    }
    if batches[0].records()[0].payload == b"malicious" {
      let mut record = batches[0].records()[0].clone();
      record.payload = b"wrong-event".to_vec();
      let batch = JournalWriteBatch::new(record.persistence_id.clone(), vec![record]).expect("one persistence id");
      return Box::pin(self.inner.write_messages(vec![batch]));
    }
    Box::pin(self.inner.write_messages(batches))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    self.inner.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback)
  }

  fn delete_messages_to<'a>(&'a self, persistence_id: &'a str, to_sequence_nr: u64) -> Self::DeleteFuture<'a> {
    self.inner.delete_messages_to(persistence_id, to_sequence_nr)
  }

  fn read_highest_sequence_nr<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
  ) -> Self::HighestSeqNrFuture<'a> {
    if persistence_id == "fail-recovery-once" && !self.recovery_failed.swap(true, Ordering::Relaxed) {
      Box::pin(ready(Err(JournalError::IoFailure("Nah".into()))))
    } else if persistence_id == "fail-recovery" {
      Box::pin(ready(Err(JournalError::IoFailure("Nope".into()))))
    } else {
      Box::pin(self.inner.read_highest_sequence_nr(persistence_id, from_sequence_nr))
    }
  }
}

/// Starts a system whose default journal is the chaos journal.
pub(crate) fn chaos_test_kit(name: &str) -> ActorTestKit {
  let journal = PluginSettings::new(|_, _| Ok(AsyncWriteJournal::props(ChaosJournal::default)));
  let persistence = PersistenceSetup::new().with_plugin(PLUGIN, journal).with_default_journal(PLUGIN);
  ActorTestKit::with_setup(name, ActorSystemSetup::empty().with_setup(persistence))
}
