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

//! What `PersistenceSpec.scala` gives its specs: an actor system with plugins in memory.

use std::{
  any::Any,
  collections::BTreeMap,
  fmt::Debug,
  future::{ready, Ready},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_port::journal::{
  JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor};

pub(crate) const INMEM_JOURNAL: &str = "pekko.persistence.journal.inmem";

/// `object GetState` (`PersistenceSpec.scala`).
pub(crate) struct GetState;

pub(crate) fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// `pekko.test.single-expect-default = 10s` (`PersistenceSpec.scala`).
pub(crate) fn single_expect() -> Duration {
  dilated(Duration::from_secs(10))
}

/// The events of `InmemJournal`.
#[derive(Clone, Default)]
pub(crate) struct Events(Arc<Mutex<BTreeMap<String, Vec<JournalRecord>>>>);

impl Events {
  pub(crate) fn write(&self, batch: JournalWriteBatch) {
    let persistence_id = batch.persistence_id().to_owned();
    self.0.lock().expect("events").entry(persistence_id).or_default().extend(batch.into_records());
  }

  pub(crate) fn highest_sequence_nr(&self, persistence_id: &str) -> u64 {
    let events = self.0.lock().expect("events");
    events.get(persistence_id).and_then(|events| events.iter().map(|event| event.sequence_nr).max()).unwrap_or(0)
  }

  pub(crate) fn replay(
    &self,
    persistence_id: &str,
    from: u64,
    to: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Result<(), JournalError> {
    let events = self.0.lock().expect("events").get(persistence_id).cloned().unwrap_or_default();
    let max = usize::try_from(max).unwrap_or(usize::MAX);
    events
      .into_iter()
      .filter(|event| (from..=to).contains(&event.sequence_nr))
      .take(max)
      .try_for_each(recovery_callback)
  }

  pub(crate) fn delete(&self, persistence_id: &str, to: u64) {
    if let Some(events) = self.0.lock().expect("events").get_mut(persistence_id) {
      events.retain(|event| event.sequence_nr > to);
    }
  }
}

impl JournalPort for Events {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    batches.into_iter().for_each(|batch| self.write(batch));
    ready(Ok(Vec::new()))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    recovery_callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    ready(self.replay(persistence_id, from_sequence_nr, to_sequence_nr, max, recovery_callback))
  }

  fn read_highest_sequence_nr(&self, persistence_id: &str, _: u64) -> Self::HighestSeqNrFuture<'_> {
    ready(Ok(self.highest_sequence_nr(persistence_id)))
  }

  fn delete_messages_to(&self, persistence_id: &str, to_sequence_nr: u64) -> Self::DeleteFuture<'_> {
    self.delete(persistence_id, to_sequence_nr);
    ready(Ok(()))
  }
}

/// `pekko.persistence.journal.plugin = "pekko.persistence.journal.inmem"`.
pub(crate) fn inmem_setup() -> PersistenceSetup {
  let events = Events::default();
  let journal = PluginSettings::new(move |_, _| {
    let events = events.clone();
    Ok(AsyncWriteJournal::props(move || events.clone()))
  });
  PersistenceSetup::new().with_plugin(INMEM_JOURNAL, journal).with_default_journal(INMEM_JOURNAL)
}

pub(crate) fn spec(name: &str, setup: PersistenceSetup) -> FraktorSpec {
  FraktorSpec::with_setup(name, ActorSystemSetup::empty().with_setup(setup))
}

/// `expectMsg(expected)`.
pub(crate) fn expect<T: Any + Clone + Debug + PartialEq>(probe: &mut TestProbe, expected: &T) {
  assert_eq!(probe.expect_msg_type_within::<T>(single_expect()), *expected);
}
