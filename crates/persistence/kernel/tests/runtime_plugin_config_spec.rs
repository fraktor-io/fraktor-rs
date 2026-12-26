// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Integration specs for [`RuntimePluginConfig`] and runtime plugin lookup semantics
//! (`Persistence.scala:128-153,309-451`, `Eventsourced.scala:76-102,240-248`,
//! `PersistentActorSpec.scala:65-75`).

use std::{
  collections::BTreeMap,
  future::{ready, Ready},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::{Persistence, PersistenceSetup, PluginSettings, RuntimePluginConfig},
  journal::{AsyncWriteJournal, JournalSettings},
  snapshot::{SnapshotStore, SnapshotStoreSettings},
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

#[derive(Clone, Default)]
struct LocalJournal(Arc<Mutex<BTreeMap<String, Vec<JournalRecord>>>>);

impl JournalPort for LocalJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let mut store = self.0.lock().expect("journal");
    let mut results = Vec::with_capacity(batches.len());
    for batch in batches {
      store.entry(batch.persistence_id().to_owned()).or_default().extend(batch.records().iter().cloned());
      results.push(Ok(()));
    }
    ready(Ok(results))
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    mut callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    let store = self.0.lock().expect("journal");
    if let Some(records) = store.get(persistence_id) {
      let mut emitted = 0_u64;
      for record in records {
        if record.sequence_nr >= from_sequence_nr && record.sequence_nr <= to_sequence_nr && !record.deleted {
          if emitted >= max {
            break;
          }
          if let Err(err) = callback(record.clone()) {
            return ready(Err(err));
          }
          emitted += 1;
        }
      }
    }
    ready(Ok(()))
  }

  fn read_highest_sequence_nr(&self, persistence_id: &str, from_sequence_nr: u64) -> Self::HighestSeqNrFuture<'_> {
    let store = self.0.lock().expect("journal");
    let highest = store
      .get(persistence_id)
      .and_then(|rows| rows.iter().map(|r| r.sequence_nr).max())
      .unwrap_or(0)
      .max(from_sequence_nr);
    ready(Ok(highest))
  }

  fn delete_messages_to(&self, persistence_id: &str, to_sequence_nr: u64) -> Self::DeleteFuture<'_> {
    let mut store = self.0.lock().expect("journal");
    if let Some(rows) = store.get_mut(persistence_id) {
      for row in rows.iter_mut() {
        if row.sequence_nr <= to_sequence_nr {
          row.deleted = true;
        }
      }
    }
    ready(Ok(()))
  }
}

#[derive(Clone, Default)]
struct LocalSnapshotStore(Arc<Mutex<BTreeMap<String, Vec<SnapshotRecord>>>>);

impl SnapshotStorePort for LocalSnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    let store = self.0.lock().expect("snapshot");
    let found = store
      .get(persistence_id)
      .into_iter()
      .flatten()
      .filter(|row| criteria.matches(row.sequence_nr, row.timestamp_millis))
      .max_by_key(|row| (row.sequence_nr, row.timestamp_millis))
      .cloned();
    ready(Ok(found))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    let mut store = self.0.lock().expect("snapshot");
    store.entry(snapshot.persistence_id.clone()).or_default().push(snapshot);
    ready(Ok(()))
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    let mut store = self.0.lock().expect("snapshot");
    if let Some(rows) = store.get_mut(persistence_id) {
      rows.retain(|row| row.sequence_nr != sequence_nr || timestamp_millis.is_some_and(|t| row.timestamp_millis != t));
    }
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    let mut store = self.0.lock().expect("snapshot");
    if let Some(rows) = store.get_mut(persistence_id) {
      rows.retain(|row| !criteria.matches(row.sequence_nr, row.timestamp_millis));
    }
    ready(Ok(()))
  }
}

struct TagActor(&'static str);

impl Actor for TagActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"tag") {
      let sender = context.sender();
      sender.tell(self.0, context.self_ref());
    }
    Ok(())
  }
}

#[test]
fn runtime_plugin_config_supplies_missing_plugin_and_first_lookup_decides() {
  let mut spec =
    FraktorSpec::with_setup("RuntimePluginConfig", ActorSystemSetup::empty().with_setup(PersistenceSetup::new()));
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence");

  let first = PluginSettings::new(|_, _| Ok(Props::new(|| TagActor("first"))))
    .with_journal(JournalSettings::new().with_recovery_event_timeout(Duration::from_secs(7)));
  let second = PluginSettings::new(|_, _| Ok(Props::new(|| TagActor("second"))))
    .with_journal(JournalSettings::new().with_recovery_event_timeout(Duration::from_secs(99)));

  // Without runtime config or system config, lookup fails.
  let missing = persistence.journal_for_with_config("runtime.journal", None);
  assert!(missing.is_err());

  // First lookup with runtime config creates the holder with `first`.
  let journal = persistence.journal_for_with_config("runtime.journal", Some(&first)).expect("first lookup");
  journal.tell("tag", spec.test_actor());
  assert_eq!(spec.expect_msg_type::<&'static str>(), "first");
  assert_eq!(
    persistence
      .journal_settings_for_with_config("runtime.journal", Some(&first))
      .expect("settings")
      .recovery_event_timeout(),
    Duration::from_secs(7)
  );

  // Subsequent lookup with a different runtime config reuses the first holder (Pekko
  // firstLookupDecides).
  let again = persistence.journal_for_with_config("runtime.journal", Some(&second)).expect("second lookup");
  assert_eq!(journal, again);
  again.tell("tag", spec.test_actor());
  assert_eq!(spec.expect_msg_type::<&'static str>(), "first");
  assert_eq!(
    persistence
      .journal_settings_for_with_config("runtime.journal", Some(&second))
      .expect("settings")
      .recovery_event_timeout(),
    Duration::from_secs(7)
  );
}

#[test]
fn runtime_plugin_config_cannot_supply_missing_default_journal_path() {
  let setup = PersistenceSetup::new().with_default_journal("missing.default");
  let spec = FraktorSpec::with_setup("RuntimeDefaultRefused", ActorSystemSetup::empty().with_setup(setup));
  let persistence = Persistence::get(&spec.system().downgrade()).expect("persistence");
  let runtime = PluginSettings::new(|_, _| Ok(Props::new(|| TagActor("runtime"))));
  // Pekko Persistence.scala:232-235: default journal must exist in system config, not only runtime
  // config.
  let err =
    persistence.journal_for_with_config("", Some(&runtime)).expect_err("default path missing from system config");
  assert!(err.message().contains("missing.default"), "unexpected error: {}", err.message());
}

struct RuntimeConfiguredActor {
  pid: String,
  runtime_config: RuntimePluginConfig,
  probe: ActorRef,
  recovered: Vec<String>,
}

impl PersistentActorBehavior for RuntimeConfiguredActor {
  fn persistence_id(&self) -> &str {
    &self.pid
  }

  fn journal_plugin_id(&self) -> &str {
    "custom.runtime.journal"
  }

  fn snapshot_plugin_id(&self) -> &str {
    "custom.runtime.snapshot"
  }

  fn runtime_plugin_config(&self) -> RuntimePluginConfig {
    self.runtime_config.clone()
  }

  fn receive_recover(
    &mut self,
    _ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::Event(repr) => {
        if let Some(text) = repr.payload.downcast_ref::<String>() {
          self.recovered.push(text.clone());
        }
      },
      | RecoveryEvent::RecoveryCompleted => {
        self.probe.tell(format!("recovered:{}", self.recovered.join(",")), self.probe.no_sender());
      },
      | RecoveryEvent::SnapshotOffer(_) => {},
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<String>().cloned() {
      let probe = self.probe.clone();
      ctx.persist(Message::new(cmd), move |actor, _ctx, evt| {
        if let Some(text) = evt.downcast_ref::<String>() {
          actor.recovered.push(text.clone());
          probe.tell(format!("persisted:{text}"), probe.no_sender());
        }
        Ok(())
      })?;
    }
    Ok(())
  }
}

#[test]
fn persistent_actor_uses_runtime_plugin_config_end_to_end() {
  let mut spec = FraktorSpec::with_setup("RuntimeActor", ActorSystemSetup::empty().with_setup(PersistenceSetup::new()));
  let journal_backing = LocalJournal::default();
  let snapshot_backing = LocalSnapshotStore::default();
  let runtime_config = RuntimePluginConfig::empty()
    .with_journal_plugin_config({
      let j = journal_backing;
      PluginSettings::new(move |_, _| {
        let j = j.clone();
        Ok(AsyncWriteJournal::props(move || j.clone()))
      })
    })
    .with_snapshot_plugin_config({
      let s = snapshot_backing;
      PluginSettings::new(move |_, _| {
        let s = s.clone();
        Ok(SnapshotStore::props(move || s.clone()))
      })
      .with_snapshot_store(SnapshotStoreSettings::new().with_snapshot_is_optional(true))
    });

  let mut probe = TestProbe::new(spec.system_mut());
  let probe_ref = probe.ref_handle();
  let cfg_clone = runtime_config.clone();
  let actor = spec.system_mut().actor_of(EventsourcedActor::props(move || RuntimeConfiguredActor {
    pid: "rt-entity-1".into(),
    runtime_config: cfg_clone.clone(),
    probe: probe_ref.clone(),
    recovered: Vec::new(),
  }));

  assert_eq!(probe.expect_msg_type::<String>(), "recovered:");
  actor.tell("hello".to_string(), spec.test_actor());
  assert_eq!(probe.expect_msg_type::<String>(), "persisted:hello");

  // Second actor recovers the persisted event from the same runtime-configured journal.
  let probe_ref2 = probe.ref_handle();
  let _actor2 = spec.system_mut().actor_of(EventsourcedActor::props(move || RuntimeConfiguredActor {
    pid: "rt-entity-1".into(),
    runtime_config: runtime_config.clone(),
    probe: probe_ref2.clone(),
    recovered: Vec::new(),
  }));
  assert_eq!(probe.expect_msg_type::<String>(), "recovered:hello");
}
