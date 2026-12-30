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

//! An actor system whose queries read what the specs write to an in-memory journal.
//!
//! The specs of Pekko write through a persistent actor (`TestActor.scala:27-46`). This crate may not depend on the
//! persistence kernel, so [`Fixture::persist`] writes the record that such an actor hands to its journal.

use std::{
  fmt::Debug,
  num::NonZeroUsize,
  sync::Arc,
  thread::sleep,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, extension::ExtensionId, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_persistence_port::{
  journal::{JournalPort, JournalRecord, JournalWriteBatch},
  registry::{ErasedDurableStateStore, ErasedJournal, ErasedReadJournal, ErasedSnapshotStore},
  PersistencePluginId, PersistencePluginRegistry,
};
use fraktor_persistence_query::{
  EventEnvelope, PersistenceId, PersistenceQuery, ReadJournalSettings, RegistryReadJournal,
};
use fraktor_persistence_tck::drive_port_future;
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryJournal, InMemoryReadJournal},
};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  materializer::StreamMaterializer,
  stage_actor::StreamSupervisor,
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};

const JOURNAL: &str = "in-memory";

/// Resolves the read side of the journal, as the configuration does in the original.
pub(crate) struct Plugins(InMemoryReadJournal);

impl PersistencePluginRegistry for Plugins {
  fn read_journal(&self, id: &PersistencePluginId) -> Option<&dyn ErasedReadJournal> {
    (id.as_str() == JOURNAL).then_some(&self.0)
  }

  fn journal(&self, _: &PersistencePluginId) -> Option<&dyn ErasedJournal> {
    None
  }

  fn snapshot_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedSnapshotStore> {
    None
  }

  fn durable_state_store(&self, _: &PersistencePluginId) -> Option<&dyn ErasedDurableStateStore> {
    None
  }
}

pub(crate) struct Fixture {
  pub(crate) queries: RegistryReadJournal<Plugins>,
  journal: InMemoryJournal,
  materializer: StreamMaterializer,
  _system: ActorSystem,
}

impl Fixture {
  /// Uses the buffer size of the reference configuration and the refresh interval of the specs.
  pub(crate) fn new(name: &str) -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let default = boundary.default_dispatcher_executor_factory().expect("default dispatcher");
    let internal = boundary.internal_dispatcher_executor_factory().expect("internal dispatcher");
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup(name, boundary, setup);
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let journal = InMemoryJournal::new();
    let settings = ReadJournalSettings {
      page_size: NonZeroUsize::new(100).expect("a positive size"),
      refresh_interval: Duration::from_secs(1),
    };
    let plugins = Arc::new(Plugins(InMemoryReadJournal::new(&journal)));
    let extension = PersistenceQuery::new(plugins, settings).get(&mut system).expect("extension");
    let plugin_id = PersistencePluginId::new(JOURNAL).expect("a plugin id");
    Self {
      queries: extension.read_journal_for(&plugin_id).expect("read journal"),
      journal,
      materializer: StreamMaterializer::defaults().with_supervisor(&supervisor),
      _system: system,
    }
  }

  /// Persists one event and waits until the journal has stored it.
  pub(crate) fn persist(&self, persistence_id: &str, sequence_nr: u64, event: &str) {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("a time after the epoch");
    let record = JournalRecord {
      persistence_id: persistence_id.into(),
      sequence_nr,
      payload: event.as_bytes().to_vec(),
      serializer_id: 1,
      manifest: "text".into(),
      adapter_manifest: Arc::default(),
      writer_uuid: "writer".into(),
      timestamp_millis: u64::try_from(now.as_millis()).expect("milliseconds"),
      tags: Vec::new(),
      deleted: false,
    };
    let batch = JournalWriteBatch::new(persistence_id.into(), vec![record]).expect("batch");
    let stored = drive_port_future(self.journal.write_messages(vec![batch]), limit()).expect("write");
    assert_eq!(stored, Ok(vec![Ok(())]));
  }

  /// Deletes the events up to `to_sequence_nr`, and waits until they are gone.
  pub(crate) fn delete(&self, persistence_id: &str, to_sequence_nr: u64) {
    let deletion = self.journal.delete_messages_to(persistence_id, to_sequence_nr);
    assert_eq!(drive_port_future(deletion, limit()).expect("delete"), Ok(()));
  }

  pub(crate) fn run<T: Send + 'static>(&self, source: Source<T>) -> Arc<TestSubscriber<T>> {
    source.run_with(&TestSink::probe(), &self.materializer).expect("materialized")
  }
}

fn limit() -> Duration {
  dilated(Duration::from_secs(10))
}

pub(crate) fn id(name: &str) -> PersistenceId {
  PersistenceId::new(name).expect("a name")
}

/// `src.map(_.event)`.
pub(crate) fn events(source: Source<EventEnvelope>) -> Source<String> {
  source.via(Flow::from_function(|envelope: EventEnvelope| String::from_utf8(envelope.event).expect("a text")))
}

/// `expectNoMessage(remaining)`.
pub(crate) fn expect_no_message<T: Debug + Send + 'static>(probe: &TestSubscriber<T>, remaining: Duration) {
  sleep(dilated(remaining));
  probe.expect_no_message();
}
