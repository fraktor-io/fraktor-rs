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

//! The actor system, the plugins and the serializer that the specs share.

use std::{
  any::Any,
  env,
  error::Error,
  fmt::{self, Debug, Display},
  fs,
  marker::PhantomData,
  num::NonZeroUsize,
  path::PathBuf,
  process,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_persistence_adaptor_std::storage::LocalSnapshotStore;
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
};
use fraktor_persistence_port::journal::JournalPort;
use fraktor_persistence_tck::drive_port_future;
use fraktor_persistence_testkit::dilated;
use fraktor_testkit::test_kit::TestProbe;
use serde::{de::DeserializeOwned, Serialize};

const JOURNAL: &str = "pekko.persistence.journal.spec";
const LOCAL_SNAPSHOT_STORE: &str = "pekko.persistence.snapshot-store.local";

/// `pekko.test.single-expect-default` of the specs (`PersistenceSpec.scala:87`).
pub const EXPECT: Duration = Duration::from_secs(10);

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

/// `TestException` (`PersistenceSpec.scala`).
#[derive(Debug)]
pub struct TestError(pub String);

impl Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl Error for TestError {}

/// The directory of the snapshots of one test.
struct SnapshotDir(PathBuf);

impl SnapshotDir {
  fn new() -> Self {
    let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-classic-delivery-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create the snapshot directory");
    Self(path)
  }
}

impl Drop for SnapshotDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// The system of a spec: its own journal, and the local snapshot store (`PersistenceSpec.scala:71-88`).
pub struct DeliverySpec {
  pub system: ActorSystem,
  snapshots: SnapshotDir,
}

impl DeliverySpec {
  /// `types` registers the events and the snapshots that the spec stores.
  pub fn new<J: JournalPort + Clone>(name: &str, journal: J, types: SerializationSetup) -> Self {
    let snapshots = SnapshotDir::new();
    let journal = PluginSettings::new(move |_, _| {
      let journal = journal.clone();
      Ok(AsyncWriteJournal::props(move || journal.clone()))
    });
    let persistence = PersistenceSetup::new()
      .with_plugin(JOURNAL, journal)
      .with_default_journal(JOURNAL)
      .with_plugin(LOCAL_SNAPSHOT_STORE, LocalSnapshotStore::plugin_settings(&snapshots.0))
      .with_default_snapshot_store(LOCAL_SNAPSHOT_STORE);
    let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
      .with_setup(types)
      .with_setup(persistence);
    let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    Self { system, snapshots }
  }

  pub fn probe(&mut self) -> TestProbe {
    TestProbe::new(&mut self.system)
  }

  /// Ends the system before the directory of its snapshots goes.
  pub fn stop(self) {
    let Self { system, snapshots } = self;
    drive_port_future(system.terminate(), dilated(EXPECT))
      .expect("the system ends")
      .expect("no report of the end failed");
    drop(snapshots);
  }
}

/// `expectMsg(expected)`.
pub fn expect<T: Any + Clone + Debug + PartialEq>(probe: &mut TestProbe, expected: &T) {
  assert_eq!(probe.expect_msg_type_within::<T>(EXPECT), *expected);
}

/// Stands for the Java serialization of the specs, for one type.
pub struct JsonSerializer<T> {
  identifier: i32,
  payload: PhantomData<fn() -> T>,
}

impl<T: Any + DeserializeOwned + Send + Serialize + Sync> JsonSerializer<T> {
  pub fn details(name: &str, identifier: i32, payload: SerializableType) -> SerializerDetails {
    SerializerDetails::new(name, Arc::new(Self { identifier, payload: PhantomData }), vec![payload])
  }

  fn refused(reason: impl ToString) -> SerializationError {
    SerializationError::new(SerializationErrorKind::NotSerializable, reason.to_string())
  }
}

impl<T: Any + DeserializeOwned + Send + Serialize + Sync> Serializer for JsonSerializer<T> {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(self.identifier)
  }

  fn class_name(&self) -> &str {
    "example.JsonSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let payload = message.downcast_ref::<T>().ok_or_else(|| Self::refused("another type"))?;
    serde_json::to_vec(payload).map_err(Self::refused)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    serde_json::from_slice::<T>(bytes).map(Message::new).map_err(Self::refused)
  }
}
