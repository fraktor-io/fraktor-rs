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
  fmt::Debug,
  fs,
  num::NonZeroUsize,
  path::{Path, PathBuf},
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
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::EventClass,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use fraktor_persistence_adaptor_std::storage::LocalSnapshotStore;
use fraktor_persistence_kernel::{
  classic::{EventsourcedActor, PersistentActorBehavior, RecoveryEvent},
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
  snapshot::protocol::SelectedSnapshot,
};
use fraktor_persistence_tck::drive_port_future;
use fraktor_persistence_testkit::{dilated, memory::InMemoryJournal};
use fraktor_testkit::test_kit::TestProbe;

pub const INMEM_JOURNAL: &str = "pekko.persistence.journal.inmem";
pub const LOCAL_SNAPSHOT_STORE: &str = "pekko.persistence.snapshot-store.local";
/// `pekko.test.single-expect-default` of the specs (`PersistenceSpec.scala:87`).
pub const EXPECT: Duration = Duration::from_secs(10);

/// The identifier of the serializer of the states.
pub const STATE_SERIALIZER_ID: i32 = 5_178;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

/// A directory of the snapshots of one test.
pub struct SnapshotDir(PathBuf);

impl SnapshotDir {
  pub fn new() -> Self {
    let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-classic-snapshots-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create the snapshot directory");
    Self(path)
  }

  pub fn path(&self) -> &Path {
    &self.0
  }

  /// Leaves the snapshot at `sequence_nr` as the `FailingLocalSnapshotStore` of Pekko writes it: a file that
  /// the store finds and cannot read (`SnapshotFailureRobustnessSpec.scala:93-101`).
  pub fn damage(&self, sequence_nr: u64) {
    let part = format!("_{sequence_nr:020}_");
    let mut damaged = 0;
    for entry in fs::read_dir(&self.0).expect("list the snapshots") {
      let path = entry.expect("a snapshot").path();
      if path.file_name().and_then(|name| name.to_str()).is_some_and(|name| name.contains(&part)) {
        fs::write(path, "b0rkb0rk").expect("damage the snapshot");
        damaged += 1;
      }
    }
    assert_eq!(damaged, 1, "one snapshot at {sequence_nr}");
  }
}

impl Drop for SnapshotDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

/// The system of a spec with its `testActor`.
pub struct SnapshotSpec {
  pub system: ActorSystem,
  pub test_actor: TestProbe,
}

impl SnapshotSpec {
  /// `PersistenceSpec.config("inmem", _)`: the journal in memory, and the local store as the default
  /// (`PersistenceSpec.scala:71-88`).
  pub fn new(name: &str, snapshots: &SnapshotDir) -> Self {
    let store = LocalSnapshotStore::plugin_settings(snapshots.path());
    Self::with_persistence(
      name,
      PersistenceSetup::new()
        .with_plugin(LOCAL_SNAPSHOT_STORE, store)
        .with_default_snapshot_store(LOCAL_SNAPSHOT_STORE),
    )
  }

  /// A system with the snapshot stores of `persistence` and the journal in memory.
  pub fn with_persistence(name: &str, persistence: PersistenceSetup) -> Self {
    let journal = InMemoryJournal::new();
    let journal = PluginSettings::new(move |_, _| {
      let journal = journal.clone();
      Ok(AsyncWriteJournal::props(move || journal.clone()))
    });
    let persistence = persistence
      .with_plugin(INMEM_JOURNAL, journal)
      .with_default_journal(INMEM_JOURNAL)
      .with_published_plugin_commands();
    let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
    let serialization = SerializationSetup::new(|cx| {
      let state = cx.types().register::<Vec<String>>("example.State");
      vec![SerializerDetails::new("state", Arc::new(StateSerializer), vec![state])]
    });
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
      .with_setup(serialization)
      .with_setup(persistence);
    let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    let test_actor = TestProbe::new(&mut system);
    Self { system, test_actor }
  }

  pub fn start<B: PersistentActorBehavior>(&mut self, behavior: impl Fn() -> B + Send + Sync + 'static) -> ActorRef {
    self.system.actor_of(EventsourcedActor::props(behavior))
  }

  pub fn test_ref(&self) -> ActorRef {
    self.test_actor.ref_handle()
  }

  /// `actor ! message` with the implicit sender of the spec.
  pub fn tell<M: Any + Send + Sync>(&self, actor: &ActorRef, message: M) {
    actor.tell(Message::new(message), self.test_ref());
  }

  pub fn subscribe_errors(&self) {
    assert!(self.system.event_stream().subscribe(Some(self.test_ref()), EventClass::of::<Error>()));
  }

  pub fn expect<T: PartialEq + Clone + Debug + 'static>(&mut self, expected: T) {
    assert_eq!(self.test_actor.expect_msg_type_within::<T>(EXPECT), expected);
  }

  pub fn expect_text(&mut self, expected: &str) {
    self.expect(expected.to_owned());
  }

  /// Waits for the offer of the snapshot at `sequence_nr`, and returns it.
  pub fn expect_offer(&mut self, persistence_id: &str, sequence_nr: u64) -> SelectedSnapshot {
    let hint = format!("the offer of the snapshot of {persistence_id} at {sequence_nr}");
    self.test_actor.expect_msg_pf(EXPECT, &hint, |message| match message.downcast_ref::<RecoveryEvent>() {
      | Some(RecoveryEvent::SnapshotOffer(offer))
        if offer.metadata.persistence_id == persistence_id && offer.metadata.sequence_nr == sequence_nr =>
      {
        Some(offer.clone())
      },
      | _ => None,
    })
  }

  pub fn expect_recovery_completed(&mut self) {
    self.test_actor.expect_msg_pf(EXPECT, "RecoveryCompleted", |message| {
      matches!(message.downcast_ref::<RecoveryEvent>(), Some(RecoveryEvent::RecoveryCompleted)).then_some(())
    });
  }

  /// Waits for an error in the log whose message begins with `start`, and returns the whole message.
  pub fn expect_error(&mut self, start: &str) -> String {
    let error = self.test_actor.expect_msg_type_within::<Error>(EXPECT);
    let message = error.message().expect("the error has a message").to_owned();
    assert!(message.starts_with(start), "{message}");
    message
  }

  pub fn stop(self) {
    drive_port_future(self.system.terminate(), dilated(EXPECT))
      .expect("the system ends")
      .expect("no report of the end failed");
  }
}

/// The state of a snapshot, as the `List[String]` of the specs.
pub fn state_of(offer: &SelectedSnapshot) -> Vec<String> {
  offer.snapshot.downcast_ref::<Vec<String>>().expect("the snapshot is a state").clone()
}

pub fn list(items: &[&str]) -> Vec<String> {
  items.iter().map(|item| (*item).to_owned()).collect()
}

/// Returns the text of a replayed event.
pub fn text_of(event: &RecoveryEvent) -> Option<&String> {
  match event {
    | RecoveryEvent::Event(repr) => repr.payload.downcast_ref::<String>(),
    | _ => None,
  }
}

struct StateSerializer;

impl StateSerializer {
  fn refused(reason: impl ToString) -> SerializationError {
    SerializationError::new(SerializationErrorKind::NotSerializable, reason.to_string())
  }
}

impl Serializer for StateSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(STATE_SERIALIZER_ID)
  }

  fn class_name(&self) -> &str {
    "example.StateSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let state = message.downcast_ref::<Vec<String>>().ok_or_else(|| Self::refused("not a state"))?;
    serde_json::to_vec(state).map_err(Self::refused)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    serde_json::from_slice::<Vec<String>>(bytes).map(Message::new).map_err(Self::refused)
  }
}
