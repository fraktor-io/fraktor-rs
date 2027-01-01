// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the contract of the recovery from a snapshot on persistent actors whose snapshots are files of
//! the local store.
//!
//! Each step starts a system of its own on a directory with the snapshots of the step. The store and the
//! actors run on thread pools, as they do in an application.

use std::{
  collections::BTreeMap,
  env, fs,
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
    supervision::ActorError,
    Terminated, UnhandledMessage,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_persistence_adaptor_std::storage::LocalSnapshotStore;
use fraktor_persistence_domain::event_sourcing::Recovery;
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
  snapshot::SnapshotStoreSettings,
};
use fraktor_persistence_port::snapshot::{SnapshotRecord, SnapshotStorePort};
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::{dilated, memory::InMemoryJournal};
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{pick, replay_cached_entry, run_mbt, Walks};

const SPEC: &str = "../kernel/specs/interface/persistence_snapshot_recovery_contract.qnt";
const JOURNAL: &str = "inmem";
const STORE: &str = "local";
const ENTITY: &str = "recovering";
const EVENTS: u64 = 5;
const TIMEOUT: Duration = Duration::from_secs(10);
/// The identifier of the serializer of a `String`.
const STRING_SERIALIZER: i32 = 20;
/// An identifier without a serializer, so that the state cannot be read back.
const NO_SERIALIZER: i32 = 5179;

/// A constructor without arguments.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Tag {
  tag: String,
}

impl Tag {
  fn new(tag: &str) -> Self {
    Self { tag: tag.to_owned() }
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  phase: Tag,
  unloaded: u64,
  offered: u64,
  unhandled: bool,
  replayed_from: u64,
  failures: u64,
}

impl Observed {
  fn new() -> Self {
    Self { phase: Tag::new("NotStarted"), unloaded: 0, offered: 0, unhandled: false, replayed_from: 0, failures: 0 }
  }
}

/// What the actor makes of a snapshot offer.
#[derive(Clone, Copy)]
enum Offer {
  Handled,
  Unhandled,
  Thrown,
}

/// Writes the events of the entity.
struct Writer {
  probe: ActorRef,
}

impl PersistentActorBehavior for Writer {
  fn persistence_id(&self) -> &str {
    ENTITY
  }

  fn recovery(&self) -> Recovery {
    Recovery::None
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    ctx.persist(message, |writer, ctx, _| {
      writer.probe.tell(Message::new(ctx.last_sequence_nr()), ctx.self_ref());
      Ok(())
    })
  }
}

/// Asks the recovering actor for an unhandled message, which follows the ones of its recovery.
#[derive(Clone)]
struct Last;

/// Tells its probe what its recovery gives it.
struct Recovering {
  offer: Offer,
  probe: ActorRef,
}

#[derive(Clone)]
enum Given {
  Offer(u64),
  Event(u64),
  Completed,
}

impl PersistentActorBehavior for Recovering {
  fn persistence_id(&self) -> &str {
    ENTITY
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    let number = ctx.last_sequence_nr();
    let given = match event {
      | RecoveryEvent::SnapshotOffer(offer) => Given::Offer(offer.metadata.sequence_nr),
      | RecoveryEvent::Event(_) => Given::Event(number),
      | RecoveryEvent::RecoveryCompleted => Given::Completed,
    };
    self.probe.tell(Message::new(given.clone()), ctx.self_ref());
    match (given, self.offer) {
      | (Given::Offer(_), Offer::Unhandled) => ctx.unhandled(),
      | (Given::Offer(_), Offer::Thrown) => return Err(ActorError::message("no such state")),
      | _ => {},
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    ctx.actor_context_mut().unhandled(Last);
    Ok(())
  }
}

struct SnapshotFiles(PathBuf);

impl SnapshotFiles {
  /// The snapshots of `saved`, whose constructors are those of the type `Saved` in the model.
  fn new(saved: &BTreeMap<u64, Tag>) -> Self {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let files = Self(env::temp_dir().join(format!("fraktor-snapshot-recovery-mbt-{}-{id}", process::id())));
    fs::create_dir_all(&files.0).expect("create the snapshot directory");
    let store = LocalSnapshotStore::open(&files.0, file_dispatcher()).expect("open the snapshot store");
    for (&sequence_nr, kind) in saved {
      let serializer_id = match kind.tag.as_str() {
        | "Absent" => continue,
        | "Refused" => NO_SERIALIZER,
        | _ => STRING_SERIALIZER,
      };
      let record = SnapshotRecord {
        persistence_id: ENTITY.into(),
        sequence_nr,
        timestamp_millis: sequence_nr,
        payload: b"state".to_vec(),
        serializer_id,
        manifest: String::new(),
      };
      drive_port_future(store.save_snapshot(record), dilated(TIMEOUT)).expect("an answer").expect("a snapshot");
      if kind.tag == "Damaged" {
        files.damage(sequence_nr);
      }
    }
    files
  }

  fn path(&self) -> &Path {
    &self.0
  }

  fn damage(&self, sequence_nr: u64) {
    let part = format!("_{sequence_nr:020}_");
    let mut files = fs::read_dir(&self.0).expect("the snapshots").map(|entry| entry.expect("a snapshot").path());
    let file = files.find(|path| path.to_string_lossy().contains(&part)).expect("the snapshot");
    fs::write(file, "b0rkb0rk").expect("damage the snapshot");
  }
}

impl Drop for SnapshotFiles {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

fn start(journal: &InMemoryJournal, snapshots: &Path, optional: bool) -> ActorSystem {
  let journal = journal.clone();
  let journal = PluginSettings::new(move |_, _| {
    let journal = journal.clone();
    Ok(AsyncWriteJournal::props(move || journal.clone()))
  });
  let store = LocalSnapshotStore::plugin_settings(snapshots)
    .with_snapshot_store(SnapshotStoreSettings::new().with_snapshot_is_optional(optional));
  let persistence = PersistenceSetup::new()
    .with_plugin(JOURNAL, journal)
    .with_default_journal(JOURNAL)
    .with_plugin(STORE, store)
    .with_default_snapshot_store(STORE);
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence);
  ActorSystem::with_setup("SnapshotRecoveryReplay", Arc::new(ChannelBoundary::new()), setup)
}

fn end(system: &ActorSystem) {
  drive_port_future(system.terminate(), dilated(TIMEOUT))
    .expect("the system ends")
    .expect("no report of the end failed");
}

/// Returns a journal with the events of the entity.
fn written() -> InMemoryJournal {
  let journal = InMemoryJournal::new();
  let files = SnapshotFiles::new(&BTreeMap::new());
  let mut system = start(&journal, files.path(), false);
  let mut probe = TestProbe::new(&mut system);
  let probe_ref = probe.ref_handle();
  let writer = system.actor_of(EventsourcedActor::props(move || Writer { probe: probe_ref.clone() }));
  for number in 1..=EVENTS {
    writer.tell(format!("event-{number}"), writer.no_sender());
    assert_eq!(probe.expect_msg_type_within::<u64>(TIMEOUT), number);
  }
  end(&system);
  journal
}

/// Lets an actor recover, and returns what the actor, the log and the event stream show of it.
fn recover(journal: &InMemoryJournal, saved: &BTreeMap<u64, Tag>, optional: bool, offer: Offer) -> Observed {
  let files = SnapshotFiles::new(saved);
  let mut system = start(journal, files.path(), optional);
  let mut probe = TestProbe::new(&mut system);
  for class in [EventClass::of::<Error>(), EventClass::of::<UnhandledMessage>()] {
    assert!(system.event_stream().subscribe(Some(probe.ref_handle()), class));
  }
  let probe_ref = probe.ref_handle();
  let actor = system.actor_of(EventsourcedActor::props(move || Recovering { offer, probe: probe_ref.clone() }));
  probe.watch(&actor);

  let mut observed = Observed::new();
  let mut replayed = Vec::new();
  while !probe.expect_msg_pf(TIMEOUT, "a sign of the recovery", |message| {
    Some(note(message, &actor, &mut observed, &mut replayed))
  }) {}
  end(&system);
  if let Some(&first) = replayed.first() {
    assert_eq!(replayed, (first..=EVENTS).collect::<Vec<_>>(), "the replay has no gap");
    observed.replayed_from = first;
  }
  observed
}

/// Adds `message` to what is `observed`, and returns whether it is the last one of the recovery.
fn note(message: &Message, actor: &ActorRef, observed: &mut Observed, replayed: &mut Vec<u64>) -> bool {
  if let Some(error) = message.downcast_ref::<Error>() {
    let text = error.message().expect("the error has a message");
    if text.starts_with("Error loading snapshot [recovering, ") {
      observed.unloaded += 1;
    } else {
      assert!(text.starts_with("Persistence failure when replaying events for persistenceId [recovering]"), "{text}");
      observed.failures += 1;
    }
  } else if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
    if unhandled.message().is::<Last>() {
      return true;
    }
    assert!(unhandled.message().is::<RecoveryEvent>(), "another unhandled message");
    observed.unhandled = true;
  } else if message.is::<Terminated>() {
    observed.phase = Tag::new("Stopped");
    return true;
  } else {
    match message.downcast_ref::<Given>().expect("a sign of the actor") {
      | Given::Offer(number) => observed.offered = *number,
      | Given::Event(number) => replayed.push(*number),
      | Given::Completed => {
        observed.phase = Tag::new("Running");
        actor.tell(Last, actor.no_sender());
      },
    }
  }
  false
}

struct RecoveryDriver {
  journal: InMemoryJournal,
  observed: Observed,
}

impl RecoveryDriver {
  fn new() -> Self {
    Self { journal: written(), observed: Observed::new() }
  }
}

/// Snapshots by their sequence numbers.
fn snapshots(kind: impl Fn(u64) -> &'static str) -> BTreeMap<u64, Tag> {
  (1..=4).map(|place| (place, Tag::new(kind(place)))).collect()
}

impl ReplayDriver for RecoveryDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "observed"], nondet: &[] }
  }

  /// A broken version has the recovery of the sound one.
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let only = |kind: &'static str| {
      let place: u64 = pick(step, "place");
      snapshots(move |other| if other == place { kind } else { "Absent" })
    };
    let (saved, optional, offer) = match step.action_taken() {
      | "init" => {
        self.observed = Observed::new();
        return Ok(());
      },
      | "recover" | "step" => {
        let offer: Tag = pick(step, "offer");
        let offer = match offer.tag.as_str() {
          | "Handled" => Offer::Handled,
          | "Unhandled" => Offer::Unhandled,
          | _ => Offer::Thrown,
        };
        (pick(step, "saved"), pick(step, "optional"), offer)
      },
      | "mutantUnhandledOfferShortensTheReplay" => (only("Readable"), false, Offer::Unhandled),
      | "mutantRefusedStateEndsTheLoad" => {
        let place: u64 = pick(step, "place");
        let saved = snapshots(|other| match other {
          | other if other == place => "Refused",
          | other if other < place => "Readable",
          | _ => "Absent",
        });
        (saved, false, Offer::Handled)
      },
      | "mutantTriesEverySnapshot" => {
        let unreadable: Tag = pick(step, "unreadable");
        let mut saved = snapshots(|_| "Readable");
        saved.iter_mut().filter(|(place, _)| **place > 1).for_each(|(_, kind)| *kind = unreadable.clone());
        (saved, false, Offer::Handled)
      },
      | "mutantOptionalSnapshotStopsTheActor" => (only("Damaged"), true, Offer::Handled),
      | "mutantHidesTheFailure" => (only("Readable"), false, Offer::Thrown),
      | other => panic!("unknown action {other}"),
    };
    self.observed = recover(&self.journal, &saved, optional, offer);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.observed.clone())
  }
}

impl Driver for RecoveryDriver {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<RecoveryDriver> for Observed {
  fn from_driver(driver: &RecoveryDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn follow(mode: ReplayMode, step: &str) -> Result<usize, String> {
  let driver = RecoveryDriver::new();
  match mode {
    | ReplayMode::Cache => replay_cached_entry("persistence_snapshot_recovery_contract", step, driver),
    | ReplayMode::Live => run_mbt(SPEC, &Walks { step, count: 20, steps: 8 }, driver),
  }
}

fn assert_recoveries_like_the_contract(mode: ReplayMode) {
  let states = follow(mode, "step").unwrap_or_else(|difference| panic!("{difference}"));
  assert!(states > 150, "replayed only {states} states");
}

/// Each broken version shows in the step that is broken.
fn assert_finds_each_broken_recovery(mode: ReplayMode) {
  let versions = [
    ("mutantUnhandledOfferShortensTheReplay", "replayedFrom: expected "),
    ("mutantRefusedStateEndsTheLoad", "failures: expected 1, got 0"),
    ("mutantTriesEverySnapshot", "failures: expected 0, got 1"),
    ("mutantOptionalSnapshotStopsTheActor", "failures: expected 1, got 0"),
    ("mutantHidesTheFailure", "failures: expected 0, got 1"),
  ];
  for (broken, field) in versions {
    let difference = follow(mode, &format!("{broken}Step")).expect_err(broken);
    assert!(difference.contains(&format!(" {broken}.{field}")), "{broken} elsewhere: {difference}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actors_recover_from_local_snapshots_like_the_contract() {
  assert_recoveries_like_the_contract(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn persistent_actors_leave_each_broken_recovery_where_it_differs() {
  assert_finds_each_broken_recovery(mode_of_the_run());
}

#[test]
fn persistent_actors_recover_like_the_cached_walks() {
  assert_recoveries_like_the_contract(ReplayMode::Cache);
}

#[test]
fn persistent_actors_leave_each_cached_broken_recovery() {
  assert_finds_each_broken_recovery(ReplayMode::Cache);
}
