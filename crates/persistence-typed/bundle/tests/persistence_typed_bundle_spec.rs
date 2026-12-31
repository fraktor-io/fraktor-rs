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

//! [`PersistenceTypedBundle`] with real typed actors, files, and Tokio plugins (#3427).

#[cfg(feature = "tokio")]
use std::time::Duration;
use std::{
  env, fs,
  num::NonZeroUsize,
  panic::{self, AssertUnwindSafe},
  path::{Path, PathBuf},
  process::{self, Command},
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
#[cfg(feature = "tokio")]
use fraktor_persistence::PersistenceBundle;
use fraktor_persistence_kernel::adapter::{EventAdapter, EventAdapterSettings};
use fraktor_persistence_kernel::extension::{PersistenceSetup, PluginSettings};
use fraktor_persistence_port::PersistencePluginId;
#[cfg(feature = "tokio")]
use fraktor_persistence_testkit::{
  dilated,
  memory::{InMemoryJournal, InMemorySnapshotStore},
};
use fraktor_persistence_typed::PersistenceTypedBundle;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
#[cfg(feature = "tokio")]
use tokio::runtime::Builder;

const SNAPSHOT_SAVED: &str = "snapshot saved";

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
  fn new() -> Self {
    let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("fraktor-persistence-typed-bundle-{}-{id}", process::id()));
    fs::create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn join(&self, name: &str) -> PathBuf {
    self.0.join(name)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    drop(fs::remove_dir_all(&self.0));
  }
}

fn plugin_id(id: &str) -> PersistencePluginId {
  PersistencePluginId::new(id).expect("valid plugin id")
}

fn file_bundle(root: &Path, name: &str) -> PersistenceTypedBundle {
  PersistenceTypedBundle::file(root, plugin_id(&format!("{name}.journal")), plugin_id(&format!("{name}.snapshots")))
}

fn test_kit(bundles: &[&PersistenceTypedBundle]) -> ActorTestKit {
  let persistence = bundles.iter().fold(PersistenceSetup::new(), |setup, bundle| bundle.register(setup));
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence);
  ActorTestKit::with_setup("PersistenceTypedBundleSpec", setup)
}

/// Appends each command to the text and sends the new text to `replies`. An empty command changes nothing,
/// and `!` also saves a snapshot.
fn text(bundle: &PersistenceTypedBundle, id: &str, replies: &ActorRef<String>) -> Behavior<String> {
  let (on_command, on_signal) = (replies.clone(), replies.clone());
  let behavior = EventSourcedBehavior::new(
    id,
    String::new(),
    move |state: &String, command: &String| -> Effect<String, String> {
      let replies = on_command.clone();
      if command.is_empty() {
        replies.tell(state.clone());
        Effect::none().into()
      } else {
        Effect::persist(command.clone()).then_run(move |state: &String| replies.tell(state.clone())).into()
      }
    },
    |state: String, event: &String| state + event,
  )
  .snapshot_when(|_, event, _| event == "!")
  .receive_signal(move |_, signal, _| {
    let saved = matches!(signal, EffectorSignal::Persistence(EventSourcedSignal::SnapshotCompleted(_)));
    if saved {
      on_signal.tell(SNAPSHOT_SAVED.to_owned());
    }
    Ok(saved)
  });
  bundle.bind(behavior).into_behavior()
}

/// Stores each character of `events` as one event and checks the text after each of them.
fn store_each(kit: &ActorTestKit, bundle: &PersistenceTypedBundle, id: &str, events: &str) {
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(text(bundle, id, probe.actor_ref()));
  for (index, event) in events.char_indices() {
    actor.tell(event.to_string());
    let mut expected = vec![events[..=index].to_owned()];
    if event == '!' {
      expected.push(SNAPSHOT_SAVED.to_owned());
    }
    let mut answers = probe.receive_messages(expected.len());
    // The text and the notice of the snapshot come from two different turns of the plugins.
    answers.sort_by_key(|answer| answer == SNAPSHOT_SAVED);
    assert_eq!(answers, expected, "{id} after event {index} of {events}");
  }
}

/// The actors of both bundles share their persistence ids, so each text comes back whole only when `bind`
/// chose the right files. No plugin is the default of the system.
#[test]
fn bound_behaviors_store_in_their_own_files_and_recover_after_a_restart() {
  const TEXTS: [(&str, &str); 4] = [("a", "b"), ("c!", "d"), ("ef!g", "!"), ("!!", "xyz")];
  let root = TempDir::new();
  let bundles = || (file_bundle(&root.join("left"), "left"), file_bundle(&root.join("right"), "right"));
  {
    let (left, right) = bundles();
    let mut kit = test_kit(&[&left, &right]);
    for (id, texts) in TEXTS.iter().enumerate() {
      store_each(&kit, &left, &format!("text-{id}"), texts.0);
      store_each(&kit, &right, &format!("text-{id}"), texts.1);
    }
    kit.shutdown_test_kit();
  }

  let files = |path: &str| fs::read_dir(root.join(path)).expect("plugin directory").count();
  assert_eq!(files("left/snapshots") - files("right/snapshots"), 3, "four snapshots on the left, one on the right");

  let (left, right) = bundles();
  let kit = test_kit(&[&left, &right]);
  let probe = kit.create_test_probe::<String>();
  for (id, texts) in TEXTS.iter().enumerate() {
    for (bundle, stored) in [(&left, texts.0), (&right, texts.1)] {
      kit.spawn(text(bundle, &format!("text-{id}"), probe.actor_ref())).tell(String::new());
      assert_eq!(probe.receive_message(), stored, "text-{id} after the restart");
    }
  }
}

#[test]
fn register_keeps_the_defaults_and_the_other_plugins_of_the_setup() {
  let root = TempDir::new();
  let first = file_bundle(&root.join("first"), "first");
  let second = file_bundle(&root.join("second"), "second");
  let setup =
    PersistenceSetup::new().with_default_journal("first.journal").with_default_snapshot_store("first.snapshots");
  let setup = second.register(first.register(setup));
  assert_eq!(setup.default_journal(), "first.journal");
  assert_eq!(setup.default_snapshot_store(), "first.snapshots");
  for id in ["first.journal", "first.snapshots", "second.journal", "second.snapshots"] {
    assert!(setup.plugin(id).is_some(), "{id} is registered");
  }
}

#[test]
#[should_panic(expected = "the journal and the snapshot store need different plugin ids")]
fn one_id_for_both_plugins_is_refused() {
  let root = TempDir::new();
  drop(PersistenceTypedBundle::file(&root.0, plugin_id("same"), plugin_id("same")));
}

#[cfg(feature = "tokio")]
#[test]
fn plugins_of_the_tokio_feature_store_for_a_bound_behavior() {
  let runtime = Builder::new_multi_thread().worker_threads(1).enable_time().build().expect("rt");
  let bundle = PersistenceTypedBundle::new(
    plugin_id("tokio.journal"),
    PersistenceBundle::tokio_journal_plugin(runtime.handle().clone(), InMemoryJournal::new),
    plugin_id("tokio.snapshots"),
    PersistenceBundle::tokio_snapshot_store_plugin(runtime.handle().clone(), InMemorySnapshotStore::new),
  );
  let mut kit = test_kit(&[&bundle]);
  for (id, events) in ["a", "!", "bc!d"].into_iter().enumerate() {
    store_each(&kit, &bundle, &format!("text-{id}"), events);
  }
  kit.shutdown_test_kit();
  runtime.shutdown_timeout(dilated(Duration::from_secs(5)));
}

/// Counts the drops of the values of the plugins, which panic once they are armed.
#[derive(Default)]
struct Factories {
  is_armed: AtomicBool,
  drops: AtomicUsize,
}

struct Held(Arc<Factories>);

impl Drop for Held {
  fn drop(&mut self) {
    self.0.drops.fetch_add(1, Ordering::Relaxed);
    assert!(!self.0.is_armed.load(Ordering::Relaxed), "the drop of a value panics (expected)");
  }
}

/// A plugin whose factory and whose two event adapter factories each own a value.
fn plugin_of(factories: &Arc<Factories>) -> PluginSettings {
  let [create, first, second] = [0; 3].map(|_| Held(Arc::clone(factories)));
  let event_adapters = EventAdapterSettings::new()
    .with_adapter("first", move |_| panic!("nobody makes the adapter of {:p}", &first))
    .with_adapter("second", move |_| panic!("nobody makes the adapter of {:p}", &second));
  PluginSettings::new(move |_, _| panic!("nobody starts the plugin of {:p}", &create))
    .with_event_adapters(event_adapters)
}

fn bundle_of(factories: &Arc<Factories>, snapshot_store_id: &str) -> PersistenceTypedBundle {
  let [journal, snapshot_store] = [0; 2].map(|_| plugin_of(factories));
  PersistenceTypedBundle::new(plugin_id("journal"), journal, plugin_id(snapshot_store_id), snapshot_store)
}

/// A second panic while the first one unwinds would abort the process, so this runs in a child process
/// of this binary (#3949). Pekko leaves the plugins to the garbage collector.
#[test]
fn the_last_owner_drops_the_factory_of_each_plugin_by_itself() {
  const IN_CHILD: &str = "FRAKTOR_PERSISTENCE_TYPED_BUNDLE_CHILD";
  let name = "the_last_owner_drops_the_factory_of_each_plugin_by_itself";
  if env::var_os(IN_CHILD).is_none() {
    let output = Command::new(env::current_exe().expect("the path of this test binary"))
      .args(["--exact", name, "--nocapture"])
      .env(IN_CHILD, "1")
      .output()
      .expect("the test binary runs again");
    let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
    assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
    return;
  }
  let dropped = Arc::new(Factories::default());
  let bundle = bundle_of(&dropped, "snapshots");
  dropped.is_armed.store(true, Ordering::Relaxed);
  drop(bundle);
  assert_eq!(dropped.drops.load(Ordering::Relaxed), 6, "each factory goes once");

  let replaced = Arc::new(Factories::default());
  let adapters = EventAdapterSettings::new();
  let held = Held(Arc::clone(&replaced));
  let adapters = adapters.with_adapter("first", move |_| panic!("nobody makes the adapter of {:p}", &held));
  replaced.is_armed.store(true, Ordering::Relaxed);
  drop(adapters.with_adapter("first", |_| Ok(EventAdapter::identity())));
  assert_eq!(replaced.drops.load(Ordering::Relaxed), 1, "the factory that another one replaces goes once");

  let refused = Arc::new(Factories::default());
  refused.is_armed.store(true, Ordering::Relaxed);
  drop(panic::catch_unwind(AssertUnwindSafe(|| bundle_of(&refused, "journal"))).expect_err("equal ids are refused"));
  assert_eq!(refused.drops.load(Ordering::Relaxed), 6, "each factory goes once");
}
