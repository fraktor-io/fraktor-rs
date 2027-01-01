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

//! What `LoadPluginSpec` leaves open about the plugins of a system, on real
//! threads (#2587).
//!
//! Pekko v2.0.0:
//! `persistence/src/main/scala/org/apache/pekko/persistence/Persistence.scala:230-253,268-316,
//! 362-425`.

mod quint_replays {
  mod full_mailbox;
  mod gated_store;
  mod observed_completions;

  pub(super) use full_mailbox::FullMailbox;
  pub(super) use gated_store::{submit, submit_to, FactoryGate, FactoryResult, GatedStore, CLEANUP};
  pub(super) use observed_completions::one_place_by_default;
}

use quint_replays::{
  one_place_by_default, submit, submit_to, FactoryGate, FactoryResult, FullMailbox, GatedStore, CLEANUP,
};
use std::{
  iter::repeat_with,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{channel, Receiver, Sender},
    Arc, Barrier, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    dispatch_settings::DispatchSettings,
    extension::ExtensionError,
    setup::{ActorSystemSetup, Setup},
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
  routing::TimeoutError,
};
use fraktor_actor_port::{executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory};
use fraktor_persistence_kernel::{
  adapter::{EventAdapter, EventAdapterSettings, ReadEventAdapter},
  extension::{
    Persistence, PersistenceDispatchers, PersistenceExtension, PersistenceSetup, PluginLookupError, PluginSettings,
  },
  journal::protocol::WriteResponse,
  snapshot::protocol::SaveSnapshotFailure,
};
use fraktor_testkit::{
  event_filter::EventFilter, fraktorspec::FraktorSpec, test_kit::TestProbe, test_kit_extension::TestTimeFactor,
};

const PLUGIN: &str = "my.plugin";
const NO_SNAPSHOT_STORE: &str = "pekko.persistence.no-snapshot-store";

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Makes real pools, and sends the settings that it is asked for with the name of each.
struct NotingFactory {
  asked: Mutex<Sender<(String, ExecutorSettings)>>,
  pool: ForkJoinExecutorFactory,
}

impl DispatcherExecutorFactory for NotingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.pool.create(name)
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.asked.lock().expect("the sender").send((name.to_owned(), *settings)).expect("the test reads");
    self.pool.create_with_settings(name, settings)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.pool.create_pinned(name)
  }
}

struct Unread;

impl ReadEventAdapter for Unread {
  fn from_journal(&self, event: &Message, _: &str) -> Result<Vec<Message>, ActorError> {
    Ok(vec![event.clone()])
  }
}

fn arrives<T>(received: &Receiver<T>, what: &str) -> T {
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  received.recv_timeout(limit).unwrap_or_else(|error| panic!("{what}: {error}"))
}

/// A system whose default dispatcher has `parallelism` threads of its own.
fn system(parallelism: usize, dispatchers: Dispatchers, persistence: PersistenceSetup) -> ActorSystem {
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(parallelism).expect("a thread")));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers.with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5)))
    .with_setup(persistence);
  ActorSystem::with_setup("Plugins", Arc::new(ChannelBoundary::new()), setup)
}

fn on_one_thread(persistence: PersistenceSetup) -> ActorSystem {
  system(1, Dispatchers::with_defaults(), persistence)
}

fn idle() -> PluginSettings {
  PluginSettings::new(|_, _| Ok(Props::new(|| Idle)))
}

/// A plugin that counts how often its actor is described.
fn counted(count: &Arc<AtomicUsize>) -> PluginSettings {
  let count = Arc::clone(count);
  PluginSettings::new(move |_, _| {
    count.fetch_add(1, Ordering::Relaxed);
    Ok(Props::new(|| Idle))
  })
}

fn persistence(system: &ActorSystem) -> Arc<Persistence> {
  Persistence::get(&system.downgrade()).expect("the extension")
}

fn failure<T>(result: Result<T, PluginLookupError>) -> String {
  result.map_or_else(|error| error.to_string(), |_| "no failure".to_owned())
}

/// Calls `start` in the turn in which an actor of `system` starts.
fn in_a_turn(system: &mut ActorSystem, start: impl Fn(&ActorContext<'_>) + Send + Sync + 'static) {
  let props = Props::with_context(move |context| {
    start(context);
    Idle
  });
  drop(system.actor_of(props));
}

#[test]
fn threads_that_ask_at_the_same_time_share_one_actor() {
  let count = Arc::new(AtomicUsize::new(0));
  let system = on_one_thread(PersistenceSetup::new().with_plugin(PLUGIN, counted(&count)));
  let together = Arc::new(Barrier::new(8));
  let asking: Vec<_> = (0..8)
    .map(|_| {
      let (system, together) = (system.downgrade(), Arc::clone(&together));
      thread::spawn(move || {
        together.wait();
        Persistence::get(&system).expect("the extension").journal_for(PLUGIN).expect("the journal")
      })
    })
    .collect();
  let mut journals = Vec::with_capacity(asking.len());
  for thread in asking {
    journals.push(thread.join().expect("the thread ends"));
  }
  assert!(journals.iter().all(|journal| *journal == journals[0]));
  assert_eq!(journals[0].path().to_string(), "fraktor://Plugins/system/my.plugin");
  assert_eq!(count.load(Ordering::Relaxed), 1);
}

#[test]
fn an_actor_starts_a_plugin_in_its_own_turn_on_the_only_thread() {
  let (ask, asked) = channel();
  let started = PluginSettings::new(move |_, _| {
    let ask = ask.clone();
    Ok(Props::with_context(move |context| {
      ask.send(thread::current().name().map(str::to_owned)).expect("the test waits");
      let persistence = Persistence::get(&context.system()).expect("the extension");
      persistence.adapters_for(PLUGIN).expect("the adapters of the plugin itself");
      assert_eq!(persistence.journal_for(PLUGIN).expect("the plugin itself"), context.self_ref());
      Idle
    }))
  });
  let mut system = on_one_thread(PersistenceSetup::new().with_plugin(PLUGIN, started));
  let (answer, answered) = channel();
  in_a_turn(&mut system, move |context| {
    let journal = Persistence::get(&context.system()).expect("the extension").journal_for(PLUGIN);
    answer.send(journal.expect("the journal")).expect("the test waits");
  });
  let journal = arrives(&answered, "the actor gets the journal");
  let thread = arrives(&asked, "the journal starts").expect("a named thread");
  assert!(thread.starts_with("Plugins-pekko.actor.default-dispatcher-"), "{thread}");
  assert_eq!(persistence(&system).journal_for(PLUGIN).expect("the journal"), journal);
}

#[test]
fn a_plugin_that_starts_with_the_extension_may_ask_for_it() {
  let (ask, asked) = channel();
  let started = PluginSettings::new(move |_, config_path| {
    let (ask, config_path) = (ask.clone(), config_path.to_owned());
    Ok(Props::with_context(move |context| {
      let persistence = Persistence::get(&context.system()).expect("the extension");
      let own = persistence.journal_for(&config_path).expect("the plugin itself");
      ask.send((config_path.clone(), own == context.self_ref())).expect("the test waits");
      Idle
    }))
  });
  let setup = PersistenceSetup::new()
    .with_plugin(PLUGIN, started.clone())
    .with_plugin("my.snapshots", started)
    .with_default_journal(PLUGIN)
    .with_auto_start_journals([""])
    .with_auto_start_snapshot_stores(["my.snapshots"]);
  let mut system = on_one_thread(setup);
  system.register_extension(&PersistenceExtension).expect("the extension");
  let started = [arrives(&asked, "the journal starts"), arrives(&asked, "the snapshot store starts")];
  assert_eq!(started, [(PLUGIN.to_owned(), true), ("my.snapshots".to_owned(), true)]);
}

#[test]
fn an_auto_start_that_fails_fails_the_extension_for_good() {
  let system = on_one_thread(PersistenceSetup::new().with_auto_start_journals(["unknown"]));
  for _ in 0..2 {
    let extension = Persistence::get(&system.downgrade());
    assert_eq!(
      failure(extension.map_err(Into::into)),
      "PluginLookupError: Journal plugin [unknown] configuration doesn't exist."
    );
  }
}

#[test]
fn only_who_needs_the_default_journal_has_to_configure_it() {
  let system = on_one_thread(PersistenceSetup::new().with_plugin(PLUGIN, idle()));
  let persistence = persistence(&system);
  persistence.journal_for(PLUGIN).expect("a journal that is named");
  let missing = "Default journal plugin is not configured, see 'reference.conf'";
  assert_eq!(failure(persistence.journal_for("")), missing);
  assert_eq!(failure(persistence.adapters_for("")), missing);
}

#[test]
fn a_plugin_without_settings_fails() {
  let setup = PersistenceSetup::new().with_default_journal("gone").with_default_snapshot_store("lost");
  let system = on_one_thread(setup);
  let persistence = persistence(&system);
  assert_eq!(failure(persistence.journal_for("")), "Journal plugin [gone] configuration doesn't exist.");
  assert_eq!(failure(persistence.adapters_for("other")), "Journal plugin [other] configuration doesn't exist.");
  assert_eq!(failure(persistence.snapshot_store_for("")), "Snapshot store plugin [lost] configuration doesn't exist.");
}

#[test]
fn a_missing_default_snapshot_store_is_reported_once() {
  let mut spec =
    FraktorSpec::with_setup("NoSnapshotStore", ActorSystemSetup::empty().with_setup(PersistenceSetup::new()));
  let persistence = persistence(spec.system());
  let warning = EventFilter::warning().start("No default snapshot store configured!").with_occurrences(1);
  let stores = spec.intercept(&warning, |_| [(); 2].map(|()| persistence.snapshot_store_for("").expect("a store")));
  assert_eq!(stores[0], stores[1]);
  assert_eq!(stores[0].path().name(), NO_SNAPSHOT_STORE);
}

#[test]
fn an_actor_that_could_not_start_is_tried_again() {
  let count = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&count);
  let plugin = PluginSettings::new(move |_, _| match counted.fetch_add(1, Ordering::Relaxed) {
    | 0 => Err(ExtensionError::new("TestException", "not yet")),
    | _ => Ok(Props::new(|| Idle)),
  });
  let system = on_one_thread(PersistenceSetup::new().with_plugin(PLUGIN, plugin));
  let persistence = persistence(&system);
  assert_eq!(failure(persistence.journal_for(PLUGIN)), "TestException: not yet");
  let journal = persistence.journal_for(PLUGIN).expect("the second try");
  assert_eq!(persistence.journal_for(PLUGIN).expect("the same journal"), journal);
  assert_eq!(count.load(Ordering::Relaxed), 2);
}

#[test]
fn a_failure_of_the_event_adapters_is_kept() {
  let count = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&count);
  let adapters =
    EventAdapterSettings::new().with_adapter("late", move |_| match counted.fetch_add(1, Ordering::Relaxed) {
      | 0 => Err(ExtensionError::new("TestException", "not yet")),
      | _ => Ok(EventAdapter::read_only(Unread)),
    });
  let system = on_one_thread(PersistenceSetup::new().with_plugin(PLUGIN, idle().with_event_adapters(adapters)));
  let persistence = persistence(&system);
  assert_eq!(failure(persistence.adapters_for(PLUGIN)), "TestException: not yet");
  assert_eq!(failure(persistence.journal_for(PLUGIN)), "TestException: not yet");
  assert_eq!(count.load(Ordering::Relaxed), 1);
}

#[test]
fn a_plugin_runs_on_the_dispatcher_of_its_settings() {
  let (ask, asked) = channel();
  let ask = Mutex::new(ask);
  let plugin = PluginSettings::new(move |_, _| {
    let ask = ask.lock().expect("no panic").clone();
    Ok(Props::new(move || {
      ask.send(thread::current().name().map(str::to_owned)).expect("the test waits");
      Idle
    }))
  });
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::MIN));
  let dispatchers = Dispatchers::with_defaults().with_executor("plugin-dispatcher", threads, Throughput::new(1));
  let setup = PersistenceSetup::new().with_plugin(PLUGIN, plugin.with_dispatcher("plugin-dispatcher"));
  let system = system(1, dispatchers, setup);
  persistence(&system).journal_for(PLUGIN).expect("the journal");
  let thread = arrives(&asked, "the journal starts").expect("a named thread");
  assert!(thread.starts_with("Plugins-plugin-dispatcher-"), "{thread}");
}

/// `reference.conf:74-95`: one pinned dispatcher and two pools, which every persistence setup brings along.
#[test]
fn the_persistence_setup_brings_its_default_dispatchers() {
  let kinds = |dispatchers: &Dispatchers| {
    [
      "pekko.persistence.dispatchers.default-plugin-dispatcher",
      "pekko.persistence.dispatchers.default-replay-dispatcher",
      "pekko.persistence.dispatchers.default-stream-dispatcher",
    ]
    .map(|id| dispatchers.kind_of(id))
  };

  assert_eq!(kinds(&Dispatchers::with_defaults()), [None; 3]);
  let defined = PersistenceSetup::new().default_dispatchers().expect("the dispatchers of the module");
  let pool = Some(DispatcherKind::ForkJoin);
  assert_eq!(kinds(&defined), [Some(DispatcherKind::Pinned), pool, pool]);
}

/// `ActorSystem.scala:855-860`: each setting of the application goes ahead of the one in the `reference.conf`
/// of the module, whichever of its two setups the application uses.
#[test]
fn both_setups_of_an_application_go_ahead_of_the_default_dispatchers() {
  let stream = PersistenceDispatchers::DEFAULT_STREAM_DISPATCHER_ID;
  let three = ExecutorSettings::empty().with_parallelism_max(3);
  let mut configured = DispatchSettings::new();
  configured.set_dispatcher_executor_settings(stream, three);
  for (own, configured) in [
    (Dispatchers::with_defaults(), configured),
    (Dispatchers::with_defaults().with_executor_settings(stream, three), DispatchSettings::new()),
  ] {
    let (ask, asked) = channel();
    let factory = NotingFactory { asked: Mutex::new(ask), pool: ForkJoinExecutorFactory::new(NonZeroUsize::MIN) };
    let setup = ActorSystemSetup::empty()
      .with_setup(std_dispatcher_prerequisites())
      .with_setup(own.with_executor(DEFAULT_DISPATCHER_ID, Arc::new(factory), Throughput::new(5)))
      .with_setup(configured)
      .with_setup(PersistenceSetup::new());
    let mut system = ActorSystem::with_setup("Plugins", Arc::new(ChannelBoundary::new()), setup);
    drop(system.actor_of(Props::new(|| Idle).with_dispatcher(stream)));
    let (_, settings) = repeat_with(|| arrives(&asked, "the pool of the stream dispatcher"))
      .find(|(name, _)| name.starts_with(&format!("Plugins-{stream}")))
      .expect("an endless iterator");
    assert_eq!(settings.parallelism_max, Some(3), "the application gives the maximum");
    assert_eq!(settings.parallelism_min, Some(2), "the module gives the minimum");
  }
}

#[test]
fn actor_system_termination_waits_for_accepted_journal_write_and_snapshot_save() {
  let (started, entries) = channel();
  let (finished, returns) = channel();
  let store = GatedStore::new(started, finished);
  let system = system(2, Dispatchers::with_defaults(), store.setup());
  let plugins = persistence(&system);
  let journal = plugins.journal_for("journal").expect("journal");
  let snapshots = plugins.snapshot_store_for("snapshots").expect("snapshots");
  submit(&journal, 1, false);
  submit(&journal, 2, false);
  assert_eq!(arrives(&entries, "first write"), 1);
  assert_eq!(arrives(&entries, "second write"), 2);
  submit(&snapshots, 3, true);
  assert_eq!(arrives(&entries, "save"), 3);
  let term = system.terminate();
  for id in [2, 1, 3] {
    assert!(
      term.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_millis(100))).is_err(),
      "terminated before call {id} returned"
    );
    store.release(id, true);
    assert_eq!(arrives(&returns, "storage completion"), id);
  }
  term.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
}

#[test]
fn panicking_store_does_not_strand_the_hook() {
  for snapshot in [false, true] {
    let (started, entries) = channel();
    let (finished, _returns) = channel();
    let store = GatedStore::new(started, finished);
    let system = on_one_thread(store.setup());
    let plugins = persistence(&system);
    let plugin = if snapshot { plugins.snapshot_store_for("snapshots") } else { plugins.journal_for("journal") };
    submit(&plugin.expect("plugin"), 1, snapshot);
    assert_eq!(arrives(&entries, "call"), 1);
    let term = system.terminate();
    store.release(1, false);
    store.release(CLEANUP, true);
    term.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
  }
}

#[test]
fn termination_does_not_start_unused_plugins() {
  for lookup_adapters in [false, true] {
    let count = Arc::new(AtomicUsize::new(0));
    let system = on_one_thread(PersistenceSetup::new().with_plugin(PLUGIN, counted(&count)));
    let plugins = persistence(&system);
    if lookup_adapters {
      plugins.adapters_for(PLUGIN).expect("only adapters");
    }
    system.terminate().await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
    assert_eq!(count.load(Ordering::Relaxed), 0);
  }
}

#[test]
fn stopping_the_plugin_cannot_release_its_open_call() {
  for (snapshot, fail) in [(false, false), (true, false), (true, true)] {
    let (started, entries) = channel();
    let (finished, returns) = channel();
    let store = GatedStore::new(started, finished);
    let mut system = system(2, Dispatchers::with_defaults(), store.setup());
    let plugins = persistence(&system);
    let plugin = if snapshot { plugins.snapshot_store_for("snapshots") } else { plugins.journal_for("journal") };
    let plugin = plugin.expect("plugin");
    submit(&plugin, 1, snapshot);
    assert_eq!(arrives(&entries, "call"), 1);
    let mut watcher = TestProbe::new(&mut system);
    watcher.watch(&plugin);
    system.stop(&plugin);
    let wait = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    assert_eq!(watcher.expect_msg_terminated_within(wait).target(), &plugin);
    let term = system.terminate();
    assert!(term.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_millis(150))).is_err());
    if fail {
      store.fail_save(1);
    } else {
      store.release(1, true);
    }
    assert_eq!(arrives(&returns, "storage return"), 1);
    term.await_result(wait);
    assert!(entries.try_recv().is_err(), "a stopped store cannot start cleanup");
  }
}

#[test]
fn journal_timeout_does_not_finish_the_storage_call() {
  let factor = TestTimeFactor::from_env();
  for id in [1, 2] {
    let (started, entries) = channel();
    let (finished, returns) = channel();
    let store = GatedStore::new(started, finished);
    let setup = store.setup_with_timeout(factor.dilated(Duration::from_millis(100)));
    let mut system = system(2, Dispatchers::with_defaults(), setup);
    let journal = persistence(&system).journal_for("journal").expect("journal");
    let mut probe = TestProbe::new(&mut system);
    submit_to(&journal, id, false, probe.ref_handle());
    assert_eq!(arrives(&entries, "write"), id);
    assert!(matches!(probe.expect_msg_type::<WriteResponse>(), WriteResponse::WriteMessagesFailed { .. }));
    let WriteResponse::WriteMessageFailure { cause, .. } = probe.expect_msg_type() else {
      panic!("expected a timed out write");
    };
    assert!(cause.is::<TimeoutError>(), "{cause}");
    // The timeout of the breaker mixes in `NoStackTrace` (CircuitBreaker.scala:727, #4051). That of the second
    // write, which bypasses the breaker, is a plain `TimeoutException` (AsyncWriteJournal.scala:91-93).
    assert_eq!(FailureCause::from(cause).leaves_out_stack_trace(), id == 1);
    let term = system.terminate();
    let early = term.try_await_result(factor.dilated(Duration::from_millis(100))).is_ok();
    store.release(id, true);
    assert!(!early, "write {id} was still open after timeout");
    assert_eq!(arrives(&returns, "late write"), id);
    term.await_result(factor.dilated(Duration::from_secs(5)));
  }
}

#[test]
fn failed_save_transfers_its_admission_to_cleanup_during_shutdown() {
  let factor = TestTimeFactor::from_env();
  let (started, entries) = channel();
  let (finished, returns) = channel();
  let store = GatedStore::new(started, finished);
  let system = system(2, Dispatchers::with_defaults(), store.setup());
  let snapshots = persistence(&system).snapshot_store_for("snapshots").expect("snapshots");
  submit(&snapshots, 1, true);
  assert_eq!(arrives(&entries, "save"), 1);
  let term = system.terminate();
  let pause = factor.dilated(Duration::from_millis(150));
  assert!(term.try_await_result(pause).is_err());
  store.fail_save(1);
  assert_eq!(arrives(&returns, "failed save"), 1);
  assert!(term.try_await_result(pause).is_err(), "cleanup was skipped");
  assert_eq!(arrives(&entries, "cleanup"), CLEANUP);
  store.release(CLEANUP, true);
  assert_eq!(arrives(&returns, "cleanup completed"), CLEANUP);
  term.await_result(factor.dilated(Duration::from_secs(5)));
}

#[test]
fn snapshot_timeout_keeps_both_storage_futures_until_the_last_return() {
  let factor = TestTimeFactor::from_env();
  for order in [[1, CLEANUP], [CLEANUP, 1]] {
    let (started, entries) = channel();
    let (finished, returns) = channel();
    let store = GatedStore::new(started, finished);
    let setup = store.setup_with_timeout(factor.dilated(Duration::from_millis(100)));
    let mut system = system(2, Dispatchers::with_defaults(), setup);
    let snapshots = persistence(&system).snapshot_store_for("snapshots").expect("snapshots");
    let mut probe = TestProbe::new(&mut system);
    submit_to(&snapshots, 1, true, probe.ref_handle());
    assert_eq!(arrives(&entries, "save"), 1);
    let failure = probe.expect_msg_type::<SaveSnapshotFailure>();
    assert!(failure.cause.is::<TimeoutError>(), "{}", failure.cause);
    assert_eq!(arrives(&entries, "cleanup"), CLEANUP);
    let term = system.terminate();
    for id in order {
      let early = term.try_await_result(factor.dilated(Duration::from_millis(200))).is_ok();
      store.release(id, true);
      assert!(!early, "terminated before storage operation {id} returned");
      assert_eq!(arrives(&returns, "late operation"), id);
    }
    term.await_result(factor.dilated(Duration::from_secs(5)));
  }
}

fn factory_system(setup: PersistenceSetup) -> ActorSystem {
  let threads = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two factory threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor("factory-dispatcher", threads, Throughput::new(1));
  system(2, dispatchers, setup)
}

#[test]
fn shutdown_waits_for_queued_work_on_both_starting_plugins() {
  let (started, entries) = channel();
  let (finished, returns) = channel();
  let store = GatedStore::new(started, finished);
  let (writes, journal) = FactoryGate::plugin(&store, false);
  let (saves, snapshots) = FactoryGate::plugin(&store, true);
  let system = factory_system(PersistenceSetup::new().with_plugin("writes", journal).with_plugin("saves", snapshots));
  let plugins = persistence(&system);
  let journal = plugins.journal_for("writes").expect("starting journal");
  let snapshots = plugins.snapshot_store_for("saves").expect("starting snapshot store");
  writes.wait_for_entry();
  saves.wait_for_entry();
  submit(&journal, 1, false);
  submit(&snapshots, 2, true);
  let term = system.terminate();
  let pause = TestTimeFactor::from_env().dilated(Duration::from_millis(150));
  assert!(term.try_await_result(pause).is_err());
  for (gate, id) in [(saves, 2), (writes, 1)] {
    gate.finish(FactoryResult::Start);
    assert_eq!(arrives(&entries, "request queued before termination"), id);
    assert!(term.try_await_result(pause).is_err(), "storage call {id} still open");
    store.release(id, true);
    assert_eq!(arrives(&returns, "storage return"), id);
  }
  term.await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
}

#[test]
fn failed_or_panicking_factory_does_not_strand_the_hook() {
  let factor = TestTimeFactor::from_env();
  for snapshot in [false, true] {
    for outcome in [FactoryResult::Fail, FactoryResult::Panic] {
      let (started, entries) = channel();
      let (finished, _returns) = channel();
      let store = GatedStore::new(started, finished);
      let (gate, plugin) = FactoryGate::plugin(&store, snapshot);
      let system = factory_system(PersistenceSetup::new().with_plugin("starting", plugin));
      let plugins = persistence(&system);
      let actor = if snapshot { plugins.snapshot_store_for("starting") } else { plugins.journal_for("starting") };
      let actor = actor.expect("plugin handle");
      gate.wait_for_entry();
      submit(&actor, 1, snapshot);
      let term = system.terminate();
      assert!(term.try_await_result(factor.dilated(Duration::from_millis(100))).is_err());
      gate.finish(outcome);
      term.await_result(factor.dilated(Duration::from_secs(5)));
      assert!(actor.is_terminated());
      assert!(entries.try_recv().is_err(), "a failed factory cannot serve queued work");
    }
  }
}

#[test]
fn rejected_spawn_and_custom_plugin_leave_no_drain_obligation() {
  let setup = PersistenceSetup::new()
    .with_plugin("unknown", idle().with_dispatcher("absent-dispatcher"))
    .with_plugin("ordinary", idle());
  let system = on_one_thread(setup);
  let plugins = persistence(&system);
  assert!(plugins.journal_for("unknown").is_err());
  plugins.snapshot_store_for("ordinary").expect("custom actor");
  system.terminate().await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(5)));
}

#[test]
fn shutdown_drains_both_requests_queued_in_a_full_plugin_mailbox() {
  for snapshot in [false, true] {
    let mut world = FullMailbox::new(snapshot);
    world.fill();
    world.begin_shutdown();
    world.start();
    assert_eq!(world.next_entry(), 1);
    assert_eq!(world.next_entry(), 2);
    for id in [2, 1] {
      world.expect_pending();
      assert_eq!(world.complete(id), id);
    }
    assert!(world.terminated(), "lost shutdown marker for snapshot={snapshot}");
    assert!(world.evidence_retained());
  }
}

#[test]
fn a_marker_that_overtakes_queued_requests_does_not_close_admission() {
  for snapshot in [false, true] {
    let mut world = FullMailbox::prioritized(snapshot);
    world.fill();
    world.begin_shutdown();
    world.start();
    assert_eq!(world.next_entry(), 1);
    assert_eq!(world.next_entry(), 2);
    for id in [2, 1] {
      world.expect_pending();
      assert_eq!(world.complete(id), id);
    }
    assert!(world.terminated(), "deferred shutdown marker was lost for snapshot={snapshot}");
  }
}

#[test]
fn a_priority_mailbox_does_not_pin_a_failed_or_panicking_plugin() {
  for snapshot in [false, true] {
    for outcome in [FactoryResult::Fail, FactoryResult::Panic] {
      let mut world = FullMailbox::prioritized(snapshot);
      world.fill();
      world.begin_shutdown();
      world.fail(outcome);
      assert!(world.terminated(), "dead plugin held the termination hook");
    }
  }
}

#[test]
fn a_full_mailbox_does_not_pin_a_failed_or_panicking_plugin() {
  for snapshot in [false, true] {
    for outcome in [FactoryResult::Fail, FactoryResult::Panic] {
      let mut world = FullMailbox::new(snapshot);
      world.fill();
      world.begin_shutdown();
      world.fail(outcome);
      assert!(world.terminated(), "dead plugin held the termination hook");
      assert!(world.evidence_retained());
    }
  }
}

#[test]
fn a_bounded_default_mailbox_loses_no_plugin_completion() {
  let (started, entries) = channel();
  let (finished, returns) = channel();
  let store = GatedStore::new(started, finished);
  let (attempt, completions) = channel();
  // The hook runs on the default dispatcher, and the plugins do not.
  let one_thread = || Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::MIN));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, one_thread(), Throughput::new(5))
    .with_executor("factory-dispatcher", one_thread(), Throughput::new(5));
  let (writes, journal) = FactoryGate::plugin(&store, false);
  let (saves, snapshots) = FactoryGate::plugin(&store, true);
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(one_place_by_default(&attempt))
    .with_setup(PersistenceSetup::new().with_plugin("writes", journal).with_plugin("saves", snapshots));
  let system = ActorSystem::with_setup("Plugins", Arc::new(ChannelBoundary::new()), setup);
  let plugins = persistence(&system);
  submit(&plugins.journal_for("writes").expect("journal"), 1, false);
  submit(&plugins.snapshot_store_for("saves").expect("snapshots"), 3, true);
  writes.finish(FactoryResult::Start);
  saves.finish(FactoryResult::Start);
  let mut open = [arrives(&entries, "a call"), arrives(&entries, "the other call")];
  open.sort_unstable();
  assert_eq!(open, [1, 3]);
  let term = system.terminate();
  let factor = TestTimeFactor::from_env();
  assert!(term.try_await_result(factor.dilated(Duration::from_millis(150))).is_err());
  // Both calls end while the only thread of the hook is busy, so both completions wait for it.
  let (busy, held) = channel();
  let (resume, released) = channel::<()>();
  let limit = factor.dilated(Duration::from_secs(5));
  system
    .dispatcher_execution_context(DEFAULT_DISPATCHER_ID)
    .expect("dispatcher")
    .execute(Box::new(move || {
      busy.send(()).expect("the test waits");
      released.recv_timeout(limit).expect("the test goes on");
    }))
    .expect("the executor takes the task");
  arrives(&held, "the thread is busy");
  for call in [1, 3] {
    store.release(call, true);
    assert_eq!(arrives(&returns, "storage return"), call);
  }
  // The storage returns before its plugin tells the hook, so wait for both messages.
  let taken = [arrives(&completions, "a completion"), arrives(&completions, "the other completion")];
  assert_eq!(taken, [true, true], "the mailbox of the hook has a place for both");
  resume.send(()).expect("the thread waits");
  term.await_result(limit);
}
