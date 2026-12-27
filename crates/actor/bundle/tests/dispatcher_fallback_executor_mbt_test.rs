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

//! #1753, #1754, #88: replays `crates/actor/kernel/specs/interface/dispatcher_fallback_executor_contract.qnt`
//! traces on a real [`ActorSystem`] with a tracking [`DispatcherExecutorFactory`],
//! observing lazy fallback pool allocation, slot reuse, thread names, own
//! parallelism and throughput precedence over defaults, and rejection of
//! unconfigured deployment `pool-dispatcher` ids. The executor of the default dispatcher
//! comes from the setup or from the boundary.

use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{
  condvar::CondvarSignalFactory,
  thread_pool::{scaled_pool_size, ThreadPoolExecutorFactory},
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::{
  executor::ExecutorSettings, supervision::FailureCatcher, thread::ThreadSpawner, DispatcherExecutor,
  DispatcherExecutorFactory, WakeSignal,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

const SYSTEM_NAME: &str = "FallbackMbt";
const BALANCING_DISPATCHER: &str = "myapp.balancing-dispatcher";
const POOL_DISPATCHER: &str = "pekko.actor.deployment./pool1.pool-dispatcher";
const PLAIN_DISPATCHER: &str = "myapp.plain-dispatcher";
const UNCONFIGURED_POOL_DISPATCHER: &str = "pekko.actor.deployment./echo1.pool-dispatcher";
const WAIT: Duration = Duration::from_secs(5);

#[derive(Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  balancing_slot: i64,
  pool_disp_slot: i64,
  plain_slot: i64,
  next_slot: i64,
  last_lookup_ok: bool,
  last_pool_slot: i64,
  last_parallelism: i64,
  last_throughput: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  balancing_inherits_default_executor_test: Vec<State>,
  pool_dispatcher_resolves_and_inherits_test: Vec<State>,
  plain_config_inherits_defaults_test: Vec<State>,
}

struct CreatedPool {
  name: String,
  threads: usize,
}

struct TrackingFactory {
  inner: ThreadPoolExecutorFactory,
  created: Arc<Mutex<Vec<CreatedPool>>>,
}

impl DispatcherExecutorFactory for TrackingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.lock().unwrap().push(CreatedPool { name: name.to_string(), threads: self.inner.threads().get() });
    self.inner.create(name)
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    let threads = settings.resolve_parallelism(scaled_pool_size).unwrap_or(self.inner.threads()).get();
    self.created.lock().unwrap().push(CreatedPool { name: name.to_string(), threads });
    self.inner.create_with_settings(name, settings)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.lock().unwrap().push(CreatedPool { name: name.to_string(), threads: 1 });
    self.inner.create_pinned(name)
  }
}

struct ThreadNameEcho {
  names: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for ThreadNameEcho {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let name = thread::current().name().unwrap_or("").to_string();
    self.names.lock().unwrap().send(name).unwrap();
    Ok(())
  }
}

/// Who supplies the executor of the default dispatcher.
#[derive(Clone, Copy, Debug)]
enum DefaultExecutor {
  /// The setup of the application registers it.
  Registered,
  /// The boundary runs the default dispatcher, and the setup registers nothing (#2298).
  Boundary,
}

const HOSTS: [DefaultExecutor; 2] = [DefaultExecutor::Registered, DefaultExecutor::Boundary];

/// A [`ChannelBoundary`] that runs the default dispatcher on executors of `factory`.
struct RunsDefaultDispatcher {
  channel: ChannelBoundary,
  factory: Arc<TrackingFactory>,
}

impl ShardBoundary for RunsDefaultDispatcher {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.channel.failure_catcher()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    self.channel.thread_spawner()
  }

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    let factory: Arc<dyn DispatcherExecutorFactory> = Arc::clone(&self.factory) as _;
    Some(factory)
  }

  fn runs_default_dispatcher(&self) -> bool {
    true
  }

  fn internal_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    self.channel.internal_dispatcher_executor_factory()
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.channel.monotonic_time()
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.channel.wake_signal()
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}

fn make_system(host: DefaultExecutor) -> (ActorSystem, Arc<Mutex<Vec<CreatedPool>>>) {
  let created = Arc::new(Mutex::new(Vec::new()));
  let factory = Arc::new(TrackingFactory {
    inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")),
    created: Arc::clone(&created),
  });
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: BALANCING_DISPATCHER.into(), kind: DispatcherKind::Balancing }])
      .with_executor_settings(
        BALANCING_DISPATCHER,
        ExecutorSettings::empty().with_parallelism_min(4).with_parallelism_max(4).with_throughput(17),
      );
  let channel = ChannelBoundary::new();
  let (dispatchers, boundary): (_, Arc<dyn ShardBoundary>) = match host {
    | DefaultExecutor::Registered => {
      (dispatchers.with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5)), Arc::new(channel))
    },
    | DefaultExecutor::Boundary => (dispatchers, Arc::new(RunsDefaultDispatcher { channel, factory })),
  };
  let mut dispatch_settings = DispatchSettings::new();
  dispatch_settings.define_dispatcher(PLAIN_DISPATCHER, MailboxDefinition::default());
  let deployer = Deployer::from_sections([
    (
      "/pool1".to_string(),
      DeploymentSection {
        router: RouterSelection::RandomPool.into(),
        nr_of_instances: NumberOfInstances::Value(2).into(),
        pool_dispatcher: ExecutorSettings::empty()
          .with_parallelism_min(3)
          .with_parallelism_max(3)
          .with_throughput(11)
          .into(),
        ..DeploymentSection::empty()
      },
    ),
    ("/echo1".to_string(), DeploymentSection::default()),
  ])
  .expect("the deployments are valid");
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatch_settings)
    .with_setup(dispatchers)
    .with_setup(deployer);
  let system = ActorSystem::with_setup(SYSTEM_NAME, boundary, setup);
  (system, created)
}

fn slot_of(created: &[CreatedPool], dispatcher_id: &str) -> i64 {
  let target = format!("{SYSTEM_NAME}-{dispatcher_id}");
  created
    .iter()
    .position(|entry| entry.name == target)
    .map_or(0, |index| i64::try_from(index + 1).expect("small index"))
}

fn threads_of(created: &[CreatedPool], dispatcher_id: &str) -> i64 {
  let target = format!("{SYSTEM_NAME}-{dispatcher_id}");
  created
    .iter()
    .find(|entry| entry.name == target)
    .map_or(0, |entry| i64::try_from(entry.threads).expect("small thread count"))
}

/// The thread names that every actor of one system answers with.
///
/// The actors of a balancing dispatcher share one queue, so an actor spawned
/// earlier may take the message sent to a later one
/// (`BalancingDispatcher.scala:73, 106-124`). Its answer has to arrive too.
struct ThreadNames {
  sender: Arc<Mutex<mpsc::Sender<String>>>,
  receiver: mpsc::Receiver<String>,
}

impl ThreadNames {
  fn new() -> Self {
    let (sender, receiver) = mpsc::channel();
    Self { sender: Arc::new(Mutex::new(sender)), receiver }
  }
}

fn spawn_and_check_thread(system: &mut ActorSystem, names: &ThreadNames, dispatcher_id: &str) -> bool {
  let sender = Arc::clone(&names.sender);
  let props = Props::new(move || ThreadNameEcho { names: Arc::clone(&sender) }).with_dispatcher(dispatcher_id);
  let Ok(actor) = system.try_actor_of(props, None) else {
    return false;
  };
  actor.tell("ping", system.dead_letters());
  let name =
    names.receiver.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("actor ran on inherited pool");
  let expected_prefix = format!("{SYSTEM_NAME}-{dispatcher_id}-");
  let number =
    name.strip_prefix(&expected_prefix).unwrap_or_else(|| panic!("expected prefix {expected_prefix:?}, got {name:?}"));
  assert!(
    !number.is_empty() && !number.starts_with('0') && number.chars().all(|c| c.is_ascii_digit()),
    "expected positive thread number after {expected_prefix:?}, got {name:?}"
  );
  true
}

fn difference(host: DefaultExecutor, states: &[State]) -> Option<String> {
  let (mut system, created) = make_system(host);
  let names = ThreadNames::new();
  let mut last_lookup_ok = true;
  let mut last_pool_slot = 0;
  let mut last_parallelism = 0;
  let mut last_throughput = 0;
  for state in states {
    match state.action.as_str() {
      | "init" => {},
      | "spawnBalancing" => {
        last_lookup_ok = spawn_and_check_thread(&mut system, &names, BALANCING_DISPATCHER);
        last_throughput =
          system.lookup_dispatcher(BALANCING_DISPATCHER).map_or(0, |d| i64::from(d.throughput().messages()));
        let guard = created.lock().unwrap();
        last_pool_slot = slot_of(&guard, BALANCING_DISPATCHER);
        last_parallelism = threads_of(&guard, BALANCING_DISPATCHER);
      },
      | "spawnPoolDispatcher" => {
        last_lookup_ok = spawn_and_check_thread(&mut system, &names, POOL_DISPATCHER);
        last_throughput = system.lookup_dispatcher(POOL_DISPATCHER).map_or(0, |d| i64::from(d.throughput().messages()));
        let guard = created.lock().unwrap();
        last_pool_slot = slot_of(&guard, POOL_DISPATCHER);
        last_parallelism = threads_of(&guard, POOL_DISPATCHER);
      },
      | "spawnPlainConfig" => {
        last_lookup_ok = spawn_and_check_thread(&mut system, &names, PLAIN_DISPATCHER);
        last_throughput =
          system.lookup_dispatcher(PLAIN_DISPATCHER).map_or(0, |d| i64::from(d.throughput().messages()));
        let guard = created.lock().unwrap();
        last_pool_slot = slot_of(&guard, PLAIN_DISPATCHER);
        last_parallelism = threads_of(&guard, PLAIN_DISPATCHER);
      },
      | "lookupUnconfiguredPoolDispatcher" => {
        last_lookup_ok = system.lookup_dispatcher(UNCONFIGURED_POOL_DISPATCHER).is_ok();
        last_pool_slot = 0;
        last_parallelism = 0;
        last_throughput = 0;
      },
      | other => panic!("the replay has no action {other}"),
    }
    let guard = created.lock().unwrap();
    let seen = State {
      action: state.action.clone(),
      balancing_slot: slot_of(&guard, BALANCING_DISPATCHER),
      pool_disp_slot: slot_of(&guard, POOL_DISPATCHER),
      plain_slot: slot_of(&guard, PLAIN_DISPATCHER),
      next_slot: i64::try_from(guard.len() + 1).expect("small count"),
      last_lookup_ok,
      last_pool_slot,
      last_parallelism,
      last_throughput,
    };
    drop(guard);
    if &seen != state {
      return Some(format!("after {}: the trace has {state:?}, the system {seen:?}", state.action));
    }
  }
  None
}

fn decode(fixture: &str) -> Traces {
  itf::from_str::<Traces>(fixture).expect("decode the dispatcher fallback executor traces")
}

#[test]
fn dispatcher_fallback_executor_replays_the_selected_runs() {
  let traces = decode(include_str!("dispatcher_fallback_executor_traces.json"));
  for host in HOSTS {
    if let Some(diff) = difference(host, &traces.balancing_inherits_default_executor_test) {
      panic!("balancingInheritsDefaultExecutorTest on {host:?}: {diff}");
    }
    if let Some(diff) = difference(host, &traces.pool_dispatcher_resolves_and_inherits_test) {
      panic!("poolDispatcherResolvesAndInheritsTest on {host:?}: {diff}");
    }
    if let Some(diff) = difference(host, &traces.plain_config_inherits_defaults_test) {
      panic!("plainConfigInheritsDefaultsTest on {host:?}: {diff}");
    }
  }
}

#[test]
fn dispatcher_fallback_executor_rejects_no_fallback_for_balancing() {
  let traces = decode(include_str!("dispatcher_fallback_executor_no_fallback_for_balancing_traces.json"));
  for host in HOSTS {
    let diff = difference(host, &traces.balancing_inherits_default_executor_test);
    assert!(diff.as_deref().is_some_and(|text| text.starts_with("after spawnBalancing")), "{host:?}: {diff:?}");
  }
}

#[test]
fn dispatcher_fallback_executor_rejects_pool_dispatcher_not_configured() {
  let traces = decode(include_str!("dispatcher_fallback_executor_pool_dispatcher_not_configured_traces.json"));
  for host in HOSTS {
    let diff = difference(host, &traces.pool_dispatcher_resolves_and_inherits_test);
    assert!(diff.as_deref().is_some_and(|text| text.starts_with("after spawnPoolDispatcher")), "{host:?}: {diff:?}");
  }
}

#[test]
fn dispatcher_fallback_executor_rejects_ignores_own_executor_settings() {
  let traces = decode(include_str!("dispatcher_fallback_executor_ignores_own_executor_settings_traces.json"));
  for host in HOSTS {
    let diff = difference(host, &traces.pool_dispatcher_resolves_and_inherits_test);
    assert!(diff.as_deref().is_some_and(|text| text.starts_with("after spawnPoolDispatcher")), "{host:?}: {diff:?}");
  }
}
