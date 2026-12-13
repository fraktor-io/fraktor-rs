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

//! #1753, #1754: replays `crates/fraktor-actor/specs/dispatcher_fallback_executor.qnt`
//! traces on a real [`ActorSystem`] with a tracking [`DispatcherExecutorFactory`],
//! observing lazy fallback pool allocation, slot reuse, thread names, and
//! rejection of unconfigured deployment `pool-dispatcher` ids.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{CondvarSignalFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory};
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
const SYSTEM_NAME: &str = "FallbackMbt";
const BALANCING_DISPATCHER: &str = "myapp.balancing-dispatcher";
const POOL_DISPATCHER: &str = "pekko.actor.deployment./pool1.pool-dispatcher";
const UNCONFIGURED_POOL_DISPATCHER: &str = "pekko.actor.deployment./echo1.pool-dispatcher";
const WAIT: Duration = Duration::from_secs(5);

#[derive(Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  balancing_slot: i64,
  pool_disp_slot: i64,
  next_slot: i64,
  last_lookup_ok: bool,
  last_pool_slot: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  balancing_inherits_default_executor_test: Vec<State>,
  pool_dispatcher_resolves_and_inherits_test: Vec<State>,
}

struct TrackingFactory {
  inner: ThreadPoolExecutorFactory,
  created: Arc<Mutex<Vec<String>>>,
}

impl DispatcherExecutorFactory for TrackingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.lock().unwrap().push(name.to_string());
    self.inner.create(name)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created.lock().unwrap().push(name.to_string());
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

fn make_system() -> (ActorSystem, Arc<Mutex<Vec<String>>>) {
  let created = Arc::new(Mutex::new(Vec::new()));
  let factory = Arc::new(TrackingFactory {
    inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread")),
    created: Arc::clone(&created),
  });
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: BALANCING_DISPATCHER.into(), kind: DispatcherKind::Balancing }])
      .with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let deployer = Deployer::from_sections([
    (
      "/pool1".to_string(),
      DeploymentSection {
        router: RouterSelection::RandomPool.into(),
        nr_of_instances: NumberOfInstances::Value(2).into(),
        pool_dispatcher_given: true,
        ..DeploymentSection::empty()
      },
    ),
    ("/echo1".to_string(), DeploymentSection::default()),
  ])
  .expect("the deployments are valid");
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(deployer);
  let system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
  (system, created)
}

fn slot_of(created: &[String], dispatcher_id: &str) -> i64 {
  let target = format!("{SYSTEM_NAME}-{dispatcher_id}");
  created.iter().position(|name| name == &target).map_or(0, |index| i64::try_from(index + 1).expect("small index"))
}

fn spawn_and_check_thread(system: &mut ActorSystem, dispatcher_id: &str) -> bool {
  let (tx, rx) = mpsc::channel();
  let props =
    Props::new(move || ThreadNameEcho { names: Arc::new(Mutex::new(tx.clone())) }).with_dispatcher(dispatcher_id);
  let Ok(actor) = system.try_actor_of(props, None) else {
    return false;
  };
  actor.tell("ping", system.dead_letters());
  let name = rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("actor ran on inherited pool");
  let expected_prefix = format!("{SYSTEM_NAME}-{dispatcher_id}-");
  let number =
    name.strip_prefix(&expected_prefix).unwrap_or_else(|| panic!("expected prefix {expected_prefix:?}, got {name:?}"));
  assert!(
    !number.is_empty() && !number.starts_with('0') && number.chars().all(|c| c.is_ascii_digit()),
    "expected positive thread number after {expected_prefix:?}, got {name:?}"
  );
  true
}

fn difference(states: &[State]) -> Option<String> {
  let (mut system, created) = make_system();
  let mut last_lookup_ok = true;
  let mut last_pool_slot = 0;
  for state in states {
    match state.action.as_str() {
      | "init" => {},
      | "spawnBalancing" => {
        last_lookup_ok = spawn_and_check_thread(&mut system, BALANCING_DISPATCHER);
        let guard = created.lock().unwrap();
        last_pool_slot = slot_of(&guard, BALANCING_DISPATCHER);
      },
      | "spawnPoolDispatcher" => {
        last_lookup_ok = spawn_and_check_thread(&mut system, POOL_DISPATCHER);
        let guard = created.lock().unwrap();
        last_pool_slot = slot_of(&guard, POOL_DISPATCHER);
      },
      | "lookupUnconfiguredPoolDispatcher" => {
        last_lookup_ok = system.lookup_dispatcher(UNCONFIGURED_POOL_DISPATCHER).is_ok();
        last_pool_slot = 0;
      },
      | other => panic!("the replay has no action {other}"),
    }
    let guard = created.lock().unwrap();
    let seen = State {
      action: state.action.clone(),
      balancing_slot: slot_of(&guard, BALANCING_DISPATCHER),
      pool_disp_slot: slot_of(&guard, POOL_DISPATCHER),
      next_slot: i64::try_from(guard.len() + 1).expect("small count"),
      last_lookup_ok,
      last_pool_slot,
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
  if let Some(diff) = difference(&traces.balancing_inherits_default_executor_test) {
    panic!("balancingInheritsDefaultExecutorTest: {diff}");
  }
  if let Some(diff) = difference(&traces.pool_dispatcher_resolves_and_inherits_test) {
    panic!("poolDispatcherResolvesAndInheritsTest: {diff}");
  }
}

#[test]
fn dispatcher_fallback_executor_rejects_no_fallback_for_balancing() {
  let traces = decode(include_str!("dispatcher_fallback_executor_no_fallback_for_balancing_traces.json"));
  let diff = difference(&traces.balancing_inherits_default_executor_test);
  assert!(diff.as_deref().is_some_and(|text| text.starts_with("after spawnBalancing")), "{diff:?}");
}

#[test]
fn dispatcher_fallback_executor_rejects_pool_dispatcher_not_configured() {
  let traces = decode(include_str!("dispatcher_fallback_executor_pool_dispatcher_not_configured_traces.json"));
  let diff = difference(&traces.pool_dispatcher_resolves_and_inherits_test);
  assert!(diff.as_deref().is_some_and(|text| text.starts_with("after spawnPoolDispatcher")), "{diff:?}");
}
