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

//! A dispatcher the system looks up by its id, used as an execution context
//! (#1750): `AbstractDispatcher.scala:142, 208-218` for a thread pool
//! dispatcher, `CallingThreadDispatcher.scala:248` for the calling-thread
//! dispatcher, and the interceptor a dispatcher without a thread pool cannot
//! take.

use std::{
  num::NonZeroUsize,
  sync::{mpsc, Arc},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{CondvarSignalFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, dispatch_settings::DispatchSettings, setup::ActorSystemSetup,
    supervision::ActorError, Actor, ActorContext, Props,
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, MessageDispatcherInterceptor, Throughput,
    DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

const POOLED: &str = "pooled-dispatcher";
const CALLING_THREAD: &str = "calling-thread-dispatcher";
const PINNED: &str = "pinned-dispatcher";

fn dispatchers() -> Dispatchers {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  Dispatchers::new(vec![DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread }])
    .with_executor(DEFAULT_DISPATCHER_ID, pool.clone(), Throughput::new(5))
    .with_executor(POOLED, pool.clone(), Throughput::new(5))
    .with_pinned(PINNED, pool)
}

fn system_with(name: &str, dispatchers: Dispatchers) -> Result<ActorSystem, String> {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::try_with_setup(name, Arc::new(ChannelBoundary::new()), setup).map_err(|error| error.to_string())
}

/// The error a system with `dispatchers` refuses to start with.
fn refusal(name: &str, dispatchers: Dispatchers) -> String {
  match system_with(name, dispatchers) {
    | Ok(_) => panic!("the system started"),
    | Err(error) => error,
  }
}

/// The name of the thread a task handed to the execution context of `id` runs on.
fn thread_of_a_task(system: &ActorSystem, id: &str) -> String {
  let context = system.dispatcher_execution_context(id).expect("an execution context");
  let (ran, on) = mpsc::channel();
  context.execute(Box::new(move || {
    ran.send(thread::current().name().unwrap_or_default().to_string()).expect("the test waits");
  }));
  on.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(3))).expect("the task ran")
}

#[test]
fn a_thread_pool_dispatcher_runs_its_tasks_on_its_own_threads() {
  let system = system_with("NamedContext", dispatchers()).expect("the system starts");
  let name = thread_of_a_task(&system, POOLED);
  assert!(name.starts_with("NamedContext-pooled-dispatcher"), "ran on {name}");
}

#[test]
fn the_calling_thread_dispatcher_runs_its_tasks_on_the_thread_that_hands_them_over() {
  let system = system_with("CallingContext", dispatchers()).expect("the system starts");
  let caller = thread::current().name().unwrap_or_default().to_string();
  assert_eq!(thread_of_a_task(&system, CALLING_THREAD), caller);
}

#[test]
fn a_pinned_dispatcher_has_no_execution_context_yet() {
  let system = system_with("PinnedContext", dispatchers()).expect("the system starts");
  let error = match system.dispatcher_execution_context(PINNED) {
    | Ok(_) => panic!("a pinned dispatcher gave an execution context"),
    | Err(error) => error.to_string(),
  };
  assert!(error.contains("#2685"), "{error}");
}

#[test]
fn an_unknown_dispatcher_has_no_execution_context() {
  let system = system_with("UnknownContext", dispatchers()).expect("the system starts");
  assert!(system.dispatcher_execution_context("no-such-dispatcher").is_err());
}

struct Silent;

impl MessageDispatcherInterceptor for Silent {
  fn register(&self, _actor: &ActorRef) {}
}

#[test]
fn a_system_refuses_an_interceptor_of_a_pinned_dispatcher() {
  let error = refusal("PinnedInterceptor", dispatchers().with_interceptor(PINNED, Arc::new(Silent)));
  assert!(error.contains(PINNED), "{error}");
}

#[test]
fn a_system_refuses_an_interceptor_of_a_dispatcher_without_an_executor() {
  let error = refusal("MissingInterceptor", dispatchers().with_interceptor("no-such-dispatcher", Arc::new(Silent)));
  assert!(error.contains("no-such-dispatcher"), "{error}");
}

#[test]
fn calling_thread_precedes_default_dispatcher_and_registered_executor() {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let default_calling = Dispatchers::new(vec![DispatcherConfig {
    id: DEFAULT_DISPATCHER_ID.to_string(),
    kind: DispatcherKind::CallingThread,
  }]);
  let system = system_with("DefaultCalling", default_calling).expect("the system starts");
  let caller = thread::current().name().unwrap_or_default().to_string();
  assert_eq!(thread_of_a_task(&system, DEFAULT_DISPATCHER_ID), caller);

  let calling_with_slot =
    Dispatchers::new(vec![DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread }])
      .with_executor(DEFAULT_DISPATCHER_ID, pool.clone(), Throughput::new(5))
      .with_executor(CALLING_THREAD, pool, Throughput::new(5));
  let system = system_with("CallingWithSlot", calling_with_slot).expect("the system starts");
  assert_eq!(thread_of_a_task(&system, CALLING_THREAD), caller);
}

#[test]
fn builtin_dispatchers_resolve_through_dedicated_boundary_factories() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::with_defaults());
  let system =
    ActorSystem::try_with_setup("BuiltinContext", Arc::new(ChannelBoundary::new()), setup).expect("the system starts");
  let internal = thread_of_a_task(&system, INTERNAL_DISPATCHER_ID);
  assert!(internal.starts_with("BuiltinContext-pekko.actor.internal-dispatcher"), "ran on {internal}");
  let blocking = thread_of_a_task(&system, DEFAULT_BLOCKING_IO_DISPATCHER_ID);
  assert!(blocking.starts_with("BuiltinContext-pekko.actor.default-blocking-io-dispatcher"), "ran on {blocking}");
}

#[derive(Deserialize, PartialEq, Debug, Clone)]
#[serde(rename_all = "camelCase")]
struct NamedContextState {
  action: String,
  last_id: String,
  last_target: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NamedContextTraces {
  builtin_before_spawn_test: Vec<NamedContextState>,
  builtin_after_spawn_test: Vec<NamedContextState>,
  calling_thread_precedence_test: Vec<NamedContextState>,
  alias_and_unknown_test: Vec<NamedContextState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SkipBuiltinFactoryTrace {
  skip_builtin_factory_test: Vec<NamedContextState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SlotBeforeCallingThreadTrace {
  slot_before_calling_thread_test: Vec<NamedContextState>,
}

struct NoopActor;

impl Actor for NoopActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn classify_context_result(system: &ActorSystem, id: &str, caller: &str) -> &'static str {
  match system.dispatcher_execution_context(id) {
    | Ok(context) => {
      let (tx, rx) = mpsc::channel();
      context.execute(Box::new(move || {
        tx.send(thread::current().name().unwrap_or_default().to_string()).expect("wait");
      }));
      let name = rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(3))).expect("ran");
      if name == caller {
        "calling_thread"
      } else if name.contains(INTERNAL_DISPATCHER_ID) || name.contains(DEFAULT_BLOCKING_IO_DISPATCHER_ID) {
        "builtin_slot"
      } else if name.contains(POOLED) {
        "pool_slot"
      } else {
        "default_context"
      }
    },
    | Err(err) => {
      let msg = err.to_string();
      if msg.contains("#2685") {
        "pinned_unsupported"
      } else if msg.contains("has no executor") {
        "no_executor"
      } else {
        "not_configured"
      }
    },
  }
}

fn replay_named_context(states: &[NamedContextState]) -> Option<(NamedContextState, NamedContextState)> {
  const CALLING_WITH_SLOT: &str = "calling-with-slot";
  const ALIAS_TO_POOLED: &str = "alias-to-pooled";
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::new(vec![
    DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread },
    DispatcherConfig { id: CALLING_WITH_SLOT.to_string(), kind: DispatcherKind::CallingThread },
  ])
  .with_executor(POOLED, pool.clone(), Throughput::new(5))
  .with_executor(CALLING_WITH_SLOT, pool.clone(), Throughput::new(5))
  .with_pinned(PINNED, pool);
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher(ALIAS_TO_POOLED, POOLED);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(settings);
  let mut system = ActorSystem::try_with_setup("NamedMbt", Arc::new(ChannelBoundary::new()), setup).expect("starts");

  let default_calling_setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::new(vec![DispatcherConfig {
      id: DEFAULT_DISPATCHER_ID.to_string(),
      kind: DispatcherKind::CallingThread,
    }]));
  let default_calling_system =
    ActorSystem::try_with_setup("NamedMbtCalling", Arc::new(ChannelBoundary::new()), default_calling_setup)
      .expect("starts");

  let caller = thread::current().name().unwrap_or_default().to_string();
  let mut last_id = String::new();
  let mut last_target = String::new();

  for state in states {
    match state.action.as_str() {
      | "init" | "initSkipBuiltinFactory" | "initSlotBeforeCallingThread" => {},
      | "spawnOnBuiltin" => {
        let _a = system.actor_of(Props::new(|| NoopActor).with_dispatcher(INTERNAL_DISPATCHER_ID));
      },
      | "queryDefault" => {
        last_id = "default".to_string();
        last_target = classify_context_result(&system, DEFAULT_DISPATCHER_ID, &caller).to_string();
      },
      | "queryPooled" => {
        last_id = "pooled".to_string();
        last_target = classify_context_result(&system, POOLED, &caller).to_string();
      },
      | "queryAliasToPooled" => {
        last_id = "alias_to_pooled".to_string();
        last_target = classify_context_result(&system, ALIAS_TO_POOLED, &caller).to_string();
      },
      | "queryCalling" => {
        last_id = "calling".to_string();
        last_target = classify_context_result(&system, CALLING_THREAD, &caller).to_string();
      },
      | "queryCallingWithSlot" => {
        last_id = "calling_with_slot".to_string();
        last_target = classify_context_result(&system, CALLING_WITH_SLOT, &caller).to_string();
      },
      | "queryDefaultCalling" => {
        last_id = "default_calling".to_string();
        last_target = classify_context_result(&default_calling_system, DEFAULT_DISPATCHER_ID, &caller).to_string();
      },
      | "queryInternal" => {
        last_id = "internal".to_string();
        last_target = classify_context_result(&system, INTERNAL_DISPATCHER_ID, &caller).to_string();
      },
      | "queryBlockingIo" => {
        last_id = "blocking_io".to_string();
        last_target = classify_context_result(&system, DEFAULT_BLOCKING_IO_DISPATCHER_ID, &caller).to_string();
      },
      | "queryPinned" => {
        last_id = "pinned".to_string();
        last_target = classify_context_result(&system, PINNED, &caller).to_string();
      },
      | "queryUnknown" => {
        last_id = "unknown".to_string();
        last_target = classify_context_result(&system, "no-such-dispatcher", &caller).to_string();
      },
      | other => panic!("unexpected action {other}"),
    }
    let seen =
      NamedContextState { action: state.action.clone(), last_id: last_id.clone(), last_target: last_target.clone() };
    if &seen != state {
      return Some((state.clone(), seen));
    }
  }
  None
}

#[test]
fn named_execution_context_replays_on_real_system() {
  let traces = itf::from_str::<NamedContextTraces>(include_str!("named_execution_context_traces.json"))
    .expect("decode named execution context traces");
  for (name, states) in [
    ("builtinBeforeSpawnTest", traces.builtin_before_spawn_test),
    ("builtinAfterSpawnTest", traces.builtin_after_spawn_test),
    ("callingThreadPrecedenceTest", traces.calling_thread_precedence_test),
    ("aliasAndUnknownTest", traces.alias_and_unknown_test),
  ] {
    if let Some((expected, seen)) = replay_named_context(&states) {
      panic!("{name}: expected {expected:?}, seen {seen:?}");
    }
  }
}

#[test]
fn named_execution_context_replay_rejects_broken_modes() {
  let skip_builtin =
    itf::from_str::<SkipBuiltinFactoryTrace>(include_str!("named_execution_context_skip_builtin_factory_traces.json"))
      .expect("decode skipBuiltinFactory traces");
  let (expected, seen) = replay_named_context(&skip_builtin.skip_builtin_factory_test).expect("must diverge");
  assert_eq!(expected.action, "queryInternal");
  assert_eq!((expected.last_target.as_str(), seen.last_target.as_str()), ("no_executor", "builtin_slot"));

  let slot_before_calling = itf::from_str::<SlotBeforeCallingThreadTrace>(include_str!(
    "named_execution_context_slot_before_calling_thread_traces.json"
  ))
  .expect("decode slotBeforeCallingThread traces");
  let (expected, seen) =
    replay_named_context(&slot_before_calling.slot_before_calling_thread_test).expect("must diverge");
  assert_eq!(expected.action, "queryCallingWithSlot");
  assert_eq!((expected.last_target.as_str(), seen.last_target.as_str()), ("pool_slot", "calling_thread"));
}
