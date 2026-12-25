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

//! Integration tests for Pekko v2.0.0 built-in dispatchers
//! (`pekko.actor.internal-dispatcher`, `pekko.actor.default-blocking-io-dispatcher`)
//! and parent dispatcher inheritance (`..`, `Deploy.DispatcherSameAsParent`) (#1511).

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  CoordinatedShutdownConfig, CoordinatedShutdownSettings,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::deploy::{Deployer, DeploymentSection, DISPATCHER_SAME_AS_PARENT};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationException;
use fraktor_actor_kernel::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID,
  INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::ThreadSpawner;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable, WakeSignal};

use std::thread;
const SYSTEM_NAME: &str = "BuiltinDispatcherSpec";
const CUSTOM_DISPATCHER: &str = "myapp.custom-dispatcher";
const TIMEOUT: Duration = Duration::from_secs(10);

struct ProbeThread(Arc<Mutex<mpsc::Sender<String>>>);

struct SpawnChild {
  props: Props,
  name: &'static str,
  reply: Arc<Mutex<mpsc::Sender<Result<ActorRef, ActorCreationError>>>>,
}

struct TestNode;

impl Actor for TestNode {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ProbeThread(tx)) = message.downcast_ref::<ProbeThread>() {
      let name = thread::current().name().unwrap_or("").to_string();
      tx.lock().unwrap().send(name).unwrap();
    } else if let Some(cmd) = message.downcast_ref::<SpawnChild>() {
      let res = context.actor_of(cmd.props.clone(), cmd.name);
      cmd.reply.lock().unwrap().send(res).unwrap();
    }
    Ok(())
  }
}

fn pooled_setup(sections: Vec<(String, DeploymentSection)>) -> ActorSystemSetup {
  let pool = || Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, pool(), Throughput::new(5))
    .with_executor(CUSTOM_DISPATCHER, pool(), Throughput::new(5));
  let deployer = Deployer::from_sections(sections).expect("valid deployer");
  ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(deployer)
}

fn thread_name_of(system: &ActorSystem, actor: &ActorRef) -> String {
  let (tx, rx) = mpsc::channel();
  actor.tell(ProbeThread(Arc::new(Mutex::new(tx))), system.dead_letters());
  rx.recv_timeout(TestTimeFactor::from_env().dilated(TIMEOUT)).expect("actor replied with thread name")
}

fn spawn_under(
  system: &ActorSystem,
  parent: &ActorRef,
  props: Props,
  name: &'static str,
) -> Result<ActorRef, ActorCreationError> {
  let (tx, rx) = mpsc::channel();
  parent.tell(SpawnChild { props, name, reply: Arc::new(Mutex::new(tx)) }, system.dead_letters());
  rx.recv_timeout(TestTimeFactor::from_env().dilated(TIMEOUT)).expect("parent replied to spawn")
}

#[test]
fn builtin_internal_and_blocking_io_dispatchers_work_without_configuration() {
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), pooled_setup(Vec::new()));

  let internal = system.lookup_dispatcher(INTERNAL_DISPATCHER_ID).expect("internal-dispatcher is built-in");
  assert_eq!(internal.id(), INTERNAL_DISPATCHER_ID);
  assert_eq!(internal.throughput(), Throughput::new(5));
  assert_eq!(system.internal_dispatcher(), internal);

  let blocking =
    system.lookup_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID).expect("default-blocking-io-dispatcher is built-in");
  assert_eq!(blocking.id(), DEFAULT_BLOCKING_IO_DISPATCHER_ID);
  assert_eq!(blocking.throughput(), Throughput::new(1));

  let internal_actor = system.actor_of(Props::new(|| TestNode).with_dispatcher(INTERNAL_DISPATCHER_ID));
  let internal_thread = thread_name_of(&system, &internal_actor);
  assert!(
    internal_thread.starts_with(&format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-")),
    "unexpected thread name: {internal_thread:?}"
  );

  let blocking_actor = system.actor_of(Props::new(|| TestNode).with_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID));
  let blocking_thread = thread_name_of(&system, &blocking_actor);
  assert!(
    blocking_thread.starts_with(&format!("{SYSTEM_NAME}-{DEFAULT_BLOCKING_IO_DISPATCHER_ID}-")),
    "unexpected thread name: {blocking_thread:?}"
  );
}

#[test]
fn internal_dispatcher_can_be_aliased_to_default_dispatcher() {
  let mut dispatch_settings = DispatchSettings::new();
  dispatch_settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty().with_setup(dispatch_settings);
  let system = ActorSystem::with_setup("InternalAliasSpec", Arc::new(ChannelBoundary::new()), setup);
  assert_eq!(system.internal_dispatcher().id(), DEFAULT_DISPATCHER_ID);
}

#[test]
fn dispatcher_same_as_parent_inherits_transitively_across_generations() {
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), pooled_setup(Vec::new()));
  let parent = system.actor_of(Props::new(|| TestNode).with_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID));
  let child =
    spawn_under(&system, &parent, Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT), "child")
      .expect("child inherits parent dispatcher");
  let grandchild =
    spawn_under(&system, &child, Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT), "grandchild")
      .expect("grandchild inherits child dispatcher");

  let expected_prefix = format!("{SYSTEM_NAME}-{DEFAULT_BLOCKING_IO_DISPATCHER_ID}-");
  let child_thread = thread_name_of(&system, &child);
  let grandchild_thread = thread_name_of(&system, &grandchild);
  assert!(child_thread.starts_with(&expected_prefix), "{child_thread:?}");
  assert!(grandchild_thread.starts_with(&expected_prefix), "{grandchild_thread:?}");
}

#[test]
fn deployment_same_as_parent_overrides_props_and_empty_deploy_rejects_unexpanded_props() {
  let sections = vec![
    (
      "/parent/inherit-from-deploy".to_string(),
      DeploymentSection { dispatcher: DISPATCHER_SAME_AS_PARENT.to_string().into(), ..DeploymentSection::empty() },
    ),
    (
      "/parent/empty-deploy".to_string(),
      DeploymentSection { dispatcher: String::new().into(), ..DeploymentSection::empty() },
    ),
  ];
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), pooled_setup(sections));
  let parent = system
    .try_actor_of(Props::new(|| TestNode).with_dispatcher(INTERNAL_DISPATCHER_ID), Some("parent"))
    .expect("parent spawned");

  let inherited =
    spawn_under(&system, &parent, Props::new(|| TestNode).with_dispatcher(CUSTOM_DISPATCHER), "inherit-from-deploy")
      .expect("deploy '..' overrides props");
  let inherited_thread = thread_name_of(&system, &inherited);
  assert!(inherited_thread.starts_with(&format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-")), "{inherited_thread:?}");

  let refused =
    spawn_under(&system, &parent, Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT), "empty-deploy")
      .expect_err("deploy without dispatcher leaves props '..' unexpanded");
  assert!(refused.is::<ConfigurationException>(), "expected ConfigurationException, got {refused:?}");
}

#[test]
fn user_guardian_with_same_as_parent_falls_back_to_default_dispatcher() {
  let system = ActorSystem::with_guardian(
    SYSTEM_NAME,
    Arc::new(ChannelBoundary::new()),
    pooled_setup(Vec::new()),
    Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT),
  );
  let guardian = system.guardian();
  let guardian_thread = thread_name_of(&system, &guardian);
  assert!(guardian_thread.starts_with(&format!("{SYSTEM_NAME}-{DEFAULT_DISPATCHER_ID}-")), "{guardian_thread:?}");
}

#[test]
fn pool_routee_props_same_as_parent_is_rejected_and_deploy_same_as_parent_inherits_router_head() {
  let sections = vec![(
    "/deployed-pool/*".to_string(),
    DeploymentSection { dispatcher: DISPATCHER_SAME_AS_PARENT.to_string().into(), ..DeploymentSection::empty() },
  )];
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), pooled_setup(sections));
  let router = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(INTERNAL_DISPATCHER_ID);

  // Pekko v2.0.0 `ActorRefProvider.scala:734`: router branch checks
  // `hasDispatcher(p.dispatcher)` directly, so `Props` with `..` is rejected.
  let refused = system
    .try_actor_of(
      Props::new(|| TestNode).with_dispatcher(DISPATCHER_SAME_AS_PARENT).with_router(router.clone()),
      Some("rejected-pool"),
    )
    .expect_err("pool routee Props '..' must be rejected per Pekko v2.0.0");
  assert!(refused.is::<ConfigurationException>(), "expected ConfigurationException, got {refused:?}");

  // When a routee deployment section specifies `..`, the routee inherits the
  // router head's dispatcher (`INTERNAL_DISPATCHER_ID`).
  let pool = system
    .try_actor_of(Props::new(|| TestNode).with_router(router), Some("deployed-pool"))
    .expect("pool with deployment '..' routee inherits router head dispatcher");
  let routee_thread = thread_name_of(&system, &pool);
  assert!(
    routee_thread.starts_with(&format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-")),
    "expected routee to run on router head dispatcher {INTERNAL_DISPATCHER_ID}, got {routee_thread:?}"
  );
}

#[test]
fn builtin_dispatchers_use_boundary_executors_without_explicit_executor_registration() {
  let setup = ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)));
  let mut system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);

  let internal_actor = system.actor_of(Props::new(|| TestNode).with_dispatcher(INTERNAL_DISPATCHER_ID));
  let blocking_actor = system.actor_of(Props::new(|| TestNode).with_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID));
  // Point the attached children on the manual user guardian; once pointed,
  // each child's own messages run on its built-in boundary thread pool.
  system.run_until_idle();

  let internal_thread = thread_name_of(&system, &internal_actor);
  assert!(
    internal_thread.starts_with(&format!("{SYSTEM_NAME}-{INTERNAL_DISPATCHER_ID}-")),
    "expected built-in internal pool thread, got {internal_thread:?}"
  );

  let blocking_thread = thread_name_of(&system, &blocking_actor);
  assert!(
    blocking_thread.starts_with(&format!("{SYSTEM_NAME}-{DEFAULT_BLOCKING_IO_DISPATCHER_ID}-")),
    "expected built-in blocking-io pool thread, got {blocking_thread:?}"
  );
}

#[test]
fn blocking_io_mailbox_processes_one_message_per_run_while_internal_processes_five() {
  type TaskQueue = Arc<Mutex<VecDeque<Runnable>>>;

  struct StepExecutor(TaskQueue);
  impl DispatcherExecutor for StepExecutor {
    fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
      self.0.lock().unwrap().push_back(task);
      Ok(())
    }
    fn shutdown(&self) {}
  }

  struct StepFactory(TaskQueue);
  impl DispatcherExecutorFactory for StepFactory {
    fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
      Box::new(StepExecutor(Arc::clone(&self.0)))
    }
    fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
      Box::new(StepExecutor(Arc::clone(&self.0)))
    }
  }

  struct StepBoundary {
    inner: ChannelBoundary,
    internal_queue: TaskQueue,
    blocking_queue: TaskQueue,
  }
  impl ShardBoundary for StepBoundary {
    fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
      self.inner.failure_catcher()
    }
    fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
      self.inner.thread_spawner()
    }
    fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
      self.inner.default_dispatcher_executor_factory()
    }
    fn internal_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
      Some(Arc::new(StepFactory(Arc::clone(&self.internal_queue))))
    }
    fn blocking_io_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
      Some(Arc::new(StepFactory(Arc::clone(&self.blocking_queue))))
    }
    fn monotonic_time(&self) -> Option<Duration> {
      self.inner.monotonic_time()
    }
    fn post(&self, envelope: Envelope) {
      self.inner.post(envelope);
    }
    fn poll(&self) -> Option<Envelope> {
      self.inner.poll()
    }
    fn poll_within(&self, max: Duration) -> Option<Envelope> {
      self.inner.poll_within(max)
    }
    fn has_pending(&self) -> bool {
      self.inner.has_pending()
    }
    fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
      self.inner.wake_signal()
    }
    fn close(&self) {
      self.inner.close();
    }
  }

  struct Counter(Arc<Mutex<usize>>);
  impl Actor for Counter {
    fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<u32>() {
        *self.0.lock().unwrap() += 1;
      }
      Ok(())
    }
  }

  let internal_queue: TaskQueue = Arc::new(Mutex::new(VecDeque::new()));
  let blocking_queue: TaskQueue = Arc::new(Mutex::new(VecDeque::new()));
  let boundary = Arc::new(StepBoundary {
    inner: ChannelBoundary::new(),
    internal_queue: Arc::clone(&internal_queue),
    blocking_queue: Arc::clone(&blocking_queue),
  });
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(
      CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig {
        run_by_actor_system_terminate: false,
        ..Default::default()
      })
      .expect("valid shutdown settings"),
    );
  let mut system = ActorSystem::with_setup("ThroughputCheck", boundary, setup);

  let blocking_count = Arc::new(Mutex::new(0_usize));
  let blocking_actor = system.actor_of(
    Props::new({
      let count = Arc::clone(&blocking_count);
      move || Counter(Arc::clone(&count))
    })
    .with_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID),
  );
  let internal_count = Arc::new(Mutex::new(0_usize));
  let internal_actor = system.actor_of(
    Props::new({
      let count = Arc::clone(&internal_count);
      move || Counter(Arc::clone(&count))
    })
    .with_dispatcher(INTERNAL_DISPATCHER_ID),
  );
  // Drain `/user` (on `internal-dispatcher`) and both actors' `Create` tasks.
  let drain_all = |system: &mut ActorSystem| loop {
    let mut ran = false;
    while system.run_one() {
      ran = true;
    }
    loop {
      let next = internal_queue.lock().unwrap().pop_front();
      let Some(task) = next else {
        break;
      };
      task.run();
      ran = true;
    }
    loop {
      let next = blocking_queue.lock().unwrap().pop_front();
      let Some(task) = next else {
        break;
      };
      task.run();
      ran = true;
    }
    if !ran {
      break;
    }
  };
  drain_all(&mut system);

  // Enqueue 6 messages to each actor, then run exactly ONE executor ticket
  // for each mailbox to observe the actual `RunLimits` throughput applied.
  for i in 0_u32..6 {
    blocking_actor.tell(i, system.dead_letters());
    internal_actor.tell(i, system.dead_letters());
  }

  let blocking_ticket = blocking_queue.lock().unwrap().pop_front().expect("blocking ticket scheduled");
  blocking_ticket.run();
  assert_eq!(*blocking_count.lock().unwrap(), 1, "default-blocking-io-dispatcher must process 1 message per run");

  let internal_ticket = internal_queue.lock().unwrap().pop_front().expect("internal ticket scheduled");
  internal_ticket.run();
  assert_eq!(*internal_count.lock().unwrap(), 5, "internal-dispatcher must process 5 messages per run");

  drop(system.terminate());
  drain_all(&mut system);
  assert!(system.is_terminated());
}
