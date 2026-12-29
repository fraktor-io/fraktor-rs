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

//! Ports of Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatchersSpec.scala`.
//!
//! The original tells the dispatchers apart by the name of the thread an
//! actor runs on. A system runs its actors on the calling thread until
//! the thread pool dispatchers arrive, so the port gives each dispatcher
//! its own mailbox kind and observes the order and the drops of the
//! delivery instead. The mailbox kind is only on the dispatcher, never in
//! a mailbox section, so the delivery changes only when the dispatcher
//! chosen for the actor changes.

use core::error::Error;
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings, FixedPoolSize};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::FatalErrorSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::deploy::{
  DefaultResizer, Deployer, DeploymentSection, DeploymentValue, GroupKind, NumberOfInstances, RouterSelection,
};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics,
};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{
  message_queue::{ClassifiedEnvelope, ControlMessage, MessageQueue, MessageQueueFactory, UnboundedQueue},
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput,
  DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::routing::router_config::FromConfig;
use fraktor_actor_kernel::kernel::routing::router_config::GroupRouterConfig;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;

use fraktor_actor_kernel::kernel::actor::dispatch_settings::PushTimeout;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use std::mem;
use std::thread;
const MY_DISPATCHER: &str = "myapp.mydispatcher";
const THREAD_POOL_DISPATCHER: &str = "myapp.thread-pool-dispatcher";
const PINNED_DISPATCHER: &str = "myapp.my-pinned-dispatcher";
const BALANCING_DISPATCHER: &str = "myapp.balancing-dispatcher";
const ALIASED_DISPATCHER: &str = "myapp.my-aliased-dispatcher";
const MISSING_ALIASED_DISPATCHER: &str = "myapp.missing-aliased-dispatcher";
const MISSING_DISPATCHER: &str = "myapp.missing-dispatcher";
const MY_MAILBOX: &str = "myapp.mymailbox";
const QUESTION: &str = "what's the name?";

/// What `myapp.mydispatcher` delivers: its control aware mailbox puts
/// the control message first.
const BY_MY_DISPATCHER: [&str; 3] = ["control", "first", "last"];
/// What the pinned dispatcher delivers: its mailbox holds one message.
const BY_PINNED_DISPATCHER: [&str; 1] = ["first"];
/// What the default dispatcher delivers: the messages in sending order.
const BY_DEFAULT_DISPATCHER: [&str; 3] = ["first", "control", "last"];

type Received = Arc<Mutex<Vec<&'static str>>>;

struct Control;
impl ControlMessage for Control {}

struct Recorder {
  received: Received,
}

impl Actor for Recorder {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Control>() {
      self.received.lock().unwrap().push("control");
    } else if let Some(&text) = message.downcast_ref::<&'static str>() {
      self.received.lock().unwrap().push(text);
    };
    Ok(())
  }
}

fn settings() -> DispatchSettings {
  let mut settings = DispatchSettings::new();
  settings
    .set_dispatcher_mailbox_kind(MY_DISPATCHER, MailboxKind::UnboundedControlAware)
    .define_dispatcher(PINNED_DISPATCHER, MailboxDefinition::bounded(1, 0).with_push_timeout(PushTimeout::ZERO))
    .set_dispatcher_mailbox_kind(PINNED_DISPATCHER, MailboxKind::Bounded)
    .alias_dispatcher(ALIASED_DISPATCHER, MY_DISPATCHER)
    .alias_dispatcher(MISSING_ALIASED_DISPATCHER, MISSING_DISPATCHER);
  settings
}

fn dispatchers() -> Dispatchers {
  let configs = [
    (MY_DISPATCHER, DispatcherKind::ForkJoin),
    (THREAD_POOL_DISPATCHER, DispatcherKind::ForkJoin),
    (PINNED_DISPATCHER, DispatcherKind::Pinned),
    (BALANCING_DISPATCHER, DispatcherKind::Balancing),
  ];
  Dispatchers::new(configs.into_iter().map(|(id, kind)| DispatcherConfig { id: id.into(), kind }).collect())
}

fn deployer() -> Deployer {
  let sections = [
    ("/echo1".to_string(), DeploymentSection { dispatcher: MY_DISPATCHER.into(), ..DeploymentSection::empty() }),
    ("/echo2".to_string(), DeploymentSection { dispatcher: MY_DISPATCHER.into(), ..DeploymentSection::empty() }),
    (
      "/pool1".to_string(),
      DeploymentSection {
        router: RouterSelection::RandomPool.into(),
        nr_of_instances: NumberOfInstances::Value(3).into(),
        pool_dispatcher_given: true,
        ..DeploymentSection::empty()
      },
    ),
    (
      "/balanced".to_string(),
      DeploymentSection {
        router: RouterSelection::BalancingPool.into(),
        nr_of_instances: NumberOfInstances::Value(3).into(),
        pool_dispatcher: ExecutorSettings::empty().with_parallelism_min(3).with_parallelism_max(3).into(),
        settings: [("pool-dispatcher.mailbox".to_string(), DeploymentValue::Text(MY_MAILBOX.to_string()))].into(),
        ..DeploymentSection::empty()
      },
    ),
    (
      "/wild/*".to_string(),
      DeploymentSection {
        router: RouterSelection::RandomPool.into(),
        nr_of_instances: NumberOfInstances::Value(2).into(),
        pool_dispatcher_given: true,
        ..DeploymentSection::empty()
      },
    ),
  ];
  Deployer::from_sections(sections).expect("the deployments of the spec are valid")
}

fn system() -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(settings()).with_setup(dispatchers()).with_setup(deployer());
  let system = ActorSystem::with_setup("DispatchersSpec", Arc::new(ChannelBoundary::new()), setup);
  system.register_control_message::<Control>();
  system
}

fn recorder() -> (Props, Received) {
  let received = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&received);
  (Props::new(move || Recorder { received: Arc::clone(&sink) }), received)
}

/// Creates the actor from `configure(props)` under `name` and returns what
/// it received from three messages sent before it ran.
fn delivered(configure: impl FnOnce(Props) -> Props, name: Option<&str>) -> Vec<&'static str> {
  let mut system = system();
  let (props, received) = recorder();
  let actor = system.try_actor_of(configure(props), name).expect("the dispatcher of the spec is configured");
  send_three(&actor);
  system.run_until_idle();
  let delivered = mem::take(&mut *received.lock().unwrap());
  delivered
}

fn send_three(actor: &ActorRef) {
  actor.tell("first", actor.clone());
  actor.tell(Control, actor.clone());
  actor.tell("last", actor.clone());
}

fn causes(error: &dyn Error) -> String {
  let mut text = error.to_string();
  let mut source = error.source();
  while let Some(cause) = source {
    text.push_str(" / ");
    text.push_str(&cause.to_string());
    source = cause.source();
  }
  text
}

fn assert_configuration_error(dispatcher: &str) -> ActorCreationError {
  let mut system = system();
  let (props, _) = recorder();
  let error = system.try_actor_of(props.with_dispatcher(dispatcher), None).expect_err("the dispatcher is missing");
  assert!(error.is::<ConfigurationError>(), "expected a ConfigurationError, got {error:?}");
  assert!(error.to_string().contains(dispatcher), "{error}");
  error
}

// Original L172-176 ("complain about missing config"). The original looks
// the id up on `Dispatchers`; the port has no lookup yet (#256) and sees
// the same ConfigurationException where the creation verifies the id.
#[test]
fn complain_about_missing_config() {
  assert_configuration_error("myapp.other-dispatcher");
}

// Original L194-197 ("get the correct types of dispatchers"). The original
// builds one dispatcher per `type` and compares their classes; the port
// creates an actor on one id per type and compares the kind the system
// resolved for its dispatcher.
#[test]
fn get_the_correct_types_of_dispatchers() {
  let types_and_kinds = [("PinnedDispatcher", DispatcherKind::Pinned), ("Dispatcher", DispatcherKind::ForkJoin)];
  let all_dispatchers =
    Dispatchers::new(types_and_kinds.iter().map(|&(id, kind)| DispatcherConfig { id: id.into(), kind }).collect());
  let setup = ActorSystemSetup::empty().with_setup(all_dispatchers);
  let mut system = ActorSystem::with_setup("DispatchersSpec", Arc::new(ChannelBoundary::new()), setup);
  let parent = system.actor_of(Props::empty());
  system.run_until_idle();
  for (id, kind) in types_and_kinds {
    let handle = ActorHandle::new();
    system
      .downgrade()
      .try_spawn_test_actor(Some(&parent), Props::empty().with_dispatcher(id), None, handle.clone())
      .expect("the dispatcher of the type is configured");
    assert_eq!(handle.dispatcher_kind(), Some(kind), "{id}");
  }
}

// Original L211-215 ("complain about missing aliased dispatchers"). The
// cause names the missing target, so the refusal comes from resolving the
// alias and not from an id that was never registered.
#[test]
fn complain_about_missing_aliased_dispatchers() {
  let error = assert_configuration_error(MISSING_ALIASED_DISPATCHER);
  assert!(causes(&error).contains(MISSING_DISPATCHER), "{error:?}");
}

// Positive control for the missing alias case: an alias whose target is
// configured creates the actor on the target dispatcher.
#[test]
fn an_alias_of_a_configured_dispatcher_delivers_by_its_target() {
  assert_eq!(delivered(|props| props.with_dispatcher(ALIASED_DISPATCHER), None), BY_MY_DISPATCHER);
}

// Original L273-275 ("use dispatcher in deployment config").
#[test]
fn use_dispatcher_in_deployment_config() {
  assert_eq!(delivered(|props| props, Some("echo1")), BY_MY_DISPATCHER);
}

// Original L277-280 ("use dispatcher in deployment config, trumps code").
#[test]
fn use_dispatcher_in_deployment_config_trumps_code() {
  assert_eq!(delivered(|props| props.with_dispatcher(PINNED_DISPATCHER), Some("echo2")), BY_MY_DISPATCHER);
}

// Negative control for the two deployment cases: without a section, the
// actor gets the default dispatcher, so a creation that ignored the
// section would fail `use_dispatcher_in_deployment_config`.
#[test]
fn without_a_section_the_default_dispatcher_delivers() {
  assert_eq!(delivered(|props| props, Some("no-section")), BY_DEFAULT_DISPATCHER);
}

// Negative control for the trumps-code case: without a section, the
// dispatcher of the code is used, so a creation that let the code win
// over the section would fail `use_dispatcher_in_deployment_config_trumps_code`.
#[test]
fn without_a_section_the_dispatcher_of_the_code_delivers() {
  assert_eq!(delivered(|props| props.with_dispatcher(PINNED_DISPATCHER), Some("no-section")), BY_PINNED_DISPATCHER);
}

// Negative control for the observation itself: naming the dispatcher in
// code gives the same delivery as the section, so the delivery shows the
// dispatcher and not the path.
#[test]
fn the_dispatcher_named_in_code_delivers_the_same_as_the_section() {
  assert_eq!(delivered(|props| props.with_dispatcher(MY_DISPATCHER), Some("no-section")), BY_MY_DISPATCHER);
}

/// The dispatchers of the spec on pools of threads, as Pekko's dispatchers
/// are (#256): `myapp.mydispatcher` has throughput 17, as in the spec's
/// configuration, and the pinned dispatcher gives each actor a thread.
fn pooled_system() -> ActorSystem {
  pooled_system_with(settings())
}

fn pooled_system_with(settings: DispatchSettings) -> ActorSystem {
  let pool = || Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let pooled = dispatchers()
    .with_executor(DEFAULT_DISPATCHER_ID, pool(), Throughput::new(5))
    .with_executor(MY_DISPATCHER, pool(), Throughput::new(17))
    .with_executor(THREAD_POOL_DISPATCHER, pool(), Throughput::new(5))
    .with_pinned(PINNED_DISPATCHER, pool());
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(settings)
    .with_setup(pooled)
    .with_setup(deployer());
  ActorSystem::with_setup("DispatchersSpec", Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn use_defined_properties() {
  let dispatcher = pooled_system().lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  assert_eq!(dispatcher.throughput(), Throughput::new(17));
}

#[test]
fn use_specific_id() {
  let dispatcher = pooled_system().lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  assert_eq!(dispatcher.id(), MY_DISPATCHER);
}

#[test]
fn have_only_one_default_dispatcher() {
  let system = pooled_system();
  let dispatcher = system.lookup_dispatcher(DEFAULT_DISPATCHER_ID).expect("the default dispatcher is configured");
  assert_eq!(dispatcher, system.dispatcher());
}

#[test]
fn provide_lookup_of_dispatchers_by_id() {
  let system = pooled_system();
  let d1 = system.lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  let d2 = system.lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  assert_eq!(d1, d2);
}

#[test]
fn provide_lookup_of_aliased_dispatchers() {
  let system = pooled_system();
  let d1 = system.lookup_dispatcher(MY_DISPATCHER).expect("the dispatcher is configured");
  let d2 = system.lookup_dispatcher(ALIASED_DISPATCHER).expect("the alias is configured");
  assert_eq!(d1, d2);
}

// Negative control for the lookups: a dispatcher the system does not know
// is refused, and an alias that leads nowhere too.
#[test]
fn a_lookup_of_a_missing_dispatcher_is_refused() {
  let system = pooled_system();
  assert!(system.lookup_dispatcher(MISSING_DISPATCHER).is_err());
  assert!(system.lookup_dispatcher(MISSING_ALIASED_DISPATCHER).is_err());
  assert_ne!(system.lookup_dispatcher(MY_DISPATCHER).ok(), Some(system.dispatcher()));
}

/// Mirrors `ThreadNameEcho`: answers with the name of the thread it runs on.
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

/// Asks an echo on `dispatcher` (the default one for `None`) for its thread
/// name, and checks it is `DispatchersSpec-<expected>-<n>` as
/// `dispatcherThreadName` matches it.
fn assert_thread_name(dispatcher: Option<&str>, expected: &str) {
  let mut system = pooled_system();
  let (names, named) = mpsc::channel();
  let names = Arc::new(Mutex::new(names));
  let props = Props::new(move || ThreadNameEcho { names: Arc::clone(&names) });
  let props = match dispatcher {
    | Some(dispatcher) => props.with_dispatcher(dispatcher),
    | None => props,
  };
  let echo = system.actor_of(props);
  echo.tell("what's the name?", system.dead_letters());
  let name =
    named.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10))).expect("the echo answered");
  assert_dispatcher_thread(&name, expected);
}

/// Checks that `name` is one that `dispatcherThreadName` (L116-117) matches for the
/// dispatcher `expected`.
fn assert_dispatcher_thread(name: &str, expected: &str) {
  let prefix = format!("DispatchersSpec-{expected}-");
  let number = name.strip_prefix(&prefix).unwrap_or_else(|| panic!("{name:?} does not start with {prefix:?}"));
  assert!(
    !number.is_empty() && !number.starts_with('0') && number.chars().all(|c| c.is_ascii_digit()),
    "{name:?} does not end with a thread number"
  );
}

#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_fork_join_executor() {
  assert_thread_name(Some(MY_DISPATCHER), MY_DISPATCHER);
}

#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_thread_pool_executor() {
  assert_thread_name(Some(THREAD_POOL_DISPATCHER), THREAD_POOL_DISPATCHER);
}

#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_default_dispatcher() {
  assert_thread_name(None, DEFAULT_DISPATCHER_ID);
}

#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_pinned_dispatcher() {
  assert_thread_name(Some(PINNED_DISPATCHER), PINNED_DISPATCHER);
}

// Original L265-271 ("include system name and dispatcher id in thread names for balancing dispatcher").
#[test]
fn include_system_name_and_dispatcher_id_in_thread_names_for_balancing_dispatcher() {
  assert_thread_name(Some(BALANCING_DISPATCHER), BALANCING_DISPATCHER);
}

// Original L282-291 ("use pool-dispatcher router of deployment config").
#[test]
fn use_pool_dispatcher_router_of_deployment_config() {
  let mut system = pooled_system();
  let (names, named) = mpsc::channel();
  let names = Arc::new(Mutex::new(names));
  let routee_props = Props::new(move || ThreadNameEcho { names: Arc::clone(&names) });
  let pool = system
    .try_actor_of(routee_props.with_from_config(FromConfig::default()), Some("pool1"))
    .expect("the pool router with pool-dispatcher is created");
  let identity = pool
    .ask(Identify::new(None::<()>))
    .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
    .expect("the pool answered");
  let routee = identity
    .downcast_ref::<ActorIdentity>()
    .expect("the answer is an ActorIdentity")
    .actor_ref()
    .expect("a routee replied")
    .clone();
  routee.tell("what's the name?", system.dead_letters());
  let name =
    named.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10))).expect("the routee answered");
  assert_dispatcher_thread(&name, "pekko.actor.deployment./pool1.pool-dispatcher");
}

/// Mirrors `OneShotMailboxType` (L88-98): makes one queue, and fails when it is asked
/// for another one.
#[derive(Default)]
struct OneShotMailboxType {
  created: AtomicBool,
  pool: Arc<OnceLock<ActorRef>>,
}

impl MessageQueueFactory for OneShotMailboxType {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    assert!(!self.created.swap(true, Ordering::SeqCst), "I've already created the mailbox.");
    Arc::new(DoublingMailbox { queue: UnboundedQueue::new(locks), pool: Arc::clone(&self.pool) })
  }
}

/// Mirrors `DoublingMailbox` (L100-106), which adds each envelope twice. A queue
/// cannot copy an envelope here, so it asks the question of the case once more.
struct DoublingMailbox {
  queue: UnboundedQueue,
  pool: Arc<OnceLock<ActorRef>>,
}

impl MessageQueue for DoublingMailbox {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)?;
    let pool = self.pool.get().expect("the case sends to the pool that it has made");
    self.queue.enqueue(Envelope::new(pool.clone(), Message::new(QUESTION), pool.no_sender()))
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }
}

// Original L293-302 ("use balancing-pool router with special routees mailbox of deployment
// config"). The mailbox makes one queue only, so the three routees must share it.
#[test]
fn use_balancing_pool_router_with_special_routees_mailbox_of_deployment_config() {
  let one_shot = OneShotMailboxType::default();
  let made = Arc::clone(&one_shot.pool);
  let mut settings = settings();
  settings.set_mailbox_kind(MY_MAILBOX, MailboxKind::Custom(Arc::new(one_shot), MailboxSemantics::Unbounded));
  let mut system = pooled_system_with(settings);
  let (names, named) = mpsc::channel();
  let names = Arc::new(Mutex::new(names));
  let echo = Props::new(move || ThreadNameEcho { names: Arc::clone(&names) });
  let pool =
    system.try_actor_of(echo.with_from_config(FromConfig::default()), Some("balanced")).expect("the pool is created");
  assert!(made.set(pool.clone()).is_ok(), "the case makes one pool");

  pool.tell(QUESTION, system.dead_letters());

  for answer in ["first", "second"] {
    let name = named
      .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
      .unwrap_or_else(|_| panic!("the {answer} answer to one question comes from the doubling mailbox"));
    assert_dispatcher_thread(&name, "BalancingPool-/balanced");
  }
}

/// A mailbox that counts the queues that it makes.
struct CountedMailbox(Arc<AtomicUsize>);

impl MessageQueueFactory for CountedMailbox {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Arc::new(UnboundedQueue::new(locks))
  }
}

/// Starts a balancing pool at `name` whose deployment names a mailbox under `mailbox_path`, and returns how
/// many queues that mailbox had made when the pool answered.
fn queues_of_a_balancing_pool(name: &str, mailbox_path: &str) -> usize {
  let queues = Arc::<AtomicUsize>::default();
  let mut settings = DispatchSettings::new();
  let counted = Arc::new(CountedMailbox(Arc::clone(&queues)));
  settings.set_mailbox_kind(MY_MAILBOX, MailboxKind::Custom(counted, MailboxSemantics::Unbounded));
  let section = DeploymentSection {
    router: RouterSelection::BalancingPool.into(),
    pool_dispatcher_given: true,
    settings: [(mailbox_path.to_string(), MY_MAILBOX.into())].into(),
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([(format!("/{name}"), section)]).expect("the deployment is valid");
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one_thread_factory(), Throughput::new(5));
  let mut system = custom_pooled_system(dispatchers, Some(settings), Some(deployer));
  let props = Props::empty().with_from_config(FromConfig::default());
  let pool = system.try_actor_of(props, Some(name)).expect("the pool is created");
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  pool.ask(Identify::new(None::<()>)).try_await_result(limit).expect("the pool answers");
  queues.load(Ordering::SeqCst)
}

// #3558: `hasPath("mailbox")` reads the keys of a path, so quotes around a key change nothing
// (`Balancing.scala:129-136`, `Dispatchers.scala:342-343`). One quoted key that holds the dot names
// another setting, and the pool keeps the default queue.
#[test]
fn a_balancing_pool_reads_its_mailbox_under_each_spelling_of_the_path() {
  for (path, queues) in [
    ("pool-dispatcher.mailbox", 1),
    (r#""pool-dispatcher".mailbox"#, 1),
    (r#""pool-dispatcher"."mailbox""#, 1),
    (r#"pool-dispatcher."mailbox""#, 1),
    (r#""pool-dispatcher.mailbox""#, 0),
  ] {
    assert_eq!(queues_of_a_balancing_pool("pool", path), queues, "{path}");
  }
}

// #3558: `Dispatchers.hasDispatcher` reads its id as a path too (`Dispatchers.scala:157, 218-220`), and a name
// with a dot is two keys there unless it is in quotes.
#[test]
fn the_id_of_a_pool_dispatcher_is_read_as_a_path() {
  let sections = ["/plain", "/dot.ted"]
    .map(|path| (path.to_string(), DeploymentSection { pool_dispatcher_given: true, ..DeploymentSection::empty() }));
  let deployer = Deployer::from_sections(sections).expect("the deployments are valid");
  let system = custom_pooled_system(Dispatchers::with_defaults(), None, Some(deployer));

  for (id, found) in [
    ("pekko.actor.deployment./plain.pool-dispatcher", true),
    (r#"pekko.actor.deployment."/plain".pool-dispatcher"#, true),
    (r#""pekko".actor.deployment."/plain"."pool-dispatcher""#, true),
    (r#"pekko.actor.deployment."/dot.ted".pool-dispatcher"#, true),
    ("pekko.actor.deployment./dot.ted.pool-dispatcher", false),
    (r#"pekko.actor.deployment."/plain.pool-dispatcher""#, false),
    ("pekko.actor.deployment./plain..pool-dispatcher", false),
  ] {
    assert_eq!(system.lookup_dispatcher(id).is_ok(), found, "{id}");
  }
}

// #3558: a pool looks its section up without quotes around its path, so one with a dot in its name finds none
// and takes the default queue (`Balancing.scala:119-136`).
#[test]
fn a_balancing_pool_with_a_dot_in_its_name_finds_no_pool_dispatcher() {
  assert_eq!(queues_of_a_balancing_pool("dotted", "pool-dispatcher.mailbox"), 1);
  assert_eq!(queues_of_a_balancing_pool("dot.ted", "pool-dispatcher.mailbox"), 0);
}

// #3558: any other pool with a dot in its name asks for a dispatcher that no section names
// (`RouterConfig.scala:217-221`). Its parent gets the refusal and may use the name again. At the top level the
// guardian fails and the system ends. Observed on Pekko 2.0.0 with the same message.
#[test]
fn a_pool_with_a_dot_in_its_name_asks_for_a_dispatcher_that_is_not_configured() {
  let section = || DeploymentSection {
    router: RouterSelection::RoundRobinPool.into(),
    nr_of_instances: NumberOfInstances::Value(1).into(),
    pool_dispatcher_given: true,
    ..DeploymentSection::empty()
  };
  let paths = ["/parent/plain", "/parent/dot.ted", "/dot.ted"];
  let deployer = Deployer::from_sections(paths.map(|path| (path.to_string(), section()))).expect("valid deployments");
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one_thread_factory(), Throughput::new(5));
  let mut system = custom_pooled_system(dispatchers, None, Some(deployer));
  let pool = || Props::empty().with_from_config(FromConfig::default());
  let wait = TestTimeFactor::from_env().dilated(Duration::from_secs(5));

  let (events, seen) = mpsc::channel();
  let receive = |context: &mut ActorContext<'_>, events: &mpsc::Sender<String>| {
    let pool = || Props::empty().with_from_config(FromConfig::default());
    context.actor_of(pool(), "plain")?;
    let Err(refusal) = context.actor_of(pool(), "dot.ted") else {
      return Err(ActorError::message("the pool is not refused"));
    };
    context.actor_of(Props::empty(), "dot.ted")?;
    events.send(causes(&refusal))?;
    Ok(())
  };
  let parent = Props::new(move || Reports { events: events.clone(), receive });
  let parent = system.try_actor_of(parent, Some("parent")).expect("the parent starts");
  parent.tell("spawn", system.dead_letters());
  let refusal = seen.recv_timeout(wait).expect("the refused name is free again");
  let missing = "Dispatcher [pekko.actor.deployment./parent/dot.ted.pool-dispatcher] not configured";
  assert!(refusal.contains(missing), "{refusal}");
  assert!(!system.when_terminated().is_completed());

  system.try_actor_of(pool(), Some("dot.ted")).expect("the top level refuses the pool only when it starts");
  let limit = Instant::now() + wait;
  while !system.when_terminated().is_completed() {
    assert!(Instant::now() < limit, "the guardian does not fail with the pool");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }
}

// Negative control for #1754 & #88: a deployment section without `pool_dispatcher_given`
// does not configure `pekko.actor.deployment.<path>.pool-dispatcher`, and wildcard
// deployments (`/wild/*`) do not match concrete paths (`/wild/a`) because Pekko
// checks `settings.config.hasPath(id)` on the exact path (`Dispatchers.scala:157, 218-220`).
#[test]
fn deployment_without_pool_dispatcher_does_not_configure_pool_dispatcher() {
  let system = pooled_system();
  assert!(system.lookup_dispatcher("pekko.actor.deployment./echo1.pool-dispatcher").is_err());
  assert!(system.lookup_dispatcher("pekko.actor.deployment./pool1.pool-dispatcher").is_ok());
  assert!(system.lookup_dispatcher("pekko.actor.deployment./wild/a.pool-dispatcher").is_err());
}

struct ConcurrentThreadGate {
  target: usize,
  seen: SeenThreads,
}

impl Actor for ConcurrentThreadGate {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let (lock, cvar) = &*self.seen;
    let mut guard = lock.lock().unwrap();
    guard.insert(thread::current().name().unwrap_or("").to_string());
    if guard.len() >= self.target {
      cvar.notify_all();
    } else {
      let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
      let (_guard, _) = cvar.wait_timeout_while(guard, timeout, |set| set.len() < self.target).unwrap();
    }
    Ok(())
  }
}

type SeenThreads = Arc<(Mutex<BTreeSet<String>>, Condvar)>;

fn observe_concurrent_threads(system: &mut ActorSystem, dispatcher_id: &str, expected: usize) -> BTreeSet<String> {
  let seen = SeenThreads::default();
  for _ in 0..expected {
    let gate = Arc::clone(&seen);
    let props = Props::new(move || ConcurrentThreadGate { target: expected, seen: Arc::clone(&gate) })
      .with_dispatcher(dispatcher_id);
    system.try_actor_of(props, None).expect("dispatcher is configured").tell("go", system.dead_letters());
  }
  await_threads(&seen, expected, Duration::from_secs(5))
}

/// Waits until `expected` threads were seen at the same time, for at most `limit`.
fn await_threads(seen: &SeenThreads, expected: usize, limit: Duration) -> BTreeSet<String> {
  let (lock, cvar) = &**seen;
  let timeout = TestTimeFactor::from_env().dilated(limit);
  let result = cvar.wait_timeout_while(lock.lock().unwrap(), timeout, |set| set.len() < expected).unwrap().0.clone();
  result
}

fn custom_pooled_system(
  dispatchers: Dispatchers,
  settings: Option<DispatchSettings>,
  deployer: Option<Deployer>,
) -> ActorSystem {
  let mut setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  if let Some(s) = settings {
    setup = setup.with_setup(s);
  }
  if let Some(d) = deployer {
    setup = setup.with_setup(d);
  }
  ActorSystem::with_setup("DispatchersSpec", Arc::new(ChannelBoundary::new()), setup)
}

fn one_thread_factory() -> Arc<ThreadPoolExecutorFactory> {
  Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread")))
}

// #88: deployment `pool-dispatcher` settings precede `default-dispatcher` (DispatchersSpec.scala:62-69).
#[test]
fn pool_dispatcher_applies_own_parallelism_and_throughput_ahead_of_defaults() {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one_thread_factory(), Throughput::new(5));
  let pool_disp = ExecutorSettings::empty().with_parallelism_min(3).with_parallelism_max(3).with_throughput(11);
  let deployer = Deployer::from_sections([(
    "/pool1".to_string(),
    DeploymentSection {
      router: RouterSelection::RandomPool.into(),
      nr_of_instances: NumberOfInstances::Value(3).into(),
      pool_dispatcher: pool_disp.into(),
      ..DeploymentSection::empty()
    },
  )])
  .expect("deployment is valid");
  let mut system = custom_pooled_system(dispatchers, None, Some(deployer));
  let pool_id = "pekko.actor.deployment./pool1.pool-dispatcher";
  assert_eq!(system.lookup_dispatcher(pool_id).expect("pool-dispatcher").throughput(), Throughput::new(11));
  let threads = observe_concurrent_threads(&mut system, pool_id, 3);
  assert_eq!(threads.len(), 3, "expected 3 concurrent pool-dispatcher threads, got {threads:?}");
  assert!(threads.iter().all(|n| n.starts_with("DispatchersSpec-pekko.actor.deployment./pool1.pool-dispatcher-")));
}

// #88: config-only dispatchers apply own settings and fallback unset fields (`Dispatchers.scala:218-232`).
#[test]
fn config_only_dispatchers_apply_own_executor_settings_and_fallback_unset_fields() {
  let fj3 = ExecutorSettings::empty().with_parallelism_min(3).with_parallelism_max(3);
  let tp3 = ExecutorSettings::empty()
    .with_executor(ExecutorKind::ThreadPool)
    .with_fixed_pool_size(FixedPoolSize::Threads(3))
    .with_throughput(13);
  let dispatchers = Dispatchers::new(vec![
    DispatcherConfig { id: "myapp.tp-disp".into(), kind: DispatcherKind::ForkJoin },
    DispatcherConfig { id: "myapp.partial-disp".into(), kind: DispatcherKind::Balancing },
  ])
  .with_executor_settings("myapp.tp-disp", tp3)
  .with_executor_settings("myapp.partial-disp", fj3)
  .with_executor(DEFAULT_DISPATCHER_ID, one_thread_factory(), Throughput::new(7));
  let mut dispatch_settings = DispatchSettings::new();
  dispatch_settings
    .set_dispatcher_executor_settings("myapp.settings-disp", fj3.with_throughput(19))
    .define_dispatcher("myapp.inherited-disp", MailboxDefinition::default());
  let mut system = custom_pooled_system(dispatchers, Some(dispatch_settings), None);

  assert_eq!(system.lookup_dispatcher("myapp.tp-disp").unwrap().throughput(), Throughput::new(13));
  assert_eq!(system.lookup_dispatcher("myapp.settings-disp").unwrap().throughput(), Throughput::new(19));
  assert_eq!(system.lookup_dispatcher("myapp.partial-disp").unwrap().throughput(), Throughput::new(7));
  assert_eq!(system.lookup_dispatcher("myapp.inherited-disp").unwrap().throughput(), Throughput::new(7));
  for id in ["myapp.tp-disp", "myapp.settings-disp", "myapp.partial-disp"] {
    assert_eq!(observe_concurrent_threads(&mut system, id, 3).len(), 3);
  }
}

// #88: normal pool preserves explicit routee dispatcher (`RouterConfig.scala:217-223`).
#[test]
fn pool_dispatcher_preserves_explicit_routee_dispatcher() {
  let mut system = pooled_system();
  let (names, named) = mpsc::channel();
  let names = Arc::new(Mutex::new(names));
  let props = Props::new(move || ThreadNameEcho { names: Arc::clone(&names) })
    .with_dispatcher(MY_DISPATCHER)
    .with_from_config(FromConfig::default());
  let pool = system.try_actor_of(props, Some("pool1")).expect("pool router");
  let wait = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  let id = pool.ask(Identify::new(None::<()>)).try_await_result(wait).expect("pool answered");
  let routee = id.downcast_ref::<ActorIdentity>().unwrap().actor_ref().unwrap().clone();
  routee.tell("what's the name?", system.dead_letters());
  let name = named.recv_timeout(wait).expect("routee answered");
  assert!(name.starts_with(&format!("DispatchersSpec-{MY_DISPATCHER}-")), "got {name:?}");
}

#[test]
fn a_balancing_pool_rejects_a_list_or_object_as_its_mailbox_before_registering_its_dispatcher() {
  let sections = [
    ("/list", DeploymentValue::List(vec![])),
    ("/object", DeploymentValue::Object([("key".into(), DeploymentValue::Null)].into())),
  ]
  .map(|(path, mailbox)| {
    let section = DeploymentSection {
      router: RouterSelection::BalancingPool.into(),
      pool_dispatcher_given: true,
      settings: [("pool-dispatcher.mailbox".into(), mailbox)].into(),
      ..DeploymentSection::empty()
    };
    (path.to_string(), section)
  });
  let deployer = Deployer::from_sections(sections).expect("the dispatcher reads the mailbox when the pool starts");
  let mut system = custom_pooled_system(Dispatchers::with_defaults(), None, Some(deployer));
  for name in ["list", "object"] {
    let props = Props::empty().with_from_config(FromConfig::default());
    let error = system.try_actor_of(props, Some(name)).expect_err("a pool mailbox needs a name");
    assert!(error.is::<ConfigurationError>(), "{error:?}");
    assert!(causes(&error).contains("pool-dispatcher.mailbox"), "{error:?}");
    assert!(system.lookup_dispatcher(&format!("BalancingPool-/{name}")).is_err());
  }
}

// #88: `BalancingPool` registers `BalancingPool-<deployPath>` from exact `pool-dispatcher` or empty config (`Balancing.scala:126-143`).
#[test]
fn balancing_pool_registers_dedicated_dispatcher_from_exact_pool_dispatcher_or_empty_config() {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, one_thread_factory(), Throughput::new(7));
  let pool_disp = ExecutorSettings::empty().with_parallelism_min(3).with_parallelism_max(3).with_throughput(11);
  let bal_sec = |n, pd| DeploymentSection {
    router: RouterSelection::BalancingPool.into(),
    nr_of_instances: NumberOfInstances::Value(n).into(),
    pool_dispatcher: pd,
    ..DeploymentSection::empty()
  };
  let deployer = Deployer::from_sections([
    ("/balanced".to_string(), bal_sec(3, pool_disp.into())),
    ("/bal-empty".to_string(), bal_sec(2, Default::default())),
    ("/bal-preset".to_string(), bal_sec(2, pool_disp.into())),
  ])
  .expect("balancing deployments");
  let mut ds = DispatchSettings::new();
  ds.set_dispatcher_executor_settings("BalancingPool-/bal-preset", ExecutorSettings::empty().with_throughput(23));
  let mut system = custom_pooled_system(dispatchers, Some(ds), Some(deployer));
  let echo = || Props::new(|| ThreadNameEcho { names: Arc::new(Mutex::new(mpsc::channel().0)) });
  // The routees share one queue, so they are the ones that look at the threads.
  let seen = SeenThreads::default();
  let gate = Arc::clone(&seen);
  let looking = Props::new(move || ConcurrentThreadGate { target: 3, seen: Arc::clone(&gate) });
  let balanced = system.try_actor_of(looking.with_from_config(FromConfig::default()), Some("balanced")).expect("bal");
  assert_eq!(system.lookup_dispatcher("BalancingPool-/balanced").unwrap().throughput(), Throughput::new(11));
  // A message wakes no idle routee while all threads are busy, and a thread that has just
  // created a routee still counts as busy (`BalancingDispatcher.scala:111-124`). So one
  // message for each thread can be too few.
  let looking = |_| {
    balanced.tell("go", system.dead_letters());
    await_threads(&seen, 3, Duration::from_millis(50)).len()
  };
  assert_eq!((0..100).map(looking).find(|threads| *threads == 3), Some(3));
  let _empty =
    system.try_actor_of(echo().with_router(RouterConfig::new(PoolKind::Balancing, 2)), Some("bal-empty")).expect("bal");
  assert_eq!(system.lookup_dispatcher("BalancingPool-/bal-empty").unwrap().throughput(), Throughput::new(7));
  let _preset = system
    .try_actor_of(echo().with_router(RouterConfig::new(PoolKind::Balancing, 2)), Some("bal-preset"))
    .expect("bal-preset");
  assert_eq!(system.lookup_dispatcher("BalancingPool-/bal-preset").unwrap().throughput(), Throughput::new(23));
}

// #88: `PinnedDispatcher` keeps `u32::MAX` throughput and 1 thread (`PinnedDispatcher.scala:34-42`).
#[test]
fn pinned_dispatcher_ignores_executor_settings_parallelism_and_throughput() {
  let settings = ExecutorSettings::empty().with_parallelism_min(4).with_parallelism_max(4).with_throughput(13);
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: PINNED_DISPATCHER.into(), kind: DispatcherKind::Pinned }])
      .with_executor_settings(PINNED_DISPATCHER, settings)
      .with_executor(DEFAULT_DISPATCHER_ID, one_thread_factory(), Throughput::new(5));
  let mut system = custom_pooled_system(dispatchers, None, None);
  assert_eq!(system.lookup_dispatcher(PINNED_DISPATCHER).unwrap().throughput(), Throughput::new(u32::MAX));
  let (tx, rx) = mpsc::channel();
  let actor = system
    .try_actor_of(
      Props::new(move || ThreadNameEcho { names: Arc::new(Mutex::new(tx.clone())) }).with_dispatcher(PINNED_DISPATCHER),
      None,
    )
    .expect("pinned actor");
  for _ in 0..4 {
    actor.tell("ping", system.dead_letters());
  }
  let wait = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  let seen: BTreeSet<String> = (0..4).map(|_| rx.recv_timeout(wait).expect("pinned reply")).collect();
  assert_eq!(seen.len(), 1, "pinned actor must stay on 1 dedicated thread, got {seen:?}");
}

// #88: partial override on `default-blocking-io-dispatcher` preserves `ThreadPool` and throughput 1 (`reference.conf:653-676`).
#[test]
fn builtin_blocking_io_partial_override_preserves_thread_pool_and_throughput() {
  let three = ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Threads(3));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor_settings(DEFAULT_BLOCKING_IO_DISPATCHER_ID, three)
    .with_executor(DEFAULT_DISPATCHER_ID, one_thread_factory(), Throughput::new(7));
  let mut system = custom_pooled_system(dispatchers, None, None);
  assert_eq!(system.lookup_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID).unwrap().throughput(), Throughput::new(1));
  assert_eq!(observe_concurrent_threads(&mut system, DEFAULT_BLOCKING_IO_DISPATCHER_ID, 3).len(), 3);
}

/// A system whose only dispatcher besides the default one is `myapp.pool`, a
/// `thread-pool-executor` with these settings. A fatal error of the system would
/// end the test process, as `jvm-exit-on-fatal-error` is on by default.
fn system_with_pool(settings: ExecutorSettings) -> ActorSystem {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor_settings("myapp.pool", settings.with_executor(ExecutorKind::ThreadPool))
    .with_executor(DEFAULT_DISPATCHER_ID, one_thread_factory(), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(FatalErrorSettings::new(true))
    .with_setup(dispatchers);
  ActorSystem::with_setup("DispatchersSpec", Arc::new(ChannelBoundary::new()), setup)
}

// #2399: a dispatcher sets how long its idle threads live (`AbstractDispatcher.scala:564-565`).
#[test]
fn the_idle_threads_of_a_dispatcher_end_after_its_own_keep_alive_time() {
  let three = ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Threads(3));
  let mut system = system_with_pool(three.with_keep_alive_time(Duration::from_millis(1)));
  let first = observe_concurrent_threads(&mut system, "myapp.pool", 3);
  assert_eq!(first.len(), 3);

  let limit = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  while observe_concurrent_threads(&mut system, "myapp.pool", 1).is_subset(&first) {
    assert!(Instant::now() < limit, "the threads {first:?} do not end");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }
}

/// Tells that it started.
struct Starts(mpsc::Sender<()>);

impl Actor for Starts {
  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.send(())?;
    Ok(())
  }

  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

// #2399: a dispatcher makes its pool at its first use (`Dispatcher.scala:52-54`), and only
// there does the pool refuse a size of 0.
#[test]
fn a_dispatcher_without_a_thread_stops_the_system_at_its_first_actor_and_not_before() {
  let zero = ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Threads(0));
  let mut system = system_with_pool(zero);
  assert!(system.lookup_dispatcher("myapp.pool").is_ok());
  assert_eq!(observe_concurrent_threads(&mut system, DEFAULT_DISPATCHER_ID, 1).len(), 1);
  assert!(!system.when_terminated().is_completed());

  let (started, starts) = mpsc::channel();
  let props = Props::new(move || Starts(started.clone())).with_dispatcher("myapp.pool");
  system.try_actor_of(props, None).expect("the dispatcher is configured");
  let limit = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  while !system.when_terminated().is_completed() {
    assert!(Instant::now() < limit, "the system goes on without the actor's dispatcher");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }
  assert_eq!(starts.try_recv(), Err(mpsc::TryRecvError::Disconnected));
}

/// Tells the test what happens to it, and does what the function says with a message.
struct Reports {
  events: mpsc::Sender<String>,
  receive: fn(&mut ActorContext<'_>, &mpsc::Sender<String>) -> Result<(), ActorError>,
}

impl Actor for Reports {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Control>() {
      self.events.send(format!("{} answers", context.self_ref().path().name()))?;
      return Ok(());
    }
    (self.receive)(context, &self.events)
  }

  fn pre_restart(
    &mut self,
    _: &mut ActorContext<'_>,
    reason: &FailureCause,
    _: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.events.send(format!("restarts: {}", reason.message().unwrap_or_default()))?;
    Ok(())
  }
}

fn without_threads() -> ExecutorSettings {
  ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Threads(0))
}

// #3010: what the start of a child throws reaches the caller of `context.actorOf`
// (`dungeon/Children.scala:348-349`), so it fails the parent and nobody else.
#[test]
fn a_child_on_a_dispatcher_without_a_thread_fails_its_parent_and_nobody_else() {
  let mut system = system_with_pool(without_threads());
  let (events, seen) = mpsc::channel();
  let reports = |receive| {
    let events = events.clone();
    Props::new(move || Reports { events: events.clone(), receive })
  };
  let parent = system
    .actor_of_named(
      reports(|context, events| {
        context.actor_of(Props::empty().with_dispatcher("myapp.pool"), "child")?;
        events.send(String::from("the child was made"))?;
        Ok(())
      }),
      "parent",
    )
    .expect("parent");
  let other = system.actor_of_named(reports(|_, _| Ok(())), "other").expect("other");

  let wait = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  parent.tell("spawn", system.dead_letters());
  let reason = "restarts: a thread pool cannot have a fixed-pool-size of 0";
  assert_eq!(seen.recv_timeout(wait).as_deref(), Ok(reason));
  other.tell(Control, system.dead_letters());
  assert_eq!(seen.recv_timeout(wait).as_deref(), Ok("other answers"));
  parent.tell(Control, system.dead_letters());
  assert_eq!(seen.recv_timeout(wait).as_deref(), Ok("parent answers"));
  assert!(!system.when_terminated().is_completed());
  // The child never runs, so its parent would wait for it for ever, as in Pekko.
  mem::forget(system);
}

// #3010: a router carries that failure as the cause of a `ConfigurationError` and
// frees its name (`ActorRefProvider.scala:752-762`, `dungeon/Children.scala:322-337`).
#[test]
fn a_router_with_a_part_on_a_dispatcher_without_a_thread_is_refused_and_frees_its_name() {
  type Receive = fn(&mut ActorContext<'_>, &mpsc::Sender<String>) -> Result<(), ActorError>;
  fn spawn(context: &mut ActorContext<'_>, events: &mpsc::Sender<String>, router: Props) -> Result<(), ActorError> {
    let Err(ActorCreationError::Configuration(refusal)) = context.actor_of(router, "router") else {
      return Err(ActorError::message("the router is not refused"));
    };
    let cause = refusal.with_cause_ref::<&'static str, _>(|text| String::from(*text)).expect("nobody else reads it");
    events.send(cause.unwrap_or_default())?;
    context.actor_of(Props::empty(), "router")?;
    events.send(String::from("the name is free"))?;
    Ok(())
  }
  let parts: [(&str, Receive); 4] = [
    ("the head of a pool", |context, events| {
      let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher("myapp.pool");
      spawn(context, events, Props::empty().with_router(pool))
    }),
    ("the head of a group", |context, events| {
      let group = GroupRouterConfig::new(GroupKind::RoundRobin, vec![String::from("/user/other")]);
      spawn(context, events, Props::empty().with_group_router(group.with_router_dispatcher("myapp.pool")))
    }),
    ("a routee", |context, events| {
      let pool = RouterConfig::new(PoolKind::RoundRobin, 2);
      spawn(context, events, Props::empty().with_dispatcher("myapp.pool").with_router(pool))
    }),
    ("a routee of the initial resize", |context, events| {
      let pool = RouterConfig::new(PoolKind::RoundRobin, 0).with_resizer(DefaultResizer::defaults());
      spawn(context, events, Props::empty().with_dispatcher("myapp.pool").with_router(pool))
    }),
  ];
  let wait = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
  for (part, receive) in parts {
    let mut system = system_with_pool(without_threads());
    let (events, seen) = mpsc::channel();
    let parent = system.actor_of(Props::new(move || Reports { events: events.clone(), receive }));
    parent.tell("spawn", system.dead_letters());
    let cause = "a thread pool cannot have a fixed-pool-size of 0";
    assert_eq!(seen.recv_timeout(wait).as_deref(), Ok(cause), "{part}");
    assert_eq!(seen.recv_timeout(wait).as_deref(), Ok("the name is free"), "{part}");
    drop(system.terminate());
    let limit = Instant::now() + wait;
    while !system.when_terminated().is_completed() {
      assert!(Instant::now() < limit, "{part}: the system waits for a routee that never ran");
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
    }
  }
}
