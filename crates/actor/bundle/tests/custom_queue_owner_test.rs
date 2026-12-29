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

//! A mailbox type of the user's gets the actor and the system for each queue, on every
//! way to create an actor (`Mailbox.scala:668-670`, `Dispatcher.scala:123-124`), and a
//! queue that keeps the actor does not outlive it (`AbstractDispatcher.scala:279-284`).

use std::{
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, Weak,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, WeakActorSystem},
    deploy::GroupKind,
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    error::ActorCreationError,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  dispatch::{
    message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
    DispatcherConfig, DispatcherKind, Dispatchers, Throughput,
  },
  event::EventClass,
  message::{Envelope, Message},
  routing::{
    management::{GetRoutees, Routees},
    router_config::{GroupRouterConfig, PoolKind, RouterConfig},
  },
};
use fraktor_actor_port::{
  sync::LockFactory, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::{
  test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID},
  test_kit_extension::TestTimeFactor,
};

const MAILBOX: &str = "keeps-its-owner";
const BALANCING: &str = "balancing";
const REJECTING: &str = "rejecting";
const NOBODY: [&str; 0] = [];

/// One queue that the mailbox type has made.
struct Made {
  owner: Option<String>,
  has_system: bool,
  /// Goes with the queue.
  mark: Weak<()>,
}

/// What the mailbox type does before it makes the queue of an actor.
type Before = Box<dyn Fn(&ActorRef) + Send + Sync>;

/// Makes queues that keep their owner, as `CustomMailboxSpec.MyMailboxType` does
/// (`MailboxConfigSpec.scala:239-250`).
#[derive(Default)]
struct KeepingType {
  made: Mutex<Vec<Made>>,
  before: Mutex<Option<Before>>,
}

struct Keeping {
  _owner: Option<ActorRef>,
  _mark: Arc<()>,
  inner: UnboundedQueue,
}

impl KeepingType {
  fn before(&self, before: impl Fn(&ActorRef) + Send + Sync + 'static) {
    *self.before.lock().unwrap() = Some(Box::new(before));
  }

  /// Returns the paths of the owners below the guardian, in the order of their queues.
  fn owners(&self) -> Vec<String> {
    let made = self.made.lock().unwrap();
    assert!(made.iter().all(|made| made.has_system == made.owner.is_some()), "both, or neither for a team");
    let below = |path: &String| path.split_once("/user").map_or_else(|| path.clone(), |(_, below)| below.to_owned());
    made.iter().map(|made| made.owner.as_ref().map_or_else(|| "nobody".to_owned(), below)).collect()
  }

  /// Returns the owners whose queues are still there.
  fn left(&self) -> Vec<String> {
    let made = self.made.lock().unwrap();
    made.iter().filter(|made| made.mark.strong_count() > 0).map(|made| format!("{:?}", made.owner)).collect()
  }
}

impl MessageQueueFactory for KeepingType {
  fn create_queue(
    &self,
    owner: Option<&ActorRef>,
    system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let before = self.before.lock().unwrap().take();
    if let (Some(before), Some(owner)) = (before, owner) {
      before(owner);
      self.before.lock().unwrap().get_or_insert(before);
    }
    let mark = Arc::new(());
    let made = Made {
      owner: owner.map(|owner| owner.path().to_string()),
      has_system: system.is_some(),
      mark: Arc::downgrade(&mark),
    };
    self.made.lock().unwrap().push(made);
    Arc::new(Keeping { _owner: owner.cloned(), _mark: mark, inner: UnboundedQueue::new(locks) })
  }
}

impl MessageQueue for Keeping {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.inner.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.inner.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }

  fn closes_on_drain(&self) -> bool {
    true
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.inner.enqueue_first(envelopes)
  }
}

/// An executor that rejects every task while its switch is on.
#[derive(Clone, Default)]
struct Rejecting(Arc<AtomicBool>);

struct RejectingExecutor(Box<dyn DispatcherExecutor>, Arc<AtomicBool>);

impl DispatcherExecutor for RejectingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.1.load(Ordering::SeqCst) {
      return Err(RejectedExecution::new(task).into());
    }
    self.0.execute(task)
  }

  fn shutdown(&self) {
    self.0.shutdown();
  }
}

impl DispatcherExecutorFactory for Rejecting {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let pool = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap());
    Box::new(RejectingExecutor(pool.create(name), Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Creates the children it is sent recipes for, notes the texts, and panics on demand.
struct Worker(Arc<Mutex<Vec<String>>>);

struct Child(Props, &'static str, Arc<Mutex<Option<Result<ActorRef, ActorCreationError>>>>);

struct Fail;

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Child(props, name, created)) = message.downcast_ref::<Child>() {
      *created.lock().unwrap() = Some(context.actor_of(props.clone(), name));
    } else if message.is::<Fail>() {
      panic!("the actor fails");
    } else if let Some(text) = message.downcast_ref::<&str>() {
      self.0.lock().unwrap().push(format!("{} got {text}", context.self_ref().path().name()));
    }
    Ok(())
  }
}

struct Stage {
  system: ActorSystem,
  kept: Arc<KeepingType>,
  seen: Arc<Mutex<Vec<String>>>,
  rejecting: Rejecting,
}

fn setup(kept: &Arc<KeepingType>, rejecting: &Rejecting) -> ActorSystemSetup {
  let kind = || MailboxKind::Custom(Arc::clone(kept) as _, MailboxSemantics::Unbounded);
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(MAILBOX, kind()).set_dispatcher_mailbox_kind(BALANCING, kind());
  let dispatchers = Dispatchers::new(vec![
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread },
    DispatcherConfig { id: BALANCING.to_string(), kind: DispatcherKind::Balancing },
  ])
  .with_executor(REJECTING, Arc::new(rejecting.clone()), Throughput::new(5));
  ActorSystemSetup::empty().with_setup(settings).with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
}

impl Stage {
  fn new() -> Self {
    let (kept, rejecting) = (Arc::new(KeepingType::default()), Rejecting::default());
    let setup = setup(&kept, &rejecting);
    let system = ActorSystem::with_setup("Owners", Arc::new(ChannelBoundary::new()), setup);
    Self { system, kept, seen: Arc::default(), rejecting }
  }

  fn plain(&self) -> Props {
    let seen = Arc::clone(&self.seen);
    Props::new(move || Worker(Arc::clone(&seen)))
  }

  fn props(&self) -> Props {
    self.plain().with_mailbox(MAILBOX)
  }

  fn top(&mut self, props: Props, name: &str) -> ActorRef {
    let actor = self.system.try_actor_of(props, Some(name)).unwrap_or_else(|error| panic!("{error:?}"));
    self.system.run_until_idle();
    actor
  }

  fn child(&mut self, parent: &ActorRef, props: Props, name: &'static str) -> Result<ActorRef, ActorCreationError> {
    let created = Arc::default();
    parent.tell(Child(props, name, Arc::clone(&created)), self.system.dead_letters());
    self.wait_until(|| created.lock().unwrap().is_some());
    let child = created.lock().unwrap().take().expect("the parent answers");
    child
  }

  fn stop(&mut self, actor: &ActorRef) {
    self.system.stop(actor);
    self.wait_until(|| actor.is_terminated());
  }

  fn wait_until(&mut self, holds: impl Fn() -> bool) {
    let end = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(10));
    loop {
      self.system.run_until_idle();
      if holds() {
        return;
      }
      assert!(Instant::now() < end, "it does not come to pass; left: {:?}", self.kept.left());
      thread::yield_now();
    }
  }

  /// Waits for the queues of `owners`, which are made in the turn of a guardian for a
  /// top-level actor.
  fn expect_owners(&mut self, owners: &[&str]) {
    let kept = Arc::clone(&self.kept);
    self.wait_until(|| kept.owners().len() >= owners.len());
    assert_eq!(kept.owners(), owners);
  }

  /// Waits for the texts that the actors get.
  fn expect_seen(&mut self, texts: &[&str]) {
    let seen = Arc::clone(&self.seen);
    self.wait_until(|| seen.lock().unwrap().len() >= texts.len());
    assert_eq!(*seen.lock().unwrap(), texts);
  }

  fn expect_nothing_left(&mut self) {
    let kept = Arc::clone(&self.kept);
    self.wait_until(|| kept.left().is_empty());
  }
}

#[test]
fn a_top_level_actor_a_child_and_a_grandchild_own_their_queues_until_the_family_stops() {
  let mut stage = Stage::new();
  let parent = stage.top(stage.props(), "parent");
  let child = stage.child(&parent, stage.props(), "child").unwrap();
  let grandchild = stage.child(&child, stage.props(), "grandchild").unwrap();
  stage.expect_owners(&["/parent", "/parent/child", "/parent/child/grandchild"]);
  assert_eq!(stage.kept.left().len(), 3);

  stage.stop(&grandchild);
  assert_eq!(stage.kept.left().len(), 2, "only the queue of the grandchild goes");
  stage.stop(&parent);
  // The references outlive the actors, and the queues do not.
  assert_eq!(stage.kept.left(), NOBODY, "{parent} {child} {grandchild}");
}

#[test]
fn the_parts_of_a_pool_and_the_head_of_a_group_own_their_queues() {
  let mut stage = Stage::new();
  let pool = stage.props().with_router(RouterConfig::new(PoolKind::RoundRobin, 2));
  let top = stage.top(pool.clone(), "pool");
  stage.expect_owners(&["/pool", "/pool/$a", "/pool/$b"]);

  let parent = stage.top(stage.plain(), "parent");
  let below = stage.child(&parent, pool, "pool").unwrap();
  let mut owners = vec!["/pool", "/pool/$a", "/pool/$b", "/parent/pool", "/parent/pool/$a", "/parent/pool/$b"];
  stage.expect_owners(&owners);

  let group = GroupRouterConfig::new(GroupKind::Broadcast, vec!["/user/parent".to_string()]);
  let group = stage.child(&parent, stage.props().with_group_router(group), "group").unwrap();
  owners.push("/parent/group");
  stage.expect_owners(&owners);

  for router in [top, below, group] {
    stage.stop(&router);
  }
  stage.expect_nothing_left();
}

#[test]
fn a_test_actor_owns_the_queue_of_every_thread_that_sends_to_it() {
  let mut stage = Stage::new();
  let props = stage.props();
  let actor = TestActorRef::from_props_with_name(&mut stage.system, props, "test").unwrap();
  stage.expect_owners(&["/test"]);

  let (target, sender) = (actor.actor_ref(), stage.system.dead_letters());
  thread::spawn(move || target.tell("a word", sender)).join().unwrap();
  stage.expect_owners(&["/test", "/test"]);
  stage.expect_seen(&["test got a word"]);

  stage.stop(&actor.actor_ref());
  stage.expect_nothing_left();
}

#[test]
fn the_guardian_of_the_user_owns_its_queue_until_the_system_ends() {
  let (kept, rejecting) = (Arc::new(KeepingType::default()), Rejecting::default());
  let setup = setup(&kept, &rejecting);
  let guardian = Props::empty().with_mailbox(MAILBOX);
  let mut system = ActorSystem::with_guardian("Owners", Arc::new(ChannelBoundary::new()), setup, guardian);
  system.run_until_idle();
  assert_eq!((kept.owners(), kept.left().len()), (vec![String::new()], 1));

  drop(system.terminate());
  system.run_until_idle();
  drop(system);
  assert_eq!(kept.left(), NOBODY);
}

#[test]
fn a_balancing_team_gets_one_queue_that_nobody_owns() {
  let mut stage = Stage::new();
  for name in ["first", "second"] {
    stage.top(stage.plain().with_dispatcher(BALANCING), name);
  }
  stage.expect_owners(&["nobody"]);
}

#[test]
fn an_actor_that_fails_to_start_or_fails_later_lets_go_of_its_queue() {
  let mut stage = Stage::new();
  let parent = stage.top(stage.plain(), "parent");
  let broken = Props::new(|| -> Worker { panic!("no actor") }).with_mailbox(MAILBOX);
  let child = stage.child(&parent, broken, "broken").unwrap();
  stage.wait_until(|| child.is_terminated());
  stage.expect_nothing_left();

  let failing = stage.child(&parent, stage.props(), "failing").unwrap();
  failing.tell(Fail, stage.system.dead_letters());
  failing.tell("a word", stage.system.dead_letters());
  stage.expect_seen(&["failing got a word"]);
  assert_eq!(stage.kept.owners().len(), 2, "a restart keeps the mailbox (`dungeon/FaultHandling.scala`)");
  assert_eq!(stage.kept.left().len(), 1);
  stage.stop(&failing);
  stage.expect_nothing_left();
}

#[test]
fn a_creation_that_the_queue_refuses_leaves_nothing_behind() {
  let mut stage = Stage::new();
  let parent = stage.top(stage.plain(), "parent");
  stage.kept.before(|owner| assert_ne!(owner.path().name(), "refused", "no queue for it"));
  let refused = stage.child(&parent, stage.props(), "refused").unwrap_err();
  assert!(matches!(refused, ActorCreationError::Configuration(_)), "{refused:?}");

  // The head and the first routee have their queues when the second one gets none.
  let kept = Arc::clone(&stage.kept);
  let pool = stage.props().with_router(RouterConfig::new(PoolKind::RoundRobin, 3));
  kept.before(|owner| assert_ne!(owner.path().name(), "$b", "no queue for the second routee"));
  let refused = stage.child(&parent, pool, "pool").unwrap_err();
  assert!(matches!(refused, ActorCreationError::Configuration(_)), "{refused:?}");
  assert_eq!(kept.owners(), ["/parent/pool", "/parent/pool/$a"]);
  stage.expect_nothing_left();
}

#[test]
fn an_actor_whose_start_the_executor_rejects_lets_go_of_its_queue_with_its_parent() {
  let mut stage = Stage::new();
  let parent = stage.top(stage.plain(), "parent");
  stage.rejecting.0.store(true, Ordering::SeqCst);
  let rejected = stage.child(&parent, stage.props().with_dispatcher(REJECTING), "rejected").unwrap_err();
  assert!(matches!(rejected, ActorCreationError::RejectedExecution(_)), "{rejected:?}");
  stage.expect_owners(&["/parent/rejected"]);

  stage.rejecting.0.store(false, Ordering::SeqCst);
  stage.stop(&parent);
  stage.expect_nothing_left();
}

#[test]
fn the_end_of_the_system_lets_go_of_every_queue() {
  for is_graceful in [true, false] {
    let mut stage = Stage::new();
    let parent = stage.top(stage.props(), "parent");
    let child = stage.child(&parent, stage.props(), "child").unwrap();
    let pool = stage.child(&child, stage.props().with_router(RouterConfig::new(PoolKind::Random, 1)), "pool").unwrap();
    parent.tell("what still waits", child);
    let Stage { mut system, kept, .. } = stage;
    assert_eq!(kept.left().len(), 4);
    if is_graceful {
      drop(system.terminate());
      system.run_until_idle();
    } else {
      system.downgrade().abort();
    }
    drop(system);
    assert_eq!(kept.left(), NOBODY, "graceful: {is_graceful}, {pool}");
  }
}

/// The cell of a plain child has no mailbox while its mailbox type makes the queue, so a send
/// from there throws and the cell logs it (`actor/dungeon/Dispatch.scala:78-115,136-179`).
/// A top-level actor keeps the message in its `UnstartedCell` meanwhile
/// (`RepointableActorRef.scala:112-142,267-290`).
#[test]
fn a_message_that_the_mailbox_type_sends_to_a_plain_child_is_lost_and_logged() {
  let mut stage = Stage::new();
  let parent = stage.top(stage.plain(), "parent");
  let errors = Arc::new(Mutex::new(Vec::new()));
  let noted = Arc::clone(&errors);
  let subscriber = stage.system.function_ref("errors", move |_, message: Message| {
    noted
      .lock()
      .unwrap()
      .extend(message.downcast_ref::<Error>().and_then(|error| error.message().map(|text| text.to_string())));
  });
  stage.system.event_stream().subscribe(Some(subscriber), EventClass::of::<Error>());

  stage.kept.before(|owner| owner.tell("a word", owner.no_sender()));
  let child = stage.child(&parent, stage.props(), "child").unwrap();
  stage.wait_until(|| !errors.lock().unwrap().is_empty());
  assert_eq!(*errors.lock().unwrap(), ["swallowing exception during message send"]);
  child.tell("another word", stage.system.dead_letters());
  stage.expect_seen(&["child got another word"]);

  stage.top(stage.props(), "top");
  stage.expect_seen(&["child got another word", "top got a word"]);
}

/// Every router is a `RepointableActorRef`, also below an actor, so its `UnstartedCell`
/// keeps what it is sent until its start is over (`RepointableActorRef.scala:95-133,224-250`).
/// Then a message goes to the routees, and `GetRoutees` to the head.
#[test]
fn what_the_mailbox_type_sends_to_a_new_router_waits_until_the_router_has_started() {
  let mut stage = Stage::new();
  let parent = stage.top(stage.plain(), "parent");
  let target = stage.top(stage.plain(), "target");
  let counts = Arc::new(Mutex::new(Vec::new()));
  let noted = Arc::clone(&counts);
  let asker = stage.system.function_ref("asker", move |_, message: Message| {
    noted.lock().unwrap().extend(message.downcast_ref::<Routees>().map(|routees| routees.routees().len()));
  });
  stage.kept.before(move |owner| {
    if owner.path().name().starts_with("router") {
      owner.tell("a word", owner.no_sender());
      owner.tell(GetRoutees, asker.clone());
    }
  });

  let pool = stage.props().with_router(RouterConfig::new(PoolKind::RoundRobin, 1));
  let attached = stage
    .system
    .downgrade()
    .try_spawn_child(&parent, pool.clone(), Some("router-attached"), SupervisorStrategy::default_strategy())
    .unwrap();
  stage.expect_seen(&["$a got a word"]);
  let pool = stage.child(&parent, pool, "router-pool").unwrap();
  stage.expect_seen(&["$a got a word"; 2]);
  let group = GroupRouterConfig::new(GroupKind::RoundRobin, vec![target.path().to_string()]);
  let group = stage.child(&parent, stage.props().with_group_router(group), "router-group").unwrap();
  stage.expect_seen(&["$a got a word", "$a got a word", "target got a word"]);
  stage.wait_until(|| counts.lock().unwrap().len() == 3);
  assert_eq!(*counts.lock().unwrap(), [1; 3]);

  for router in [attached, pool, group] {
    stage.stop(&router);
  }
  stage.expect_nothing_left();
}

/// The first routee has its queue but no `Create` when the mailbox type makes the queue
/// of the second one. What it is sent then waits for its start.
#[test]
fn an_actor_that_has_its_queue_handles_nothing_before_it_is_created() {
  let mut stage = Stage::new();
  let parent = stage.top(stage.plain(), "parent");
  let first = Mutex::new(None::<ActorRef>);
  stage.kept.before(move |owner| match owner.path().name() {
    | "$a" => *first.lock().unwrap() = Some(owner.clone()),
    | "$b" => {
      let first = first.lock().unwrap().take().expect("the first routee comes first");
      first.tell("an early word", first.no_sender());
    },
    | _ => {},
  });
  let pool =
    stage.child(&parent, stage.props().with_router(RouterConfig::new(PoolKind::RoundRobin, 2)), "pool").unwrap();
  stage.expect_seen(&["$a got an early word"]);
  stage.stop(&pool);
  stage.expect_nothing_left();
}

#[test]
fn an_owner_that_only_its_queue_keeps_goes_with_the_queue() {
  let mut stage = Stage::new();
  let actor = stage.top(stage.props(), "alone");
  let weak = actor.downgrade();
  stage.system.stop(&actor);
  drop(actor);
  stage.expect_nothing_left();
  drop(stage);
  assert!(weak.upgrade().is_none(), "nothing keeps the reference");
}
