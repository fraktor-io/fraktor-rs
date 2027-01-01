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

//! Replays the walks of `../kernel/specs/interface/mailbox_type_owner_contract.qnt` on
//! real actor systems (#3553).
//!
//! The mailbox type holds its thread until the walk says how it ends, and so does the
//! queue with one sender, so a step finds the creation or the send still under way. The
//! rest of the system goes on meanwhile. A mark that goes with the queue shows whether
//! anything leads to it. The end of a walk stops what is left of it, and neither the
//! queue nor the reference may outlive the system.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::{
  cell::RefCell,
  collections::BTreeSet,
  io, mem,
  num::NonZeroUsize,
  rc::Rc,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Condvar, Mutex, Weak,
  },
  thread::{self, JoinHandle},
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
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props, Terminated,
  },
  dispatch::{
    message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
    DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  message::{Envelope, Message},
  routing::{
    management::{AddRoutee, GetRoutees, Routees},
    router_config::{GroupRouterConfig, PoolKind, RouterConfig},
    Resizer, Routee,
  },
};
use fraktor_actor_port::{
  sync::LockFactory, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};
use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/mailbox_type_owner_contract.qnt";
const MODULE: &str = "mailbox_type_owner_contract";
/// The random walks of a replay, and the steps of each.
const WALKS: (usize, usize) = (160, 9);
const MAILBOX: &str = "keeps-its-owner";
const BALANCING: &str = "balancing";
const REJECTING: &str = "rejecting";
const FIRST_RUN_ENDS: &str = "first-run-ends";
const TWO: NonZeroUsize = NonZeroUsize::MIN.saturating_add(1);
/// The name of the actor that a walk is about.
const SUBJECT: &str = "subject";
/// The actor that handles what a router gets.
const ROUTEE: &str = "routee";
/// The first routee that a pool makes.
const FIRST: &str = "$a";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Way {
  Child,
  TopLevel,
  Member,
  Router,
  Pool,
  TopLevelPool,
}

impl Way {
  fn is_top_level(self) -> bool {
    matches!(self, Self::TopLevel | Self::TopLevelPool)
  }

  fn is_pool(self) -> bool {
    matches!(self, Self::Pool | Self::TopLevelPool)
  }

  fn is_router(self) -> bool {
    self == Self::Router || self.is_pool()
  }
}

/// What the actor is sent before its start.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Sent {
  Word,
  Add,
  Ask,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum End {
  ByItself,
  WithItsParent,
  WithTheSystem,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Given {
  #[default]
  NotAsked,
  WithActorAndSystem,
  WithNothing,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum Outcome {
  #[default]
  NoAnswer,
  Returned,
  Threw,
}

/// The fields of the model that a user can see.
#[derive(Clone, Debug, Deserialize)]
struct Seen {
  reference: bool,
  asked: Given,
  answer: Outcome,
  queue: bool,
  made: usize,
  got: usize,
  routees: usize,
  answers: Vec<usize>,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("reference", self.reference.to_string()),
      ("asked", format!("{:?}", self.asked)),
      ("answer", format!("{:?}", self.answer)),
      ("queue", self.queue.to_string()),
      ("made", self.made.to_string()),
      ("got", self.got.to_string()),
      ("routees", self.routees.to_string()),
      ("answers", format!("{:?}", self.answers)),
    ]
  }
}

/// What the walk tells the mailbox type to do.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Word {
  MakeQueue,
  Throw,
}

/// What the threads of the system and the walk tell each other.
#[derive(Default)]
struct Facts {
  asked: Given,
  /// The mailbox type was asked for the first routee of a pool.
  is_preparing: bool,
  /// The actor that the mailbox type was given, or that was returned to its caller.
  subject: Option<ActorRef>,
  word: Option<Word>,
  answer: Outcome,
  made: usize,
  /// Goes with the queue.
  mark: Weak<()>,
  holds_next_sender: bool,
  is_sender_inside: bool,
  may_sender_leave: bool,
  got: usize,
  /// How many routees a router has said that it has, for each question of the walk.
  answers: Vec<usize>,
  /// The routees of a router at rest, as it has said to the replay itself.
  routees: Option<Vec<Routee>>,
  probed: usize,
  watched: usize,
  ended: BTreeSet<String>,
}

/// How long the walk and the threads of the system wait for each other.
fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

#[derive(Default)]
struct Board {
  facts: Mutex<Facts>,
  changed: Condvar,
}

impl Board {
  fn change<T>(&self, change: impl FnOnce(&mut Facts) -> T) -> T {
    let changed = change(&mut self.facts.lock().unwrap());
    self.changed.notify_all();
    changed
  }

  /// Holds a thread of the system until the walk has said what `word` looks for.
  fn hold<T>(&self, word: impl Fn(&mut Facts) -> Option<T>) -> T {
    let limit = Instant::now() + limit();
    let mut facts = self.facts.lock().unwrap();
    loop {
      if let Some(said) = word(&mut facts) {
        return said;
      }
      let left = limit.checked_duration_since(Instant::now()).expect("the walk goes on");
      facts = self.changed.wait_timeout(facts, left).unwrap().0;
    }
  }
}

/// Holds each creation until the walk has decided how it ends. The queue keeps its owner, as
/// `CustomMailboxSpec.MyMailbox` does (`MailboxConfigSpec.scala:239-250`).
struct HoldingType(Arc<Board>);

impl MessageQueueFactory for HoldingType {
  fn create_queue(
    &self,
    owner: Option<&ActorRef>,
    system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let asked = match (owner, system.map(|system| system.event_stream().is_some())) {
      | (Some(_), Some(true)) => Given::WithActorAndSystem,
      | (None, None) => Given::WithNothing,
      | (owner, system) => panic!("{owner:?} comes with a system that runs: {system:?}"),
    };
    let is_routee = owner.is_some_and(|owner| owner.path().parent().name() == SUBJECT);
    if is_routee {
      // The resizer makes the later routees of a pool, whose head runs then.
      if owner.is_some_and(|owner| owner.path().name() == FIRST) {
        self.0.change(|facts| facts.is_preparing = true);
        assert_eq!(self.0.hold(|facts| facts.word.take()), Word::MakeQueue, "the mailbox type throws");
      }
      return Arc::new(UnboundedQueue::new(locks));
    }
    self.0.change(|facts| {
      facts.asked = asked;
      facts.subject = facts.subject.take().or_else(|| owner.cloned());
    });
    assert_eq!(self.0.hold(|facts| facts.word.take()), Word::MakeQueue, "the mailbox type throws");
    let mark = Arc::new(());
    self.0.change(|facts| {
      facts.made += 1;
      facts.mark = Arc::downgrade(&mark);
    });
    Arc::new(Keeping {
      _owner: owner.cloned(),
      _mark: mark,
      board: Arc::downgrade(&self.0),
      inner: UnboundedQueue::new(locks),
    })
  }
}

struct Keeping {
  _owner: Option<ActorRef>,
  _mark: Arc<()>,
  // A team queue has no owner. The sender controls must not give it a member through the board.
  board: Weak<Board>,
  inner: UnboundedQueue,
}

impl MessageQueue for Keeping {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let board = self.board.upgrade().expect("the walk owns the board");
    if board.change(|facts| mem::take(&mut facts.holds_next_sender)) {
      board.change(|facts| facts.is_sender_inside = true);
      board.hold(|facts| mem::take(&mut facts.may_sender_leave).then_some(()));
      board.change(|facts| facts.is_sender_inside = false);
    }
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

/// Rejects every task while its switch is on.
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
    let pool = ThreadPoolExecutorFactory::new(NonZeroUsize::MIN);
    Box::new(RejectingExecutor(pool.create(name), Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Returns from the hand-over of its first task only once that has run.
///
/// So the first run of a router's head is over before its start hands on what has waited, and
/// cannot take a stop that the start has forgotten. Without this only a slow start shows that.
struct FirstRunEnds;

struct FirstRunEndsExecutor(Box<dyn DispatcherExecutor>, AtomicBool);

impl DispatcherExecutor for FirstRunEndsExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.1.swap(true, Ordering::SeqCst) {
      return self.0.execute(task);
    }
    thread::spawn(move || task.run()).join().expect("the first run returns");
    Ok(())
  }

  fn shutdown(&self) {
    self.0.shutdown();
  }
}

impl DispatcherExecutorFactory for FirstRunEnds {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let pool = ThreadPoolExecutorFactory::new(NonZeroUsize::MIN);
    Box::new(FirstRunEndsExecutor(pool.create(name), AtomicBool::new(false)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Adds a routee for the first message that a pool routes.
struct GrowsOnFirstMessage;

impl Resizer for GrowsOnFirstMessage {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    Ok(message_counter == 1)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    Ok(1)
  }
}

/// A message that counts.
struct Plain;

/// Lets the actor fail, so that its parent restarts it.
struct Fail;

/// What the actor answers once it has handled everything before it.
struct Probe;

/// Lets an actor create the subject of the walk.
struct Create(Props);

/// Lets an actor note the end of another one.
struct Watch(ActorRef);

struct Player(Arc<Board>);

impl Actor for Player {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let board = &self.0;
    if message.is::<Plain>() {
      board.change(|facts| facts.got += 1);
    } else if message.is::<Fail>() {
      return Err(ActorError::message("the actor fails"));
    } else if message.is::<Probe>() {
      board.change(|facts| facts.probed += 1);
    } else if let Some(Create(props)) = message.downcast_ref::<Create>() {
      let created = context.actor_of(props.clone(), SUBJECT);
      board.change(|facts| match created {
        | Ok(created) => (facts.answer, facts.subject) = (Outcome::Returned, Some(created)),
        | Err(_) => facts.answer = Outcome::Threw,
      });
    } else if let Some(Watch(target)) = message.downcast_ref::<Watch>() {
      context.watch(target).expect("the first watch of its target");
      board.change(|facts| facts.watched += 1);
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      board.change(|facts| facts.ended.insert(terminated.target().path().to_string()));
    }
    Ok(())
  }
}

struct Stage {
  system: ActorSystem,
  board: Arc<Board>,
  rejecting: Rejecting,
  parent: ActorRef,
  watcher: ActorRef,
  routee: ActorRef,
  /// Notes the answers to the questions of the walk.
  asker: ActorRef,
  /// Notes the routees for the replay itself.
  counter: ActorRef,
  way: Way,
  /// What the walk has sent before the start, and whether the pool had its queue by then.
  early: Vec<(Sent, bool)>,
  is_stopping: bool,
  is_started: bool,
  sender: Option<JoinHandle<()>>,
}

impl Stage {
  fn new() -> Self {
    let (board, rejecting) = (Arc::<Board>::default(), Rejecting::default());
    let kind = || MailboxKind::Custom(Arc::new(HoldingType(Arc::clone(&board))), MailboxSemantics::Unbounded);
    let mut settings = DispatchSettings::new();
    settings.set_mailbox_kind(MAILBOX, kind()).set_dispatcher_mailbox_kind(BALANCING, kind());
    let dispatchers =
      Dispatchers::new(vec![DispatcherConfig { id: BALANCING.to_string(), kind: DispatcherKind::Balancing }])
        .with_executor(REJECTING, Arc::new(rejecting.clone()), Throughput::new(5))
        .with_executor(FIRST_RUN_ENDS, Arc::new(FirstRunEnds), Throughput::new(5))
        // The parent and the guardian wait for the mailbox type on threads of their own, not on
        // that of the walk.
        .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ThreadPoolExecutorFactory::new(TWO)), Throughput::new(5))
        .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(ThreadPoolExecutorFactory::new(TWO)), Throughput::new(5));
    let setup =
      ActorSystemSetup::empty().with_setup(settings).with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("MailboxTypeOwner", Arc::new(ChannelBoundary::new()), setup);
    let mut player = |name| {
      let board = Arc::clone(&board);
      system.try_actor_of(Props::new(move || Player(Arc::clone(&board))), Some(name)).expect("the name is free")
    };
    let (parent, watcher, routee) = (player("parent"), player("watcher"), player(ROUTEE));
    let noted = Arc::clone(&board);
    let asker = system.function_ref("asker", move |_, message: Message| {
      let routees = message.downcast_ref::<Routees>().map(|routees| routees.routees().len());
      noted.change(|facts| facts.answers.extend(routees));
    });
    let noted = Arc::clone(&board);
    let counter = system.function_ref("counter", move |_, message: Message| {
      let routees = message.downcast_ref::<Routees>().map(|routees| routees.routees().to_vec());
      noted.change(|facts| facts.routees = routees);
    });
    let mut stage = Self {
      system,
      board,
      rejecting,
      parent,
      watcher,
      routee,
      asker,
      counter,
      way: Way::Child,
      early: Vec::new(),
      is_stopping: false,
      is_started: false,
      sender: None,
    };
    let parent = stage.parent.clone();
    stage.watch(&parent);
    stage
  }

  /// Waits until the threads have shown what `shown` looks for.
  fn wait_until(&mut self, what: &str, shown: impl Fn(&Facts) -> bool) {
    let limit = Instant::now() + limit();
    loop {
      self.system.run_until_idle();
      let facts = self.board.facts.lock().unwrap();
      if shown(&facts) {
        return;
      }
      assert!(Instant::now() < limit, "the threads have not shown {what}");
      let pause = TestTimeFactor::from_env().dilated(Duration::from_millis(1));
      drop(self.board.changed.wait_timeout(facts, pause).unwrap());
    }
  }

  fn tell<M: Send + Sync + 'static>(&self, target: &ActorRef, message: M) {
    target.tell(message, self.system.dead_letters());
  }

  fn subject(&self) -> ActorRef {
    self.board.facts.lock().unwrap().subject.clone().expect("the actor has a reference")
  }

  fn watch(&mut self, target: &ActorRef) {
    let watched = self.board.facts.lock().unwrap().watched;
    self.tell(&self.watcher, Watch(target.clone()));
    self.wait_until("the watch", |facts| facts.watched > watched);
  }

  fn create(&mut self, way: Way) {
    self.way = way;
    let board = Arc::clone(&self.board);
    let props = Props::new(move || Player(Arc::clone(&board)));
    match way {
      | Way::Child => {
        self.tell(&self.parent, Create(props.with_mailbox(MAILBOX).with_dispatcher(REJECTING)));
      },
      | Way::Member => self.tell(&self.parent, Create(props.with_dispatcher(BALANCING))),
      | Way::Router => {
        let router = GroupRouterConfig::new(GroupKind::RoundRobin, vec![self.routee.path().to_string()])
          .with_router_dispatcher(FIRST_RUN_ENDS);
        self.tell(&self.parent, Create(props.with_mailbox(MAILBOX).with_group_router(router)));
      },
      | Way::Pool => self.tell(&self.parent, Create(Self::pool(props))),
      | Way::TopLevel | Way::TopLevelPool => {
        let props = if way.is_pool() { Self::pool(props) } else { props.with_mailbox(MAILBOX) };
        let created = self.system.try_actor_of(props, Some(SUBJECT)).expect("the name is free");
        self.board.change(|facts| {
          facts.subject = Some(created);
          facts.answer = Outcome::Returned;
        });
      },
    }
    self.wait_until("the mailbox type at work", |facts| facts.asked != Given::NotAsked);
  }

  fn pool(props: Props) -> Props {
    let router = RouterConfig::new(PoolKind::RoundRobin, 1)
      .with_resizer(GrowsOnFirstMessage)
      .with_router_dispatcher(FIRST_RUN_ENDS);
    props.with_mailbox(MAILBOX).with_router(router)
  }

  fn send_early(&mut self, sent: Sent) {
    let subject = self.subject();
    let is_preparing = self.board.facts.lock().unwrap().is_preparing;
    self.early.push((sent, is_preparing));
    match sent {
      | Sent::Word => self.tell(&subject, Plain),
      | Sent::Add => self.tell(&subject, AddRoutee::new(Routee::ActorRef(self.routee.clone()))),
      | Sent::Ask => subject.tell(GetRoutees, self.asker.clone()),
    }
  }

  /// A question came once the pool had its queue, behind a change that came before.
  fn has_a_late_question(&self) -> bool {
    self.early.iter().any(|(sent, is_preparing)| *sent != Sent::Ask && !is_preparing)
      && self.early.contains(&(Sent::Ask, true))
  }

  fn stop_early(&mut self) {
    let subject = self.subject();
    self.watch(&subject);
    self.system.stop(&subject);
    self.is_stopping = true;
  }

  /// Lets the mailbox type end as `word` says, and waits for the answer to the caller.
  fn say(&mut self, word: Word) {
    self.board.change(|facts| facts.word = Some(word));
    self.wait_until("the answer", |facts| facts.answer != Outcome::NoAnswer);
  }

  /// Waits until the actor has handled all that it was sent.
  ///
  /// A router answers for itself, and then each of its routees does.
  fn probe(&mut self) {
    let subject = self.subject();
    let targets = if self.way.is_router() {
      self.board.change(|facts| facts.routees = None);
      subject.tell(GetRoutees, self.counter.clone());
      self.wait_until("the routees of the router", |facts| facts.routees.is_some());
      let routees = self.board.facts.lock().unwrap().routees.clone().unwrap_or_default();
      let target = |routee: &Routee| match routee {
        | Routee::ActorRef(routee) => routee.clone(),
        // The one path of the group.
        | _ => self.routee.clone(),
      };
      routees.iter().map(target).collect()
    } else {
      vec![subject]
    };
    let probed = self.board.facts.lock().unwrap().probed + targets.len();
    targets.iter().for_each(|target| self.tell(target, Probe));
    self.wait_until("the answer of the actor", |facts| facts.probed >= probed);
  }

  fn make_queue(&mut self) {
    if self.way.is_pool() {
      self.board.change(|facts| facts.word = Some(Word::MakeQueue));
      return self.wait_until("the mailbox type at work for the routee", |facts| facts.is_preparing);
    }
    self.start();
  }

  /// Lets the mailbox type return the last queue that the actor needs, and the actor start.
  fn start(&mut self) {
    self.say(Word::MakeQueue);
    self.is_started = true;
    let subject = self.subject();
    if self.is_stopping {
      let path = subject.path().to_string();
      return self.wait_until("the end of the router", |facts| facts.ended.contains(&path));
    }
    self.probe();
    self.watch(&subject);
  }

  fn strand(&mut self) {
    self.rejecting.0.store(true, Ordering::SeqCst);
    self.say(Word::MakeQueue);
    self.rejecting.0.store(false, Ordering::SeqCst);
  }

  fn refuse(&mut self) {
    self.say(Word::Throw);
    if self.way.is_top_level() {
      let subject = self.subject();
      self.wait_until("the end of an actor without a queue", |_| subject.is_terminated());
    }
  }

  fn enter(&mut self) {
    let (subject, sender) = (self.subject(), self.system.dead_letters());
    self.board.change(|facts| facts.holds_next_sender = true);
    self.sender = Some(thread::spawn(move || subject.tell(Plain, sender)));
    self.wait_until("a sender in the queue", |facts| facts.is_sender_inside);
  }

  fn leave(&mut self) {
    self.board.change(|facts| facts.may_sender_leave = true);
    self.sender.take().expect("a sender is in the queue").join().expect("the send returns");
    if !self.subject().is_terminated() {
      self.probe();
    }
  }

  fn close(&mut self, end: End) {
    let ends = match end {
      | End::ByItself => self.subject(),
      | End::WithItsParent => self.parent.clone(),
      | End::WithTheSystem => return self.terminate(),
    };
    self.system.stop(&ends);
    let path = ends.path().to_string();
    self.wait_until("the end of the actor", |facts| facts.ended.contains(&path));
    self.board.change(|facts| facts.routees = None);
  }

  fn terminate(&mut self) {
    drop(self.system.terminate());
    let terminated = self.system.when_terminated();
    self.wait_until("the end of the system", |_| terminated.is_completed());
    self.board.change(|facts| facts.routees = None);
  }

  fn seen(&self) -> Seen {
    let facts = self.board.facts.lock().unwrap();
    Seen {
      reference: facts.subject.as_ref().is_some_and(|subject| subject.path().name() == SUBJECT),
      asked: facts.asked,
      answer: facts.answer,
      queue: facts.mark.strong_count() > 0,
      made: facts.made,
      got: facts.got,
      routees: facts.routees.as_ref().map_or(0, Vec::len),
      answers: facts.answers.clone(),
    }
  }

  /// Ends what the walk has left under way and then the system. Nothing outlives it.
  fn end(mut self) {
    let is_held = |facts: &Facts| facts.asked != Given::NotAsked && facts.made == 0;
    if is_held(&self.board.facts.lock().unwrap()) && !self.is_refused() {
      self.make_queue();
    }
    let is_preparing = self.board.facts.lock().unwrap().is_preparing;
    if is_preparing && !self.is_started && !self.is_refused() {
      self.start();
    }
    if self.sender.is_some() {
      self.board.change(|facts| facts.may_sender_leave = true);
      self.sender.take().map(JoinHandle::join);
    }
    self.terminate();
    let Self { system, board, parent, watcher, routee, asker, counter, .. } = self;
    drop((system, parent, watcher, routee, asker, counter));
    // Taking the actor out of the factory's board would break a cycle through its mailbox.
    let (subject, mark) = {
      let facts = board.facts.lock().unwrap();
      (facts.subject.as_ref().map(ActorRef::downgrade), facts.mark.clone())
    };
    drop(board);
    // The thread that ran an actor last may not have returned from that run yet.
    let limit = Instant::now() + limit();
    let is_gone = || mark.strong_count() == 0 && subject.as_ref().is_none_or(|subject| subject.upgrade().is_none());
    while !is_gone() && Instant::now() < limit {
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
    }
    assert_eq!(mark.strong_count(), 0, "the queue outlives the system");
    assert!(subject.is_none_or(|subject| subject.upgrade().is_none()), "the reference outlives the system");
  }

  fn is_refused(&self) -> bool {
    self.board.facts.lock().unwrap().answer == Outcome::Threw
      || (self.way.is_top_level() && self.subject().is_terminated())
  }
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

/// The steps that were compared, each with how the actor was created.
type Taken = Rc<RefCell<BTreeSet<String>>>;

struct OwnerDriver {
  trail: Rc<RefCell<Trail>>,
  taken: Taken,
  stage: Option<Stage>,
}

impl OwnerDriver {
  fn apply(stage: &mut Stage, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "create" | "createAs" => stage.create(pick(step, "way")?),
      | "mutantOwnerIsMissing" | "mutantQueueComesFirst" => stage.create(Way::Child),
      | "mutantTeamGetsAnOwner" => stage.create(Way::Member),
      | "sendEarly" | "sendThisEarly" => stage.send_early(pick(step, "sent")?),
      | "stopEarly" => stage.stop_early(),
      | "startPool"
      | "mutantQuestionOvertakesTheBacklog"
      | "mutantQuestionOvertakesTheResize"
      | "mutantEarlyStopIsLost" => stage.start(),
      | "makeQueue" | "mutantEarlyMessageIsLost" | "mutantRouterLosesAnEarlyMessage" => stage.make_queue(),
      | "makeQueueAndStrand" => stage.strand(),
      | "refuseQueue" | "refuseRoutee" => stage.refuse(),
      | "send" => {
        stage.tell(&stage.subject(), Plain);
        stage.probe();
      },
      | "enterQueue" => stage.enter(),
      | "leaveQueue" => stage.leave(),
      | "restart" => {
        stage.tell(&stage.subject(), Fail);
        stage.probe();
      },
      | "close" => stage.close(pick(step, "end")?),
      | "mutantQueueOutlivesTheActor" | "mutantQueueGoesUnderASender" => stage.close(End::ByItself),
      | "rest" => {},
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }
}

impl Drop for OwnerDriver {
  fn drop(&mut self) {
    if let Some(stage) = self.stage.take().filter(|_| !thread::panicking()) {
      stage.end();
    }
  }
}

impl ReplayDriver for OwnerDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["state"], ..DriverConfig::default() })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    if action == "init" {
      if let Some(stage) = self.stage.replace(Stage::new()) {
        stage.end();
      }
      return Ok(());
    }
    let stage = self.stage.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Self::apply(stage, step)?;
    let mut taken = self.taken.borrow_mut();
    taken.insert(format!("{action} {:?}", stage.way));
    if action == "startPool" && stage.has_a_late_question() {
      taken.insert(format!("startPool {:?} with a late question", stage.way));
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let stage = self.stage.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(stage.seen(), &self.trail))
  }
}

impl State<OwnerDriver> for Compared<Seen> {
  fn from_driver(driver: &OwnerDriver) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for OwnerDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks that take the steps of `step`. Returns the steps that were compared,
/// and where the systems leave the model.
fn replay(step: &str, mode: ReplayMode) -> (BTreeSet<String>, Differences) {
  let (trail, taken) = (Rc::<RefCell<Trail>>::default(), Taken::default());
  let driver = OwnerDriver { trail: Rc::clone(&trail), taken: Rc::clone(&taken), stage: None };
  let config = Config {
    test_name: format!("{MODULE}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODULE.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(WALKS.0),
      max_steps: Some(WALKS.1),
      seed: "0x3553".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps, differences) = trail.borrow().outcome();
  assert_eq!(steps, WALKS.0 * (WALKS.1 + 1), "{step}: every step of every walk is replayed");
  (taken.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let mut taken = BTreeSet::new();
  for walk in ["step", "stepOfAStartingPool"] {
    let (steps, differences) = replay(walk, mode);
    assert!(differences.is_empty(), "{walk}: the systems leave the model: {differences:#?}");
    taken.extend(steps);
  }
  let of_every_way = ["create", "makeQueue", "refuseQueue", "send", "close"];
  let of_an_own_queue = ["enterQueue", "leaveQueue", "restart"];
  let of_a_pool = ["create", "sendEarly", "stopEarly", "makeQueue", "refuseQueue", "startPool", "send", "close"];
  let mut expected: BTreeSet<_> = ["Child", "TopLevel", "Member"]
    .iter()
    .flat_map(|way| of_every_way.iter().chain(&of_an_own_queue).map(move |action| format!("{action} {way}")))
    .chain(of_every_way.map(|action| format!("{action} Router")))
    .collect();
  expected.extend(["Child", "TopLevel", "Router"].map(|way| format!("sendEarly {way}")));
  expected.extend(["Pool", "TopLevelPool"].iter().flat_map(|way| of_a_pool.map(|action| format!("{action} {way}"))));
  expected.extend(["Pool", "TopLevelPool"].map(|way| format!("startPool {way} with a late question")));
  expected.extend(["stopEarly Router", "makeQueueAndStrand Child", "refuseRoutee Pool"].map(str::to_owned));
  let missing: Vec<_> = expected.difference(&taken).collect();
  assert!(missing.is_empty(), "no walk takes {missing:?}");
}

/// Each broken step parts from the systems at its own action alone, in the fields that it
/// breaks: a field, its value in the model, and its value in the system.
fn assert_rejects_each_mutant(mode: ReplayMode) {
  let (given, nothing) = ("WithActorAndSystem", "WithNothing");
  for (walk, action, found) in [
    ("mutantStepOwnerIsMissing", "mutantOwnerIsMissing", &[("asked", nothing, given)][..]),
    ("mutantStepTeamGetsAnOwner", "mutantTeamGetsAnOwner", &[("asked", given, nothing)]),
    (
      "mutantStepQueueComesFirst",
      "mutantQueueComesFirst",
      &[("reference", "false", "true"), ("asked", nothing, given), ("queue", "true", "false"), ("made", "1", "0")],
    ),
    ("mutantStepQueueOutlivesTheActor", "mutantQueueOutlivesTheActor", &[("queue", "true", "false")]),
    ("mutantStepQueueGoesUnderASender", "mutantQueueGoesUnderASender", &[("queue", "false", "true")]),
    ("mutantStepEarlyMessageIsLost", "mutantEarlyMessageIsLost", &[("got", "0", "1")]),
    ("mutantStepRouterLosesAnEarlyMessage", "mutantRouterLosesAnEarlyMessage", &[("got", "0", "1")]),
    ("mutantStepQuestionOvertakesTheBacklog", "mutantQuestionOvertakesTheBacklog", &[("answers", "[1]", "[2]")]),
    ("mutantStepQuestionOvertakesTheResize", "mutantQuestionOvertakesTheResize", &[("answers", "[1]", "[2]")]),
    ("mutantStepEarlyStopIsLost", "mutantEarlyStopIsLost", &[("queue", "true", "false"), ("routees", "1", "0")]),
  ] {
    let differences = replay(walk, mode).1;
    let expected = differences_after(action, found);
    assert_eq!(differences, expected, "{walk}: the action and the fields in which the systems differ");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_type_owner_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn mailbox_type_owner_rejects_each_mutant() {
  assert_rejects_each_mutant(mode_of_the_run());
}

#[test]
fn mailbox_type_owner_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn mailbox_type_owner_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(ReplayMode::Cache);
}
