// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `../kernel/specs/interface/attached_start_order_contract.qnt` on a pool, a group and single
//! actors of a real actor system (#3969, #4033, #4034, #4035). The router of the model is a pool in one
//! replay and a group in another.
//!
//! The default dispatcher runs each task on the thread that hands it over. The thread of the guardian
//! stops behind each task until the next step, so the start stands still in every state of the model.
//! The actor in front of the target holds the guardian until the model turns to the target.
//!
//! The first run of a start is the one of an actor alone, or of the first routee of a pool. A group starts
//! no routee, so the guardian stops as it gives the dispatcher of the head the first run of the head. That
//! run begins behind the step `endFirstRun`.
//!
//! A system message is the `Watch` of a new watcher. The head of the router, or the actor alone, reports that
//! it has handled it. An actor alone does so in a task of the default dispatcher, which does not count.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::any::type_name;
use std::cell::RefCell;
use std::collections::{BTreeSet, HashSet};
use std::io;
use std::mem;
use std::num::NonZeroUsize;
use std::path::Path;
use std::rc::Rc;
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::{
  DebugSettings, LoggingSettings, UnstartedPushTimeout,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::deploy::GroupKind;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{
  DispatchSettings, MailboxDefinition, MailboxKind, MailboxSemantics, PushTimeout,
};
use fraktor_actor_kernel::kernel::actor::logging::{Debug as DebugEvent, Error, LogEvent, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{
  ClassifiedEnvelope, MessagePriority, MessageQueue, MessageQueueFactory, PriorityQueue,
};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, SystemMessage, Throughput, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::routing::router_config::{GroupRouterConfig, PoolKind, RouterConfig};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::runner::{run_test, Config, RunConfig};
use quint_connect::{Config as DriverConfig, Driver, Result as ReplayResult, State, Step};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

/// Longer than any step takes.
const LIMIT: Duration = Duration::from_secs(10);
/// The name of the router or the actor alone, and how the names of its watchers begin.
const TARGET: &str = "target";
const WATCHER: &str = "watcher";
/// The name of the routee of a group.
const ROUTEE: &str = "routee";
/// The dispatcher of the head of a group.
const HEAD_DISPATCHER: &str = "head-dispatcher";
/// A mailbox with room for one message, in which nobody waits for more.
const ROOM_FOR_ONE: &str = "room-for-one";
/// A mailbox of the user, whose queue throws for a [`Msg::Unqueueable`].
const THROWS: &str = "throws";
/// How long a sender has to return before it counts as one that waits.
const WAITS_BEHIND: Duration = Duration::from_millis(20);

/// Whom the senders of the model send to.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum ModelTarget {
  Router,
  Alone,
  AloneWithRoomForOne,
}

impl ModelTarget {
  /// Returns what stands for this target in a replay whose router is `router`.
  fn with_router(self, router: Target) -> Target {
    match self {
      | Self::Router => router,
      | Self::Alone => Target::Alone,
      | Self::AloneWithRoomForOne => Target::AloneWithRoomForOne,
    }
  }
}

/// Whom the senders send to.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
enum Target {
  /// A router. Its start makes its routee, whose first run is the one of the model.
  #[default]
  Pool,
  /// A router. Its routee runs already. The first run of its head is the one of the model.
  Group,
  Alone,
  AloneWithRoomForOne,
}

#[derive(Default)]
struct Progress {
  /// The thread that starts the target. Tasks of other threads than this one and `senders` belong to other actors.
  guardian: Option<ThreadId>,
  senders: HashSet<ThreadId>,
  /// Whether the next task is for the `Watch` that the head of a pool sends its first actor
  /// (`RoutedActorCell.scala:69-73`). The model has only the system messages that are sent to the pool.
  watch_is_next: bool,
  /// Whether the next task of the guardian is the one of the actor that has held it.
  hold_is_next: bool,
  may_begin: bool,
  /// The start of the target is at its first run.
  has_begun: bool,
  may_create: bool,
  /// The thread of each message that the actor has handled.
  handled_on: Vec<ThreadId>,
  by_guardian: usize,
  by_sender: usize,
  /// The thread of each watcher that the head of the router, or the actor alone, has reported.
  system_on: Vec<ThreadId>,
  dead: usize,
  /// How many warnings about a dropped message have come, each no later than its dead letter.
  warned: usize,
  /// How many errors tell of a queue that has thrown.
  swallowed: usize,
  /// How often the guardian has stopped behind a task. The first task is the first run.
  stops: usize,
  /// How often the guardian may go on.
  steps: usize,
  /// The guardian has turned to its next message.
  start_is_over: bool,
}

#[derive(Default)]
struct Shared {
  progress: Mutex<Progress>,
  changed: Condvar,
}

/// What the actor alone has handled, messages and system messages, on the thread that asks.
#[derive(Clone, Copy, PartialEq)]
struct Handled(usize, usize);

impl Handled {
  /// Returns whether system messages have come since `before`, and nothing else. A task that
  /// handles nothing at all is one too many, and counts.
  fn is_only_system_messages_behind(self, before: Self) -> bool {
    self.0 == before.0 && self.1 > before.1
  }
}

impl Shared {
  /// Returns what `thread` has handled, or `None` while its next task is the one that creates
  /// the actor.
  fn handled_by(&self, thread: ThreadId) -> Option<Handled> {
    let progress = self.progress.lock().unwrap();
    let count = |by: &[ThreadId]| by.iter().filter(|by| **by == thread).count();
    (progress.stops > 0).then(|| Handled(count(&progress.handled_on), count(&progress.system_on)))
  }

  fn change(&self, change: impl FnOnce(&mut Progress)) {
    change(&mut self.progress.lock().unwrap());
    self.changed.notify_all();
  }

  fn wait_until(&self, reached: impl Fn(&Progress) -> bool) {
    drop(self.changed.wait_while(self.progress.lock().unwrap(), |progress| !reached(progress)).unwrap());
  }

  /// Waits as long as a step may take, and returns whether `reached` holds.
  fn wait_for(&self, reached: impl Fn(&Progress) -> bool) -> bool {
    let limit = TestTimeFactor::from_env().dilated(LIMIT);
    let waited = self.changed.wait_timeout_while(self.progress.lock().unwrap(), limit, |progress| !reached(progress));
    !waited.unwrap().1.timed_out()
  }

  /// Holds the guardian in front of the first run of the start.
  fn hold_the_first_run(&self) {
    self.change(|progress| progress.has_begun = true);
    self.wait_until(|progress| progress.may_create);
  }
}

struct StopsTheGuardian(Arc<Shared>);

impl TaskExecutor for StopsTheGuardian {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    let own = thread::current().id();
    let before = self.0.handled_by(own);
    task();
    if before.zip(self.0.handled_by(own)).is_some_and(|(before, after)| after.is_only_system_messages_behind(before)) {
      return Ok(());
    }
    let is_guardian = {
      let mut progress = self.0.progress.lock().unwrap();
      let is_guardian = progress.guardian == Some(own);
      if is_guardian && mem::take(&mut progress.hold_is_next) {
        return Ok(());
      }
      if is_guardian && progress.stops == 1 && mem::take(&mut progress.watch_is_next) {
        return Ok(());
      }
      progress.by_guardian += usize::from(is_guardian && progress.stops > 0);
      progress.stops += usize::from(is_guardian);
      progress.by_sender += usize::from(progress.senders.contains(&own));
      is_guardian
    };
    self.0.changed.notify_all();
    if !is_guardian {
      return Ok(());
    }
    self.0.wait_until(|progress| progress.steps >= progress.stops);
    Ok(())
  }
}

/// The dispatcher of the head of a group. The guardian stops as it hands the first run over.
struct StopsAtTheHead(Arc<Shared>);

impl DispatcherExecutorFactory for StopsAtTheHead {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let threads = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("one thread"));
    Box::new(HeadExecutor { threads: threads.create(name), shared: Arc::clone(&self.0) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

struct HeadExecutor {
  threads: Box<dyn DispatcherExecutor>,
  shared: Arc<Shared>,
}

impl DispatcherExecutor for HeadExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let is_first = !self.shared.progress.lock().unwrap().has_begun;
    if is_first {
      self.shared.hold_the_first_run();
      self.shared.change(|progress| progress.stops = 1);
      self.shared.wait_until(|progress| progress.steps >= 1);
    }
    self.threads.execute(task)
  }

  fn shutdown(&self) {
    self.threads.shutdown();
  }
}

#[derive(Clone, Copy)]
enum Msg {
  Plain,
  Echo,
  Unqueueable,
  System,
}

/// A queue that throws for each message of the priority [`NO_PLACE`].
struct ThrowsForSome(PriorityQueue);

const NO_PLACE: MessagePriority = MessagePriority::new(1);

fn rank(message: &Message) -> MessagePriority {
  match message.downcast_ref() {
    | Some(Msg::Unqueueable) => NO_PLACE,
    | _ => MessagePriority::new(0),
  }
}

impl MessageQueue for ThrowsForSome {
  fn classify(&self, envelope: Envelope) -> ClassifiedEnvelope {
    self.0.classify(envelope)
  }

  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    assert!(envelope.priority() != NO_PLACE, "no place in the queue");
    self.0.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    self.0.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.0.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.0.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.0.drain()
  }
}

struct ThrowsForSomeFactory;

impl MessageQueueFactory for ThrowsForSomeFactory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(ThrowsForSome(PriorityQueue::new(rank, true, locks)))
  }
}

/// The routee, which sends itself a message by way of the router, or the actor alone.
struct Counter {
  shared: Arc<Shared>,
  target: Arc<OnceLock<ActorRef>>,
}

impl Actor for Counter {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if matches!(message.downcast_ref::<Msg>(), Some(Msg::Echo)) {
      let target = self.target.get().expect("a message comes by way of the target");
      target.tell(Msg::Plain, target.no_sender());
    }
    self.shared.change(|progress| progress.handled_on.push(thread::current().id()));
    Ok(())
  }
}

/// Its constructor runs when the guardian has started the actor before it, or holds the guardian
/// before it starts the next one.
struct NextChild;

impl Actor for NextChild {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Scene {
  system: ActorSystem,
  shared: Arc<Shared>,
  actor: ActorRef,
  /// Whether the limit of a sender runs out while the guardian hands on.
  is_short: bool,
  /// How many system messages have been sent.
  system_sent: usize,
  waiting: Option<(Msg, JoinHandle<()>)>,
}

impl Scene {
  fn start(target: Target, is_short: bool) -> Self {
    let shared = Arc::new(Shared::default());
    let context = Arc::new(StopsTheGuardian(Arc::clone(&shared)));
    let limit = if is_short { Duration::from_millis(1) } else { UnstartedPushTimeout::defaults().duration() };
    let heads = Arc::new(StopsAtTheHead(Arc::clone(&shared)));
    let mut settings = DispatchSettings::new();
    settings.define_mailbox(ROOM_FOR_ONE, MailboxDefinition::bounded(1, 1).with_push_timeout(PushTimeout::ZERO));
    settings.set_mailbox_kind(ROOM_FOR_ONE, MailboxKind::Bounded);
    let throws = MailboxKind::Custom(Arc::new(ThrowsForSomeFactory), MailboxSemantics::Unbounded);
    settings.define_mailbox(THROWS, MailboxDefinition::default()).set_mailbox_kind(THROWS, throws);
    let setup = ActorSystemSetup::empty()
      .with_setup(settings)
      .with_setup(UnstartedPushTimeout::new(TestTimeFactor::from_env().dilated(limit)))
      // The listener that logs dead letters would be a task on the thread of the sender.
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      // So would the logger that gets a warning or an error.
      .with_setup(LoggingSettings::defaults().with_log_level(LogLevel::Off))
      .with_setup(DebugSettings::defaults().with_lifecycle(true))
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(Dispatchers::with_defaults().with_executor(HEAD_DISPATCHER, heads, Throughput::new(5)))
      .with_setup(BootstrapSetup::new().with_default_execution_context(context));
    let mut system = ActorSystem::with_setup("AttachedStartOrderMbt", Arc::new(ChannelBoundary::new()), setup);
    Self::listen(&mut system, &shared);
    let reference = Arc::new(OnceLock::new());
    let recipe = Self::recipe(&mut system, target, &shared, &reference);
    let actor = system.actor_of_named(recipe, TARGET).expect("a free name");
    reference.set(actor.clone()).expect("one target");
    let over = Arc::clone(&shared);
    let next = Props::new(move || {
      over.change(|progress| progress.start_is_over = true);
      NextChild
    });
    system.actor_of(next.with_dispatcher(INTERNAL_DISPATCHER_ID));
    Self { system, shared, actor, is_short, system_sent: 0, waiting: None }
  }

  /// Returns the recipe of the target, whose guardian is held until the target may start. The
  /// routee of a group runs by then. The head has a dispatcher of its own, whose tasks do not count.
  fn recipe(
    system: &mut ActorSystem,
    target: Target,
    shared: &Arc<Shared>,
    reference: &Arc<OnceLock<ActorRef>>,
  ) -> Props {
    let (created, reference) = (Arc::clone(shared), Arc::clone(reference));
    let counter = Props::new(move || {
      if target != Target::Group {
        created.hold_the_first_run();
      }
      Counter { shared: Arc::clone(&created), target: Arc::clone(&reference) }
    });
    let recipe = match target {
      | Target::Pool => {
        let pool = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(INTERNAL_DISPATCHER_ID);
        counter.with_router(pool)
      },
      | Target::Group => {
        system.actor_of_named(counter, ROUTEE).expect("a free name");
        let group = GroupRouterConfig::new(GroupKind::RoundRobin, vec![format!("/user/{ROUTEE}")]);
        Props::empty().with_group_router(group.with_router_dispatcher(HEAD_DISPATCHER))
      },
      | Target::Alone => counter.with_mailbox(THROWS),
      | Target::AloneWithRoomForOne => counter.with_mailbox(ROOM_FOR_ONE),
    };
    let held = Arc::clone(shared);
    system.actor_of(Props::new(move || {
      held.change(|progress| {
        progress.guardian = Some(thread::current().id());
        progress.hold_is_next = true;
        progress.watch_is_next = target == Target::Pool;
      });
      held.wait_until(|progress| progress.may_begin);
      NextChild
    }));
    shared.wait_until(|progress| progress.guardian.is_some());
    recipe
  }

  /// Counts the watchers that the target reports, the dead letters, the warnings ahead of these, and the errors of
  /// its queue.
  fn listen(system: &mut ActorSystem, shared: &Arc<Shared>) {
    let shared = Arc::clone(shared);
    let dropped = format!("dropping message of typeclass {} due to lock timeout", type_name::<Msg>());
    let listener = system.function_ref("listener", move |_sender, message| {
      let is_watched = message.downcast_ref::<DebugEvent>().is_some_and(|event| {
        let of_the_target = event.log_source().ends_with(&format!("/{TARGET}"));
        of_the_target && event.message().is_some_and(|text| text.contains("now watched by") && text.contains(WATCHER))
      });
      let is_dead = message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().is::<Msg>());
      let is_warning = message.downcast_ref::<Warning>().is_some_and(|event| {
        event.log_source().ends_with(&format!("/{TARGET}")) && event.message() == Some(dropped.as_str())
      });
      let is_swallowed = message.downcast_ref::<Error>().is_some_and(|event| {
        let text = "swallowing exception during message send";
        event.log_source().ends_with(&format!("/{TARGET}")) && event.message() == Some(text)
      });
      if is_watched || is_dead || is_warning || is_swallowed {
        shared.change(|progress| {
          progress.system_on.extend(is_watched.then(|| thread::current().id()));
          progress.dead += usize::from(is_dead);
          progress.warned += usize::from(is_warning && progress.warned >= progress.dead);
          progress.swallowed += usize::from(is_swallowed);
        });
      }
    });
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<DebugEvent>());
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
    system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<Warning>());
    system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  }

  fn send(&mut self, msg: Msg) {
    let (shared, actor) = (Arc::clone(&self.shared), self.actor.clone());
    let watcher = matches!(msg, Msg::System).then(|| {
      self.system_sent += 1;
      self.system.function_ref(&format!("{WATCHER}-{}", self.system_sent), |_, _| {})
    });
    let sender = thread::spawn(move || {
      shared.change(|progress| {
        progress.senders.insert(thread::current().id());
      });
      match watcher {
        | Some(watcher) => {
          let watch = SystemMessage::Watch { watchee: actor.clone(), watcher };
          assert!(matches!(actor.send_system_message(watch), Ok(true)), "the target takes the system message");
        },
        | None => actor.tell(msg, actor.no_sender()),
      }
    });
    let is_handing_on = {
      let progress = self.shared.progress.lock().unwrap();
      progress.by_guardian > 0 && !progress.start_is_over
    };
    let gives_up = self.is_short && !matches!(msg, Msg::System);
    let limit = if is_handing_on && !gives_up { WAITS_BEHIND } else { LIMIT };
    self.waiting = Self::returned(sender, limit).map(|sender| (msg, sender));
    self.wait_for_the_head();
  }

  /// Waits until the head has handled each system message that its senders have brought it since
  /// the guardian began to hand on. Its dispatcher has threads of its own. An actor alone has
  /// handled them by now.
  fn wait_for_the_head(&self) {
    let waiting = usize::from(matches!(self.waiting, Some((Msg::System, _))));
    self.shared.wait_for(|progress| {
      let has_the_head = progress.by_guardian > 0 || progress.start_is_over;
      !has_the_head || progress.system_on.len() + waiting >= self.system_sent
    });
  }

  /// Waits for `sender` to return, and hands it back when it has not within `limit`.
  fn returned(sender: JoinHandle<()>, limit: Duration) -> Option<JoinHandle<()>> {
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(limit);
    while !sender.is_finished() {
      if Instant::now() >= deadline {
        return Some(sender);
      }
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_micros(200)));
    }
    sender.join().expect("the sender returns");
    None
  }

  fn begin_start(&self) -> bool {
    self.shared.change(|progress| progress.may_begin = true);
    self.shared.wait_for(|progress| progress.has_begun)
  }

  fn end_first_run(&self) -> bool {
    self.shared.change(|progress| progress.may_create = true);
    self.shared.wait_for(|progress| progress.stops == 1)
  }

  fn guardian_goes_on(&mut self) -> bool {
    let stops = self.shared.progress.lock().unwrap().stops;
    self.shared.change(|progress| progress.steps = stops);
    let is_at_rest = self.shared.wait_for(|progress| progress.stops > stops || progress.start_is_over);
    if self.shared.progress.lock().unwrap().start_is_over {
      let waited = self.waiting.take();
      self.waiting = waited.and_then(|(msg, sender)| Some((msg, Self::returned(sender, LIMIT)?)));
    }
    self.wait_for_the_head();
    is_at_rest
  }

  fn seen(&self) -> Seen {
    let progress = self.shared.progress.lock().unwrap();
    Seen {
      handled: progress.handled_on.len(),
      by_guardian: progress.by_guardian,
      by_sender: progress.by_sender,
      waits: self.waiting.is_some(),
      system: progress.system_on.len(),
      dead: progress.dead,
      warned: progress.warned,
      swallowed: progress.swallowed,
    }
  }
}

impl Drop for Scene {
  fn drop(&mut self) {
    self.shared.change(|progress| {
      (progress.may_begin, progress.may_create, progress.steps) = (true, true, usize::MAX);
    });
    if let Some((_, sender)) = self.waiting.take() {
      drop(sender.join());
    }
    self.system.terminate_and_run();
  }
}

/// What a user can see, as the model's `Seen` names it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  handled: usize,
  by_guardian: usize,
  by_sender: usize,
  waits: bool,
  system: usize,
  dead: usize,
  warned: usize,
  swallowed: usize,
}

impl Fields for Seen {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("handled", self.handled.to_string()),
      ("byGuardian", self.by_guardian.to_string()),
      ("bySender", self.by_sender.to_string()),
      ("waits", self.waits.to_string()),
      ("system", self.system.to_string()),
      ("dead", self.dead.to_string()),
      ("warned", self.warned.to_string()),
      ("swallowed", self.swallowed.to_string()),
    ]
  }
}

#[derive(Default)]
struct StartDriver {
  /// What the router of the model is.
  router: Target,
  target: Target,
  scene: Option<Scene>,
  trail: Rc<RefCell<Trail>>,
  reached: Rc<RefCell<Reached>>,
}

/// What the walks of a replay have come by.
#[derive(Default)]
struct Reached {
  actions: BTreeSet<String>,
  targets: BTreeSet<Target>,
  /// The targets whose walk took the action of a mutant while the system still followed it.
  broken: BTreeSet<Target>,
}

impl Reached {
  fn take_step(&mut self, action: &str, target: Target) {
    self.actions.insert(action.to_string());
    self.targets.insert(target);
    if action.starts_with("mutant") {
      self.broken.insert(target);
    }
  }
}

impl ReplayDriver for StartDriver {
  type State = Compared<Seen>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(<Self as Driver>::config())
  }

  /// A mutant changes what the walk expects. The system takes the step of the rule that it breaks.
  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    if action == "init" {
      let pick =
        |name: &str| step.nondet_pick(name).cloned().ok_or_else(|| io::Error::other(format!("a walk picks `{name}`")));
      self.target = ModelTarget::deserialize(pick("target")?)?.with_router(self.router);
      self.reached.borrow_mut().take_step(action, self.target);
      self.scene = Some(Scene::start(self.target, bool::deserialize(pick("isShort")?)?));
      return Ok(());
    }
    self.reached.borrow_mut().take_step(action, self.target);
    let scene = self.scene.as_mut().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    let is_at_rest = match action {
      | "sendPlain" | "mutantSenderDoesNotWait" | "mutantLateSenderDispatches" | "mutantGivesUpInSilence" => {
        scene.send(Msg::Plain);
        true
      },
      | "sendEcho" => {
        scene.send(Msg::Echo);
        true
      },
      | "sendUnqueueable" => {
        scene.send(Msg::Unqueueable);
        true
      },
      | "sendSystem" | "mutantSystemMessageDoesNotWait" => {
        scene.send(Msg::System);
        true
      },
      | "beginStart" => scene.begin_start(),
      | "endFirstRun" | "mutantFirstRunTakesKept" => scene.end_first_run(),
      | "guardianGoesOn"
      | "mutantOneTaskForAll"
      | "mutantHeadRoutesKept"
      | "mutantPutsAllAhead"
      | "mutantStopsAtAThrow" => scene.guardian_goes_on(),
      | "rest" => true,
      | other => return Err(io::Error::other(format!("the driver does not know the action `{other}`")).into()),
    };
    if !is_at_rest {
      return Err(io::Error::other(format!("`{action}` does not come to an end")).into());
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let scene = self.scene.as_ref().ok_or_else(|| io::Error::other("a walk starts with `init`"))?;
    Ok(Compared::observed(scene.seen(), &self.trail))
  }
}

impl Driver for StartDriver {
  type State = Compared<Seen>;

  fn config() -> DriverConfig {
    DriverConfig { state: &["state", "seen"], nondet: &[] }
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

impl State<StartDriver> for Compared<Seen> {
  fn from_driver(driver: &StartDriver) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

/// Plays walks of `step`, whose router is `router`. Returns what they have come by and where they left the model.
fn replay(router: Target, step: &str, mode: ReplayMode) -> (Reached, Differences) {
  let driver = StartDriver { router, ..StartDriver::default() };
  let (trail, reached) = (Rc::clone(&driver.trail), Rc::clone(&driver.reached));
  let config = Config {
    test_name: format!("attached_start_order {router:?} {step}"),
    gen_config: RunConfig {
      spec: "../kernel/specs/interface/attached_start_order_contract.qnt".to_string(),
      main: None,
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(115),
      max_steps: Some(12),
      seed: "0x4114".to_string(),
    },
  };
  let played = match mode {
    | ReplayMode::Cache => {
      let entry = format!("attached_start_order_contract/{step}");
      ItfRunner::replay_entry(Path::new(env!("CARGO_MANIFEST_DIR")), &entry, driver)
    },
    | ReplayMode::Live => run_test(driver, config),
  };
  played.unwrap_or_else(|error| panic!("`{step}` stopped the replay with a {router:?}: {error:#}"));
  let (_, differences) = trail.borrow().outcome();
  (reached.take(), differences)
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

fn assert_matches_the_model(router: Target, mode: ReplayMode) {
  let (reached, differences) = replay(router, "step", mode);
  assert_eq!(differences, Differences::new(), "the system leaves the model");
  let every_action = [
    "init",
    "sendPlain",
    "sendEcho",
    "sendUnqueueable",
    "sendSystem",
    "beginStart",
    "endFirstRun",
    "guardianGoesOn",
    "rest",
  ];
  assert_eq!(reached.actions, every_action.map(String::from).into());
  assert_eq!(reached.targets, [router, Target::Alone, Target::AloneWithRoomForOne].into());
}

/// Each target of `broken` rejects `mutant` by the fields of `found`, and no walk leaves the model elsewhere.
fn assert_rejects(
  (router, mode): (Target, ReplayMode),
  mutant: &str,
  broken: &[Target],
  found: &[(&'static str, &str, &str)],
) {
  let (reached, differences) = replay(router, &format!("{mutant}Step"), mode);
  assert_eq!(differences, differences_after(mutant, found));
  assert_eq!(reached.broken, broken.iter().copied().collect(), "the targets that `{mutant}` was played on");
}

fn assert_rejects_each_mutant(router: Target, mode: ReplayMode) {
  let run = (router, mode);
  let every_target = [router, Target::Alone, Target::AloneWithRoomForOne];
  assert_rejects(run, "mutantHeadRoutesKept", &[router], &[("byGuardian", "0", "1")]);
  assert_rejects(run, "mutantFirstRunTakesKept", &every_target, &[("handled", "1", "0")]);
  assert_rejects(run, "mutantSenderDoesNotWait", &every_target, &[("waits", "false", "true")]);
  let sent_late = [("bySender", "1", "0"), ("dead", "0", "1"), ("handled", "2", "1"), ("warned", "0", "1")];
  assert_rejects(run, "mutantLateSenderDispatches", &every_target, &sent_late);
  assert_rejects(run, "mutantGivesUpInSilence", &every_target, &[("warned", "0", "1")]);
  let handled_early = [("system", "1", "0"), ("waits", "false", "true")];
  assert_rejects(run, "mutantSystemMessageDoesNotWait", &every_target, &handled_early);
  assert_rejects(run, "mutantOneTaskForAll", &every_target, &[("handled", "2", "1")]);
  assert_rejects(run, "mutantPutsAllAhead", &[Target::AloneWithRoomForOne], &[("dead", "1", "0")]);
  let given_up = [("byGuardian", "0", "1"), ("dead", "1", "0"), ("handled", "0", "1")];
  assert_rejects(run, "mutantStopsAtAThrow", &[Target::Alone], &given_up);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_late_sender_hands_its_message_over_mbt() {
  assert_matches_the_model(Target::Pool, mode_of_the_run());
  assert_matches_the_model(Target::Group, mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_start_rejects_each_mutant() {
  assert_rejects_each_mutant(Target::Pool, mode_of_the_run());
  assert_rejects_each_mutant(Target::Group, mode_of_the_run());
}

#[test]
fn a_pool_matches_the_cached_walks() {
  assert_matches_the_model(Target::Pool, ReplayMode::Cache);
}

#[test]
fn a_group_matches_the_cached_walks() {
  assert_matches_the_model(Target::Group, ReplayMode::Cache);
}

#[test]
fn a_pool_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(Target::Pool, ReplayMode::Cache);
}

#[test]
fn a_group_rejects_each_cached_mutant() {
  assert_rejects_each_mutant(Target::Group, ReplayMode::Cache);
}
