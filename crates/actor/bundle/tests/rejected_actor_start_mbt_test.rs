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

//! Real-path `quint-connect` MBT replay of
//! `crates/actor/kernel/specs/interface/rejected_actor_start_contract.qnt` (#2483, #3010, #3031, #3039, #3056, #3873,
//! #3932).

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  mem,
  num::NonZeroUsize,
  panic::{catch_unwind, AssertUnwindSafe},
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex, OnceLock,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::LoggingSettings, ActorSystem, RejectedExecutionError, WeakActorSystem},
    dead_letter::DeadLetter,
    deploy::{DefaultResizer, GroupKind},
    dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
    error::ActorCreationError,
    logging::{Error, LogEvent, LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::{ActorError, Directive, FailureCause, GuardianSupervisorStrategy, SupervisorStrategy},
    Actor, ActorContext, Props, Terminated,
  },
  dispatch::{
    message_queue::{BoundedQueue, ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, SystemMessage, Throughput,
    DEFAULT_DISPATCHER_ID,
  },
  event::EventClass,
  message::{Envelope, Message},
  routing::{
    management::{GetRoutees, Routees},
    router_config::{GroupRouterConfig, PoolKind, RouterConfig},
    Resizer, Routee,
  },
};
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings, FixedPoolSize};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver as ItfReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig},
  Config as DriverConfig, Driver, Result as QuintResult, State, Step,
};
use serde::Deserialize;

const SPEC: &str = "../kernel/specs/interface/rejected_actor_start_contract.qnt";
const SEED: &str = "0x2483";
const REJECTING_DISPATCHER: &str = "rejecting-dispatcher";
const DISPATCHER_SRC: &str = "org.apache.pekko.dispatch.Dispatcher";
const NO_THREADS: &str = "a thread pool cannot have a fixed-pool-size of 0";
const RESIZER_FAILED: &str = "the resizer fails";
const REJECTED_TWICE: &str = "registerForExecution was rejected twice!";
const WAIT_LIMIT: Duration = Duration::from_secs(10);

fn wait_until(predicate: impl Fn() -> bool) -> bool {
  let factor = TestTimeFactor::from_env();
  let limit = factor.dilated(WAIT_LIMIT);
  let sleep_step = factor.dilated(Duration::from_millis(2));
  let start = Instant::now();
  while !predicate() {
    if start.elapsed() >= limit {
      return false;
    }
    thread::sleep(sleep_step);
  }
  true
}

#[derive(Clone, Default)]
struct Rejecting {
  reject: Arc<AtomicBool>,
  /// How many tasks it still takes before it rejects.
  accepts: Arc<AtomicUsize>,
  /// Runs once behind the first task it takes, which has ended by then, and before the
  /// dispatcher hears that it was taken.
  behind_first: Arc<Mutex<Option<Hook>>>,
  /// Runs once beside the first task it takes, which a [`TeamQueue`] holds, and before the
  /// dispatcher hears that it was taken.
  beside_first: Arc<Mutex<Option<Hook>>>,
  /// How many tasks it was asked to take.
  asked: Arc<AtomicUsize>,
}

type Hook = Box<dyn FnOnce() + Send>;

impl Rejecting {
  fn set(&self, reject: bool) {
    self.reject.store(reject, Ordering::SeqCst);
  }

  /// The dispatchers of a system whose [`REJECTING_DISPATCHER`] asks this switch.
  fn dispatchers(&self) -> Dispatchers {
    self.register_in(Dispatchers::with_defaults())
  }

  /// The same, where the actors on [`REJECTING_DISPATCHER`] share one queue.
  fn team_dispatchers(&self) -> Dispatchers {
    let team = DispatcherConfig { id: REJECTING_DISPATCHER.into(), kind: DispatcherKind::Balancing };
    self.register_in(Dispatchers::new(vec![team]))
  }

  fn register_in(&self, dispatchers: Dispatchers) -> Dispatchers {
    dispatchers.with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5)).with_executor(
      REJECTING_DISPATCHER,
      Arc::new(self.clone()),
      Throughput::new(5),
    )
  }

  fn rejects_next(&self) -> bool {
    self.reject.load(Ordering::SeqCst)
      && self.accepts.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_err()
  }
}

struct RejectingExecutor {
  underlying: Box<dyn DispatcherExecutor>,
  switch: Rejecting,
}

impl DispatcherExecutor for RejectingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.switch.asked.fetch_add(1, Ordering::SeqCst);
    if self.switch.rejects_next() {
      return Err(RejectedExecution::new(task).into());
    }
    if let Some(beside_first) = self.switch.beside_first.lock().unwrap().take() {
      thread::spawn(|| {
        IS_HELD.set(true);
        task.run();
      });
      thread::spawn(beside_first).join().expect("the hook returns");
      return Ok(());
    }
    let Some(behind_first) = self.switch.behind_first.lock().unwrap().take() else {
      return self.underlying.execute(task);
    };
    thread::spawn(|| task.run()).join().expect("the first run returns");
    thread::spawn(behind_first).join().expect("the hook returns");
    Ok(())
  }

  fn shutdown(&self) {
    self.underlying.shutdown();
  }
}

impl DispatcherExecutorFactory for Rejecting {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(RejectingExecutor { underlying: pool(2).create(name), switch: self.clone() })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

fn pool(threads: usize) -> ThreadPoolExecutorFactory {
  ThreadPoolExecutorFactory::new(NonZeroUsize::new(threads).expect("non-zero thread count"))
}

thread_local! {
  /// Whether this thread makes the run that a [`TeamQueue`] holds.
  static IS_HELD: Cell<bool> = const { Cell::new(false) };
}

/// The first run of a member that goes on beside its start.
#[derive(Default)]
struct HeldRun {
  /// The run has looked at the system messages and comes for a message.
  has_looked: AtomicBool,
  /// The start has put the message of the member on the queue.
  is_moved: AtomicBool,
  /// The run has that message.
  has_message: AtomicBool,
  /// Runs while the run has the message, before it goes on.
  with_message: Mutex<Option<Hook>>,
  /// The queue of the team, once it is made.
  queue: OnceLock<Arc<dyn MessageQueue>>,
  /// How many messages the queue has room for, if there is a limit.
  capacity: Option<usize>,
}

fn await_flag(flag: &AtomicBool, what: &str) {
  assert!(wait_until(|| flag.load(Ordering::SeqCst)), "{what}");
}

/// The queue of a team. It holds the run of a [`HeldRun`] between its look at the system messages
/// and the message, until the start has put that message here.
struct TeamQueue {
  inner: Arc<dyn MessageQueue>,
  held: Arc<HeldRun>,
}

impl MessageQueue for TeamQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let put = self.inner.enqueue_classified(envelope);
    // Nobody but the start sends while the run waits. The teammate must not be faster than the run.
    if self.held.has_looked.load(Ordering::SeqCst) && !self.held.has_message.load(Ordering::SeqCst) {
      self.held.is_moved.store(true, Ordering::SeqCst);
      await_flag(&self.held.has_message, "the run takes the message");
    }
    put
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.inner.enqueue_first(envelopes)
  }

  fn dequeue(&self) -> Option<Envelope> {
    if !IS_HELD.replace(false) {
      return self.inner.dequeue();
    }
    self.held.has_looked.store(true, Ordering::SeqCst);
    await_flag(&self.held.is_moved, "the start puts the message on the queue");
    let envelope = self.inner.dequeue();
    self.held.has_message.store(true, Ordering::SeqCst);
    let with_message = self.held.with_message.lock().unwrap().take().expect("the hook of the held run");
    with_message();
    envelope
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
}

struct TeamQueueType(Arc<HeldRun>);

impl MessageQueueFactory for TeamQueueType {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    let inner: Arc<dyn MessageQueue> = match self.0.capacity {
      | Some(capacity) => Arc::new(BoundedQueue::new(capacity, locks)),
      | None => Arc::new(UnboundedQueue::new(locks)),
    };
    assert!(self.0.queue.set(Arc::clone(&inner)).is_ok(), "the team has one queue");
    Arc::new(TeamQueue { inner, held: Arc::clone(&self.0) })
  }
}

/// The dispatchers of a system with one named [`REJECTING_DISPATCHER`] whose pool
/// cannot be made, because its size is 0.
fn unmakeable_dispatchers() -> Dispatchers {
  let no_threads =
    ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(FixedPoolSize::Threads(0));
  Dispatchers::with_defaults().with_executor_settings(REJECTING_DISPATCHER, no_threads).with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(pool(2)),
    Throughput::new(5),
  )
}

/// Returns whether an actor that has nothing to do with the failure answers.
fn unrelated_actor_answers(unrelated: &ActorRef, system: &ActorSystem) -> bool {
  let answered = Arc::new(AtomicBool::new(false));
  unrelated.tell(Arc::clone(&answered), system.dead_letters());
  wait_until(|| answered.load(Ordering::SeqCst))
}

/// Returns whether `actor` answers.
fn answers(actor: &ActorRef, system: &ActorSystem) -> bool {
  let answered = Arc::new(AtomicBool::new(false));
  actor.tell(Arc::clone(&answered), system.dead_letters());
  wait_until(|| answered.load(Ordering::SeqCst))
}

fn pooled_system(dispatchers: Dispatchers) -> ActorSystem {
  pooled_system_with(dispatchers, DispatchSettings::new())
}

fn pooled_system_with(dispatchers: Dispatchers, settings: DispatchSettings) -> ActorSystem {
  let guardian =
    GuardianSupervisorStrategy::new(|| SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Restart));
  let setup = ActorSystemSetup::empty()
    .with_setup(LoggingSettings::defaults())
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(dispatchers)
    .with_setup(settings)
    .with_setup(guardian);
  ActorSystem::with_setup("RejectedStartMbt", Arc::new(ChannelBoundary::new()), setup)
}

fn record_reports(system: &mut ActorSystem) -> Arc<Mutex<Vec<(String, String)>>> {
  let recorded = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&recorded);
  let subscriber = system.function_ref("error-recorder", move |_, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      sink.lock().unwrap().push((error.log_source().to_owned(), error.message().unwrap_or_default().to_owned()));
    }
  });
  system.event_stream().subscribe(Some(subscriber), EventClass::of::<Error>());
  recorded
}

/// Runs `send` on a thread of its own, once, while the dispatcher reports the first refusal:
/// the start that was refused has not returned to the parent yet.
fn send_during_first_refusal(system: &mut ActorSystem, send: impl FnOnce() + Send + 'static) {
  let send = Mutex::new(Some(send));
  let subscriber = system.function_ref("sender-during-refusal", move |_, message: Message| {
    let is_refusal = message.downcast_ref::<Error>().is_some_and(|error| error.message() == Some(REJECTED_TWICE));
    let send = if is_refusal { send.lock().unwrap().take() } else { None };
    if let Some(send) = send {
      thread::spawn(send).join().expect("the sender returns");
    }
  });
  system.event_stream().subscribe(Some(subscriber), EventClass::of::<Error>());
}

fn count_rejection_reports(reports: &Arc<Mutex<Vec<(String, String)>>>) -> i64 {
  reports.lock().unwrap().iter().filter(|(src, msg)| src == DISPATCHER_SRC && msg == REJECTED_TWICE).count() as i64
}

/// Sets the flag it is sent.
struct Answers;

impl Actor for Answers {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(answered) = message.downcast_ref::<Arc<AtomicBool>>() {
      answered.store(true, Ordering::SeqCst);
    }
    Ok(())
  }
}

/// Sends itself a message as it starts, and notes that message and its end.
struct SendsItself(Arc<Mutex<Vec<&'static str>>>);

const OWN_MESSAGE: &str = "its own";

impl Actor for SendsItself {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let own = context.self_ref();
    own.tell(OWN_MESSAGE, own.no_sender());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().extend(message.downcast_ref::<&'static str>());
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.lock().unwrap().push("post_stop");
    Ok(())
  }
}

/// Keeps the [`Teammate`] that takes it busy.
#[derive(Default)]
struct KeepBusy {
  is_busy: AtomicBool,
  may_go_on: AtomicBool,
}

/// Notes what it takes from the queue of its team, and sets the flag it is sent.
struct Teammate(Arc<Mutex<Vec<&'static str>>>);

impl Actor for Teammate {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().extend(message.downcast_ref::<&'static str>());
    if let Some(busy) = message.downcast_ref::<Arc<KeepBusy>>() {
      busy.is_busy.store(true, Ordering::SeqCst);
      // The test may wait for a lost message to its limit before it lets the teammate go on.
      let may_go_on = || wait_until(|| busy.may_go_on.load(Ordering::SeqCst));
      assert!(may_go_on() || may_go_on(), "the teammate may go on");
    }
    Answers.receive(context, message)
  }
}

struct CountingActor;

impl Actor for CountingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Counts its restarts, keeps its children over them, and sets the flag it is sent.
struct SurvivingParent(Arc<AtomicUsize>);

impl Actor for SurvivingParent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    Answers.receive(context, message)
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Counts what it takes, but for the flag of [`Answers`], and tells who it is.
#[derive(Clone, Default)]
struct CountRoutee {
  delivered: Arc<AtomicUsize>,
  own: Arc<Mutex<Option<ActorRef>>>,
}

impl CountRoutee {
  /// Returns how many messages the only routee has taken. Whatever the pool has routed to it
  /// by now is ahead of the question.
  fn delivered(&self, system: &ActorSystem) -> i64 {
    assert!(wait_until(|| self.own.lock().unwrap().is_some()), "the routee starts before its head");
    let routee = self.own.lock().unwrap().clone().expect("the routee");
    assert!(answers(&routee, system), "the routee goes on without its head");
    self.delivered.load(Ordering::SeqCst) as i64
  }
}

impl Actor for CountRoutee {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    *self.own.lock().unwrap() = Some(context.self_ref());
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Arc<AtomicBool>>() {
      return Answers.receive(context, message);
    }
    self.delivered.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Fails the initial resize of its pool the first time only.
struct FirstTimeFailing(AtomicBool);

impl Resizer for FirstTimeFailing {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    Ok(message_counter == 0)
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    if self.0.swap(true, Ordering::SeqCst) {
      Ok(0)
    } else {
      Err(ActorError::custom(RESIZER_FAILED))
    }
  }
}

/// Sends its pool a message in the initial resize, and fails when the pool routes it.
/// Nobody finds the pool by its path then (`dungeon/Children.scala:321, 348`), so the first
/// routee tells who its parent is.
struct FailsOnHeldMessage {
  parent_of_routee: Arc<Mutex<Option<ActorRef>>>,
  head: Arc<Mutex<Option<ActorRef>>>,
}

impl Resizer for FailsOnHeldMessage {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    if message_counter == 0 {
      Ok(true)
    } else {
      Err(ActorError::custom(RESIZER_FAILED))
    }
  }

  fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
    assert!(wait_until(|| self.parent_of_routee.lock().unwrap().is_some()), "the first routee starts");
    let head = self.parent_of_routee.lock().unwrap().clone().expect("the parent of the first routee");
    head.tell("held", head.no_sender());
    *self.head.lock().unwrap() = Some(head);
    Ok(0)
  }
}

/// A pool of one `routee` whose head is on the [`REJECTING_DISPATCHER`].
fn pool_with_refused_head(routee: &CountRoutee) -> Props {
  let routee = routee.clone();
  Props::new(move || routee.clone())
    .with_dispatcher(DEFAULT_DISPATCHER_ID)
    .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(REJECTING_DISPATCHER))
}

/// Attaches an actor to `parent`, which starts it in a run of its own.
fn attach(system: &ActorSystem, parent: &ActorRef, props: Props) -> ActorRef {
  let strategy = SupervisorStrategy::default_strategy();
  system.downgrade().try_spawn_child(parent, props, Some("attached"), strategy).expect("attach returns ref")
}

/// Counts how often what [`SendsItself`] has sent itself becomes a dead letter.
fn count_own_letters(system: &mut ActorSystem) -> Arc<AtomicUsize> {
  let own_letters = Arc::new(AtomicUsize::new(0));
  let letters = system.function_ref("own-letters", {
    let own_letters = Arc::clone(&own_letters);
    move |_, message: Message| {
      let letter = message.downcast_ref::<DeadLetter>();
      if letter.is_some_and(|letter| letter.message().downcast_ref::<&'static str>() == Some(&OWN_MESSAGE)) {
        own_letters.fetch_add(1, Ordering::SeqCst);
      }
    }
  });
  system.event_stream().subscribe(Some(letters), EventClass::of::<DeadLetter>());
  own_letters
}

/// What comes while the first run of a member of a team goes on beside its start.
#[derive(Clone, Copy, PartialEq)]
enum Meanwhile {
  Terminate,
  Suspend,
  /// `Terminate`, and then a message for the busy teammate that fills the queue.
  TerminateAndFull,
}

/// Fills the queue of a team that has room for one message.
const FILLER: &str = "for the team";

/// Where the messages of a team have ended.
struct Ended {
  by_itself: Vec<&'static str>,
  by_teammate: Vec<&'static str>,
  own_letters: usize,
  queued: usize,
}

impl Ended {
  fn outcome(&self, meanwhile: Meanwhile) -> &'static str {
    match (meanwhile, &*self.by_itself, &*self.by_teammate, self.own_letters, self.queued) {
      | (Meanwhile::Terminate, ["post_stop"], [OWN_MESSAGE], 0, 0) => "attached_team_member_handed_back_own_message",
      | (Meanwhile::Terminate, [OWN_MESSAGE, "post_stop"], [], 0, 0) => {
        "attached_team_member_own_message_overtook_terminate"
      },
      | (Meanwhile::Suspend, [], [OWN_MESSAGE], 0, 0) => "suspended_team_member_handed_back_own_message",
      | (Meanwhile::Suspend, [OWN_MESSAGE], [], 0, 0) => "suspended_team_member_handled_own_message",
      | (Meanwhile::Terminate, ["post_stop"], [], 0, 1) | (Meanwhile::Suspend, [], [], 0, 1) => {
        "handed_back_message_left_on_the_queue"
      },
      | (Meanwhile::TerminateAndFull, ["post_stop"], [FILLER], 1, 0) => "full_team_queue_refused_own_message",
      | (Meanwhile::TerminateAndFull, ["post_stop"], [FILLER], 0, 0) => "refused_own_message_lost",
      | _ => "unexpected",
    }
  }
}

/// Lets `rejecting` stop the actor that the caller puts into the returned place, behind the
/// next run it takes and before that is told to the start.
fn stop_behind_first(rejecting: &Rejecting) -> Arc<Mutex<Option<ActorRef>>> {
  let attached: Arc<Mutex<Option<ActorRef>>> = Arc::default();
  let place = Arc::clone(&attached);
  *rejecting.behind_first.lock().unwrap() = Some(Box::new(move || {
    assert!(wait_until(|| place.lock().unwrap().is_some()), "the caller has the reference");
    let actor = place.lock().unwrap().clone().expect("the attached actor");
    assert!(matches!(actor.send_system_message(SystemMessage::Terminate), Ok(true)), "the actor is not closed");
  }));
  attached
}

/// Returns whether `head` still answers `GetRoutees`.
fn head_answers(head: &ActorRef) -> bool {
  let ask = head.ask(GetRoutees);
  ask.try_await_result(TestTimeFactor::from_env().dilated(WAIT_LIMIT)).is_ok_and(|reply| reply.is::<Routees>())
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ComparedState {
  system_alive: bool,
  child_registered: bool,
  router_name_free: bool,
  parent_restarts: i64,
  last_outcome: String,
  last_error_count: i64,
  attached_routee_delivered: i64,
  refused_pool_routees_alive: bool,
  unregistered_supervise_error: bool,
  refused_child_released: bool,
  started_head_running: bool,
  #[serde(skip)]
  trail: Option<Rc<RefCell<Trail>>>,
}

impl ComparedState {
  fn report(&self) -> Report {
    (self.last_outcome.clone(), self.last_error_count)
  }

  fn differing_fields(&self, other: &Self) -> Vec<&'static str> {
    let mut fields = Vec::new();
    if self.system_alive != other.system_alive {
      fields.push("systemAlive");
    }
    if self.child_registered != other.child_registered {
      fields.push("childRegistered");
    }
    if self.router_name_free != other.router_name_free {
      fields.push("routerNameFree");
    }
    if self.parent_restarts != other.parent_restarts {
      fields.push("parentRestarts");
    }
    if self.last_outcome != other.last_outcome {
      fields.push("lastOutcome");
    }
    if self.last_error_count != other.last_error_count {
      fields.push("lastErrorCount");
    }
    if self.attached_routee_delivered != other.attached_routee_delivered {
      fields.push("attachedRouteeDelivered");
    }
    if self.refused_pool_routees_alive != other.refused_pool_routees_alive {
      fields.push("refusedPoolRouteesAlive");
    }
    if self.unregistered_supervise_error != other.unregistered_supervise_error {
      fields.push("unregisteredSuperviseError");
    }
    if self.refused_child_released != other.refused_child_released {
      fields.push("refusedChildReleased");
    }
    if self.started_head_running != other.started_head_running {
      fields.push("startedHeadRunning");
    }
    fields
  }
}

struct Harness {
  state: ComparedState,
}

impl Harness {
  fn new() -> Self {
    Self {
      state: ComparedState {
        system_alive: true,
        child_registered: false,
        router_name_free: true,
        parent_restarts: 0,
        last_outcome: String::from("init"),
        last_error_count: 0,
        attached_routee_delivered: 0,
        refused_pool_routees_alive: false,
        unregistered_supervise_error: false,
        refused_child_released: false,
        started_head_running: false,
        trail: None,
      },
    }
  }

  fn run_plain_rejected(&mut self) {
    type Outcome = Arc<Mutex<Option<(Result<ActorRef, ActorCreationError>, bool)>>>;
    struct Spawner {
      outcome: Outcome,
    }
    impl Actor for Spawner {
      fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
        let props = Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER);
        let result = context.actor_of(props, "child");
        let registered = context.child("child").is_some();
        *self.outcome.lock().unwrap() = Some((result, registered));
        Ok(())
      }
    }
    let rejecting = Rejecting::default();
    rejecting.set(true);
    let mut system = pooled_system(rejecting.dispatchers());
    let reports = record_reports(&mut system);
    let outcome = Arc::new(Mutex::new(None));
    let parent = system.actor_of(Props::new({
      let outcome = Arc::clone(&outcome);
      move || Spawner { outcome: Arc::clone(&outcome) }
    }));
    parent.tell("spawn", system.dead_letters());
    assert!(wait_until(|| outcome.lock().unwrap().is_some()));
    rejecting.set(false);
    let (result, registered) = outcome.lock().unwrap().take().unwrap();
    self.state.child_registered = registered;
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.last_outcome = if matches!(result, Err(ActorCreationError::RejectedExecution(_))) {
      String::from("plain_rejected_retained")
    } else {
      String::from("unexpected")
    };
    self.state.system_alive = !system.is_terminated();
  }

  fn run_plain_unhandled(&mut self) {
    struct UnhandledParent {
      restarts: Arc<AtomicUsize>,
    }
    impl Actor for UnhandledParent {
      fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
        let props = Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER);
        context.actor_of(props, "child")?;
        Ok(())
      }

      fn pre_restart(
        &mut self,
        _context: &mut ActorContext<'_>,
        _reason: &FailureCause,
        _message: Option<&Message>,
      ) -> Result<(), ActorError> {
        Ok(())
      }

      fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
        self.restarts.fetch_add(1, Ordering::SeqCst);
        Ok(())
      }
    }
    let rejecting = Rejecting::default();
    rejecting.set(true);
    let mut system = pooled_system(rejecting.dispatchers());
    let reports = record_reports(&mut system);
    let restarts = Arc::new(AtomicUsize::new(0));
    let parent = system.actor_of(Props::new({
      let restarts = Arc::clone(&restarts);
      move || UnhandledParent { restarts: Arc::clone(&restarts) }
    }));
    parent.tell("spawn", system.dead_letters());
    assert!(wait_until(|| restarts.load(Ordering::SeqCst) == 1 && count_rejection_reports(&reports) >= 3));
    rejecting.set(false);
    self.state.parent_restarts += restarts.load(Ordering::SeqCst) as i64;
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.last_outcome = String::from("unhandled_parent_restarted");
    self.state.system_alive = !system.is_terminated();
  }

  fn run_plain_unmakeable(&mut self) {
    type Outcome = Arc<Mutex<Option<(bool, bool)>>>;
    struct Spawner(Outcome);
    impl Actor for Spawner {
      fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
        let props = Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER);
        let created = catch_unwind(AssertUnwindSafe(|| context.actor_of(props, "child")));
        let thrown = created.is_err_and(|payload| payload.downcast_ref::<&str>() == Some(&NO_THREADS));
        *self.0.lock().unwrap() = Some((thrown, context.child("child").is_some()));
        Ok(())
      }
    }
    let mut system = pooled_system(unmakeable_dispatchers());
    let reports = record_reports(&mut system);
    let unrelated = system.actor_of(Props::new(|| Answers));
    let outcome = Outcome::default();
    let parent = system.actor_of(Props::new({
      let outcome = Arc::clone(&outcome);
      move || Spawner(Arc::clone(&outcome))
    }));
    parent.tell("spawn", system.dead_letters());
    assert!(wait_until(|| outcome.lock().unwrap().is_some()));
    let (thrown, registered) = outcome.lock().unwrap().take().unwrap();
    self.state.child_registered = registered;
    self.state.last_outcome = String::from(if thrown { "plain_unmakeable_retained" } else { "unexpected" });
    self.state.system_alive = unrelated_actor_answers(&unrelated, &system) && !system.is_terminated();
    self.state.last_error_count = count_rejection_reports(&reports);
    // The child never ends, and its parent waits for it (`dungeon/Children.scala:132-146`),
    // so the drop of the system would wait for its whole time limit.
    mem::forget(system);
  }

  fn run_plain_unmakeable_unhandled(&mut self) {
    struct Parent(Arc<AtomicUsize>);
    impl Actor for Parent {
      fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
        context.actor_of(Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER), "child")?;
        Ok(())
      }

      fn pre_restart(
        &mut self,
        _context: &mut ActorContext<'_>,
        _reason: &FailureCause,
        _message: Option<&Message>,
      ) -> Result<(), ActorError> {
        Ok(())
      }

      fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
      }
    }
    let mut system = pooled_system(unmakeable_dispatchers());
    let reports = record_reports(&mut system);
    let unrelated = system.actor_of(Props::new(|| Answers));
    let restarts = Arc::new(AtomicUsize::new(0));
    let parent = system.actor_of(Props::new({
      let restarts = Arc::clone(&restarts);
      move || Parent(Arc::clone(&restarts))
    }));
    parent.tell("spawn", system.dead_letters());
    let restarted = wait_until(|| restarts.load(Ordering::SeqCst) == 1);
    self.state.parent_restarts += restarts.load(Ordering::SeqCst) as i64;
    self.state.last_outcome = String::from(if restarted { "unmakeable_parent_restarted" } else { "unexpected" });
    self.state.system_alive = unrelated_actor_answers(&unrelated, &system) && !system.is_terminated();
    self.state.last_error_count = count_rejection_reports(&reports);
    // As in `run_plain_unmakeable`.
    mem::forget(system);
  }

  fn run_system_actor_of_unmakeable(&mut self) {
    let mut system = pooled_system(unmakeable_dispatchers());
    let reports = record_reports(&mut system);
    let _actor = system.actor_of(Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER));
    self.state.system_alive = !wait_until(|| system.when_terminated().is_completed());
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.last_outcome = String::from("system_actor_of_unmakeable_terminated");
  }

  fn run_router_rejected(&mut self, kind: &'static str, expected_outcome: &'static str) {
    self.run_router_rejected_after(0, kind, expected_outcome);
  }

  /// The executor takes `accepted` tasks before it rejects.
  fn run_router_rejected_after(&mut self, accepted: usize, kind: &'static str, expected_outcome: &'static str) {
    let rejecting = Rejecting { accepts: Arc::new(AtomicUsize::new(accepted)), ..Rejecting::default() };
    rejecting.set(true);
    self.run_failing_router(kind, expected_outcome, rejecting.dispatchers(), || rejecting.set(false));
  }

  fn run_router_unmakeable(&mut self, kind: &'static str, expected_outcome: &'static str) {
    self.run_failing_router(kind, expected_outcome, unmakeable_dispatchers(), || {});
  }

  fn run_pool_resizer_fails(&mut self) {
    let dispatchers =
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5));
    self.run_failing_router("failing_resizer", "pool_resizer_failed_config_err", dispatchers, || {});
  }

  fn run_pool_resizer_fails_on_held_message(&mut self) {
    let dispatchers =
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5));
    self.run_failing_router("failing_on_held", "pool_held_message_failed_config_err", dispatchers, || {});
  }

  /// Creates a router of `kind` whose head or routee is on the failing dispatcher
  /// of `dispatchers`, or whose resizer fails. `recover` ends the failure once it has
  /// been seen.
  fn run_failing_router(
    &mut self,
    kind: &'static str,
    expected_outcome: &'static str,
    dispatchers: Dispatchers,
    recover: impl FnOnce(),
  ) {
    type RouterOutcome = Arc<Mutex<Option<(Result<ActorRef, ActorCreationError>, bool)>>>;
    type FirstStarted = Arc<Mutex<Option<ActorRef>>>;
    /// Notes the first routee that starts and its parent, and sets the flag it is sent.
    struct PoolRouteeProbe(FirstStarted, Arc<Mutex<Option<ActorRef>>>);
    impl Actor for PoolRouteeProbe {
      fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
        self.0.lock().unwrap().get_or_insert_with(|| context.self_ref());
        self.1.lock().unwrap().get_or_insert_with(|| context.parent());
        Ok(())
      }
      fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
        Answers.receive(context, message)
      }
    }
    /// Asks for this many more routees in the initial resize, or fails without a number.
    struct InitialResizer(Option<i32>);
    impl Resizer for InitialResizer {
      fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
        Ok(message_counter == 0)
      }
      fn resize(&self, _current_routees: &[Routee]) -> Result<i32, ActorError> {
        self.0.ok_or_else(|| ActorError::custom(RESIZER_FAILED))
      }
    }
    struct RouterSpawner {
      kind: &'static str,
      outcome: RouterOutcome,
      first_started: FirstStarted,
      started_head: Arc<Mutex<Option<ActorRef>>>,
    }
    impl Actor for RouterSpawner {
      fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
        if let Some(retried) = message.downcast_ref::<Arc<Mutex<Option<bool>>>>() {
          *retried.lock().unwrap() = Some(context.actor_of(Props::new(|| CountingActor), "router").is_ok());
          return Ok(());
        }
        let first_started = Arc::clone(&self.first_started);
        let parent_of_routee = Arc::new(Mutex::new(None));
        let probe = Props::new({
          let parent = Arc::clone(&parent_of_routee);
          move || PoolRouteeProbe(Arc::clone(&first_started), Arc::clone(&parent))
        });
        let router_props = match self.kind {
          | "pool_head" => probe
            .with_dispatcher(DEFAULT_DISPATCHER_ID)
            .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(REJECTING_DISPATCHER)),
          | "fixed_later_routee" => probe
            .with_dispatcher(REJECTING_DISPATCHER)
            .with_router(RouterConfig::new(PoolKind::RoundRobin, 2).with_router_dispatcher(DEFAULT_DISPATCHER_ID)),
          | "resizable_later_routee" => probe.with_dispatcher(REJECTING_DISPATCHER).with_router(
            RouterConfig::new(PoolKind::RoundRobin, 1)
              .with_router_dispatcher(DEFAULT_DISPATCHER_ID)
              .with_resizer(InitialResizer(Some(1))),
          ),
          | "failing_resizer" => {
            probe.with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(InitialResizer(None)))
          },
          | "failing_on_held" => probe.with_router(
            RouterConfig::new(PoolKind::RoundRobin, 1)
              .with_resizer(FailsOnHeldMessage { parent_of_routee, head: Arc::clone(&self.started_head) }),
          ),
          | "group_head" => Props::empty().with_group_router(
            GroupRouterConfig::new(GroupKind::RoundRobin, vec![String::from("/user/target")])
              .with_router_dispatcher(REJECTING_DISPATCHER),
          ),
          | "fixed_routee" => Props::new(|| CountingActor)
            .with_dispatcher(REJECTING_DISPATCHER)
            .with_router(RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher(DEFAULT_DISPATCHER_ID)),
          | "resizable_routee" => Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER).with_router(
            RouterConfig::new(PoolKind::RoundRobin, 0)
              .with_router_dispatcher(DEFAULT_DISPATCHER_ID)
              .with_resizer(DefaultResizer::defaults()),
          ),
          | other => panic!("unknown router kind: {other}"),
        };
        let result = context.actor_of(router_props, "router");
        let name_free = context.child("router").is_none();
        *self.outcome.lock().unwrap() = Some((result, name_free));
        Ok(())
      }
    }
    let mut system = pooled_system(dispatchers);
    let reports = record_reports(&mut system);
    let outcome = Arc::new(Mutex::new(None));
    let first_started = FirstStarted::default();
    let started_head = Arc::new(Mutex::new(None));
    let parent = system.actor_of(Props::new({
      let outcome = Arc::clone(&outcome);
      let first_started = Arc::clone(&first_started);
      let started_head = Arc::clone(&started_head);
      move || RouterSpawner {
        kind,
        outcome: Arc::clone(&outcome),
        first_started: Arc::clone(&first_started),
        started_head: Arc::clone(&started_head),
      }
    }));
    parent.tell("spawn", system.dead_letters());
    assert!(wait_until(|| outcome.lock().unwrap().is_some()));
    {
      let parent_source = parent.path().to_string();
      let has_unregistered = || {
        reports.lock().unwrap().iter().any(|(src, msg)| {
          src == &parent_source
            && msg.starts_with("received Supervise from unregistered child ")
            && msg.ends_with(", this will not end well")
        })
      };
      let _ = wait_until(has_unregistered);
      self.state.unregistered_supervise_error = has_unregistered();
    }
    recover();
    if matches!(
      kind,
      "pool_head" | "fixed_later_routee" | "resizable_later_routee" | "failing_resizer" | "failing_on_held"
    ) {
      assert!(wait_until(|| first_started.lock().unwrap().is_some()), "{kind}: a routee has started");
      let routee = first_started.lock().unwrap().clone().expect("a routee has started");
      self.state.refused_pool_routees_alive = answers(&routee, &system);
    }
    let head = started_head.lock().unwrap().take();
    if let Some(head) = head {
      self.state.started_head_running = head_answers(&head);
    }
    // The name is taken again only after the parent has handled `Supervise`: a
    // name in use counts as registered (`dungeon/Children.scala:169-179`).
    let retried = Arc::new(Mutex::new(None));
    parent.tell(Arc::clone(&retried), system.dead_letters());
    assert!(wait_until(|| retried.lock().unwrap().is_some()));
    let retry_ok = retried.lock().unwrap().unwrap();
    let (result, name_free) = outcome.lock().unwrap().take().unwrap();
    let is_created = result.is_ok();
    let has_config_rejection = match result {
      | Err(ActorCreationError::Configuration(err)) => {
        let refused = err.with_cause_ref::<RejectedExecutionError, _>(|_| ()).expect("cause lock");
        let text = err.with_cause_ref::<&'static str, _>(|text| *text).expect("cause lock");
        if expected_outcome.contains("unmakeable") {
          text == Some(NO_THREADS)
        } else if matches!(kind, "failing_resizer" | "failing_on_held") {
          text == Some(RESIZER_FAILED)
        } else {
          refused.is_some()
        }
      },
      | _ => false,
    };
    self.state.router_name_free = name_free && retry_ok;
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.last_outcome = String::from(if has_config_rejection {
      expected_outcome
    } else if is_created {
      "router_created"
    } else {
      "unexpected"
    });
    self.state.system_alive = !system.is_terminated();
  }

  fn run_suspended_parent(&mut self) {
    struct SuspendedSpawner {
      reports: Arc<Mutex<Vec<(String, String)>>>,
      count: Arc<Mutex<Option<usize>>>,
    }
    impl Actor for SuspendedSpawner {
      fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
        Err(ActorError::message("trigger restart"))
      }

      fn pre_restart(
        &mut self,
        context: &mut ActorContext<'_>,
        _reason: &FailureCause,
        _message: Option<&Message>,
      ) -> Result<(), ActorError> {
        let props = Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER);
        let result = context.actor_of(props, "child-while-suspended");
        assert!(matches!(result, Err(ActorCreationError::RejectedExecution(_))));
        let count = self
          .reports
          .lock()
          .unwrap()
          .iter()
          .filter(|(src, msg)| src == DISPATCHER_SRC || msg == "swallowing exception during message send")
          .count();
        *self.count.lock().unwrap() = Some(count);
        Ok(())
      }
    }
    let rejecting = Rejecting::default();
    let mut system = pooled_system(rejecting.dispatchers());
    let reports = record_reports(&mut system);
    let count = Arc::new(Mutex::new(None));
    let parent = system.actor_of(Props::new({
      let reports = Arc::clone(&reports);
      let count = Arc::clone(&count);
      move || SuspendedSpawner { reports: Arc::clone(&reports), count: Arc::clone(&count) }
    }));
    rejecting.set(true);
    parent.tell("fail", system.dead_letters());
    assert!(wait_until(|| count.lock().unwrap().is_some()));
    rejecting.set(false);
    self.state.last_error_count = count.lock().unwrap().unwrap() as i64;
    self.state.last_outcome = String::from("suspended_parent_2n_plus_1");
    self.state.system_alive = !system.is_terminated();
  }

  fn run_system_actor_of_rejected(&mut self) {
    let rejecting = Rejecting::default();
    rejecting.set(true);
    let mut system = pooled_system(rejecting.dispatchers());
    let reports = record_reports(&mut system);
    let _actor = system.actor_of(Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER));
    let terminated = wait_until(|| system.is_terminated());
    rejecting.set(false);
    self.state.system_alive = !terminated;
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.last_outcome = String::from("system_actor_of_terminated");
  }

  fn run_attached_pool_head_rejected(&mut self) {
    let rejecting = Rejecting::default();
    rejecting.set(true);
    let mut system = pooled_system(rejecting.dispatchers());
    let reports = record_reports(&mut system);
    let restarts = Arc::new(AtomicUsize::new(0));
    let parent = system.actor_of(Props::new({
      let restarts = Arc::clone(&restarts);
      move || SurvivingParent(Arc::clone(&restarts))
    }));
    let routee = CountRoutee::default();
    let router = attach(&system, &parent, pool_with_refused_head(&routee));
    router.tell("held", system.dead_letters());
    assert!(wait_until(|| restarts.load(Ordering::SeqCst) >= 1));
    router.tell("after", system.dead_letters());
    self.state.attached_routee_delivered = routee.delivered(&system);
    self.state.last_error_count = count_rejection_reports(&reports);
    rejecting.set(false);
    self.state.system_alive = !system.is_terminated();
    self.state.last_outcome = String::from("attached_pool_head_rejected_no_routee_delivery");
  }

  fn run_attached_child_refused_while_sending(&mut self) {
    let props = Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER);
    self.run_attached_refused_while_sending(props, "attached_child_refused_while_sending");
  }

  fn run_attached_pool_head_refused_while_sending(&mut self) {
    let routee = CountRoutee::default();
    let props = pool_with_refused_head(&routee);
    let system = self.run_attached_refused_while_sending(props, "attached_pool_head_refused_while_sending");
    self.state.attached_routee_delivered = routee.delivered(&system);
  }

  /// Attaches an actor whose start is refused, and sends it a message and a system message
  /// from another thread before the refused start has returned to the parent. The parent gets
  /// the refusal all the same, and fails.
  fn run_attached_refused_while_sending(&mut self, props: Props, expected_outcome: &'static str) -> ActorSystem {
    let rejecting = Rejecting::default();
    rejecting.set(true);
    let mut system = pooled_system(rejecting.dispatchers());
    let reports = record_reports(&mut system);
    let attached: Arc<Mutex<Option<ActorRef>>> = Arc::default();
    let sent = Arc::new(AtomicBool::new(false));
    let nobody = system.dead_letters();
    send_during_first_refusal(&mut system, {
      let (attached, sent) = (Arc::clone(&attached), Arc::clone(&sent));
      move || {
        assert!(wait_until(|| attached.lock().unwrap().is_some()), "the caller has the reference");
        let actor = attached.lock().unwrap().clone().expect("the attached actor");
        actor.tell("during the refusal", nobody.clone());
        actor.send_death_watch_notification(&nobody, false, false);
        sent.store(true, Ordering::SeqCst);
      }
    });
    let restarts = Arc::new(AtomicUsize::new(0));
    let parent = system.actor_of(Props::new({
      let restarts = Arc::clone(&restarts);
      move || SurvivingParent(Arc::clone(&restarts))
    }));
    *attached.lock().unwrap() = Some(attach(&system, &parent, props));
    let failed = wait_until(|| restarts.load(Ordering::SeqCst) >= 1);
    assert!(sent.load(Ordering::SeqCst), "both messages come before the parent has the refusal");
    self.state.last_error_count = count_rejection_reports(&reports);
    rejecting.set(false);
    self.state.system_alive = !system.is_terminated();
    self.state.last_outcome = String::from(if failed { expected_outcome } else { "unexpected" });
    system
  }

  /// Attaches an actor whose first run ends before its start does, and sends it three messages
  /// in between. The executor refuses every run then, until the dispatcher has reported twice.
  fn run_attached_child_kept_messages_refused(&mut self) {
    let rejecting = Rejecting::default();
    let mut system = pooled_system(rejecting.dispatchers());
    let reports = record_reports(&mut system);
    let recovers = system.function_ref("recovers-after-two", {
      let (reports, rejecting) = (Arc::clone(&reports), rejecting.clone());
      move |_, _| rejecting.set(count_rejection_reports(&reports) < 2)
    });
    system.event_stream().subscribe(Some(recovers), EventClass::of::<Error>());

    let attached: Arc<Mutex<Option<ActorRef>>> = Arc::default();
    let answered: [Arc<AtomicBool>; 3] = Default::default();
    *rejecting.behind_first.lock().unwrap() = Some(Box::new({
      let (attached, rejecting) = (Arc::clone(&attached), rejecting.clone());
      let (answered, nobody) = (answered.clone(), system.dead_letters());
      move || {
        assert!(wait_until(|| attached.lock().unwrap().is_some()), "the caller has the reference");
        let actor = attached.lock().unwrap().clone().expect("the attached actor");
        answered.into_iter().for_each(|flag| actor.tell(flag, nobody.clone()));
        rejecting.set(true);
      }
    }));
    let restarts = Arc::new(AtomicUsize::new(0));
    let parent = system.actor_of(Props::new({
      let restarts = Arc::clone(&restarts);
      move || SurvivingParent(Arc::clone(&restarts))
    }));
    let props = Props::new(|| Answers).with_dispatcher(REJECTING_DISPATCHER);
    *attached.lock().unwrap() = Some(attach(&system, &parent, props));
    let all_handled = wait_until(|| answered.iter().all(|flag| flag.load(Ordering::SeqCst)));
    rejecting.set(false);
    self.state.parent_restarts += restarts.load(Ordering::SeqCst) as i64;
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.system_alive = !system.is_terminated();
    self.state.last_outcome = String::from(if all_handled {
      "attached_child_handles_kept_messages"
    } else {
      "attached_child_kept_messages_stall"
    });
  }

  /// Attaches an actor that sends itself a message in its first run, and stops it once that
  /// run has ended and before the executor returns to the start.
  fn run_attached_child_stopped_ahead_of_own_message(&mut self) {
    let rejecting = Rejecting::default();
    let mut system = pooled_system(rejecting.dispatchers());
    let reports = record_reports(&mut system);
    let own_letters = count_own_letters(&mut system);

    let attached = stop_behind_first(&rejecting);
    let restarts = Arc::new(AtomicUsize::new(0));
    let parent = system.actor_of(Props::new({
      let restarts = Arc::clone(&restarts);
      move || SurvivingParent(Arc::clone(&restarts))
    }));
    let handled = Arc::new(Mutex::new(Vec::new()));
    let props = Props::new({
      let handled = Arc::clone(&handled);
      move || SendsItself(Arc::clone(&handled))
    });
    *attached.lock().unwrap() = Some(attach(&system, &parent, props.with_dispatcher(REJECTING_DISPATCHER)));
    let has_ended = || handled.lock().unwrap().last() == Some(&"post_stop");
    let own_message_ends = || handled.lock().unwrap().len() + own_letters.load(Ordering::SeqCst) == 2;
    let ended = wait_until(|| has_ended() && own_message_ends());

    self.state.parent_restarts += restarts.load(Ordering::SeqCst) as i64;
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.system_alive = !system.is_terminated();
    self.state.last_outcome = String::from(match handled.lock().unwrap().as_slice() {
      | ["post_stop"] if ended => "attached_child_stopped_ahead_of_own_message",
      | [OWN_MESSAGE, "post_stop"] if ended => "attached_child_own_message_overtook_terminate",
      | _ => "unexpected",
    });
  }

  /// Attaches an actor that sends itself a message in its first run to a team with an idle
  /// member, and stops it between that run and the end of its start.
  fn run_attached_team_member_leaves_own_message_to_team(&mut self) {
    let rejecting = Rejecting::default();
    let mut system = pooled_system(rejecting.team_dispatchers());
    let reports = record_reports(&mut system);
    let [by_teammate, by_itself] = [(); 2].map(|()| Arc::new(Mutex::new(Vec::new())));
    let teammate = system.actor_of(
      Props::new({
        let by_teammate = Arc::clone(&by_teammate);
        move || Teammate(Arc::clone(&by_teammate))
      })
      .with_dispatcher(REJECTING_DISPATCHER),
    );
    assert!(answers(&teammate, &system), "the teammate has started");
    let restarts = Arc::new(AtomicUsize::new(0));
    let parent = system.actor_of(Props::new({
      let restarts = Arc::clone(&restarts);
      move || SurvivingParent(Arc::clone(&restarts))
    }));

    let asked_before = rejecting.asked.load(Ordering::SeqCst);
    let attached = stop_behind_first(&rejecting);
    let asked_in_start = Arc::new(AtomicUsize::new(0));
    let stop = rejecting.behind_first.lock().unwrap().take().expect("the hook that stops the actor");
    *rejecting.behind_first.lock().unwrap() = Some(Box::new({
      let (asked, asked_in_start) = (Arc::clone(&rejecting.asked), Arc::clone(&asked_in_start));
      move || {
        asked_in_start.store(asked.load(Ordering::SeqCst) - asked_before, Ordering::SeqCst);
        stop();
      }
    }));
    let props = Props::new({
      let by_itself = Arc::clone(&by_itself);
      move || SendsItself(Arc::clone(&by_itself))
    });
    *attached.lock().unwrap() = Some(attach(&system, &parent, props.with_dispatcher(REJECTING_DISPATCHER)));
    let ended =
      wait_until(|| by_itself.lock().unwrap().last() == Some(&"post_stop") && !by_teammate.lock().unwrap().is_empty());

    self.state.parent_restarts += restarts.load(Ordering::SeqCst) as i64;
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.system_alive = !system.is_terminated();
    let handled = (by_itself.lock().unwrap().clone(), by_teammate.lock().unwrap().clone());
    let has_left_it = ended && handled == (vec!["post_stop"], vec![OWN_MESSAGE]);
    // The first run of the actor is the only one before the end of its start.
    self.state.last_outcome = String::from(match asked_in_start.load(Ordering::SeqCst) {
      | 1 if has_left_it => "attached_team_member_left_own_message_to_team",
      | 2 => "attached_team_member_message_taken_before_start",
      | _ => "unexpected",
    });
  }

  /// Attaches an actor that sends itself a message in its first run to a team, and lets that run
  /// go on beside the start. The run has looked at the system messages before `meanwhile`
  /// comes, and has the message of the actor until the start has ended.
  fn run_first_run_beside_start(&mut self, meanwhile: Meanwhile) {
    let is_full = meanwhile == Meanwhile::TerminateAndFull;
    let rejecting = Rejecting::default();
    let held = Arc::new(HeldRun { capacity: is_full.then_some(1), ..HeldRun::default() });
    let queue_type = MailboxKind::Custom(Arc::new(TeamQueueType(Arc::clone(&held))), MailboxSemantics::Unbounded);
    let mut settings = DispatchSettings::new();
    settings.set_dispatcher_mailbox_kind(REJECTING_DISPATCHER, queue_type);
    let mut system = pooled_system_with(rejecting.team_dispatchers(), settings);
    let reports = record_reports(&mut system);
    let own_letters = count_own_letters(&mut system);
    let [by_teammate, by_itself] = [(); 2].map(|()| Arc::new(Mutex::new(Vec::new())));
    let teammate = system.actor_of(
      Props::new({
        let by_teammate = Arc::clone(&by_teammate);
        move || Teammate(Arc::clone(&by_teammate))
      })
      .with_dispatcher(REJECTING_DISPATCHER),
    );
    assert!(answers(&teammate, &system), "the teammate has started");
    let busy = Arc::new(KeepBusy::default());
    if is_full {
      teammate.tell(Arc::clone(&busy), system.dead_letters());
      await_flag(&busy.is_busy, "the teammate is busy");
    }
    let restarts = Arc::new(AtomicUsize::new(0));
    let parent = system.actor_of(Props::new({
      let restarts = Arc::clone(&restarts);
      move || SurvivingParent(Arc::clone(&restarts))
    }));

    let attached: Arc<Mutex<Option<ActorRef>>> = Arc::default();
    *rejecting.beside_first.lock().unwrap() = Some(Box::new({
      let (attached, held) = (Arc::clone(&attached), Arc::clone(&held));
      move || {
        await_flag(&held.has_looked, "the first run looks at the system messages");
        assert!(wait_until(|| attached.lock().unwrap().is_some()), "the caller has the reference");
        let actor = attached.lock().unwrap().clone().expect("the attached actor");
        let message = if meanwhile == Meanwhile::Suspend { SystemMessage::Suspend } else { SystemMessage::Terminate };
        assert!(matches!(actor.send_system_message(message), Ok(true)), "the actor is not closed");
      }
    }));
    *held.with_message.lock().unwrap() = Some(Box::new({
      let (parent, teammate, nobody) = (parent.clone(), teammate, system.dead_letters());
      move || {
        // The parent starts the actor in a turn of its own and answers behind it.
        let has_started = Arc::new(AtomicBool::new(false));
        parent.tell(Arc::clone(&has_started), nobody.clone());
        await_flag(&has_started, "the start ends");
        if is_full {
          teammate.tell(FILLER, nobody);
        }
      }
    }));
    let props = Props::new({
      let by_itself = Arc::clone(&by_itself);
      move || SendsItself(Arc::clone(&by_itself))
    });
    *attached.lock().unwrap() = Some(attach(&system, &parent, props.with_dispatcher(REJECTING_DISPATCHER)));

    let has_ended = || meanwhile == Meanwhile::Suspend || by_itself.lock().unwrap().last() == Some(&"post_stop");
    let has = |handled: &Mutex<Vec<&'static str>>, text| handled.lock().unwrap().contains(&text);
    let own_message_ends =
      || has(&by_itself, OWN_MESSAGE) || has(&by_teammate, OWN_MESSAGE) || own_letters.load(Ordering::SeqCst) > 0;
    // What neither ends nor comes to the dead letters shows below.
    let _is_over = wait_until(|| has_ended() && own_message_ends());
    busy.may_go_on.store(true, Ordering::SeqCst);
    assert!(!is_full || wait_until(|| has(&by_teammate, FILLER)), "the teammate takes what fills the queue");

    self.state.parent_restarts += restarts.load(Ordering::SeqCst) as i64;
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.system_alive = !system.is_terminated();
    let ended = Ended {
      by_itself: by_itself.lock().unwrap().clone(),
      by_teammate: by_teammate.lock().unwrap().clone(),
      own_letters: own_letters.load(Ordering::SeqCst),
      queued: held.queue.get().expect("the queue of the team").number_of_messages(),
    };
    self.state.last_outcome = ended.outcome(meanwhile).to_owned();
  }

  fn run_attached_pool_start_fails(&mut self) {
    let dispatchers =
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool(2)), Throughput::new(5));
    let mut system = pooled_system(dispatchers);
    let reports = record_reports(&mut system);
    let restarts = Arc::new(AtomicUsize::new(0));
    let parent = system.actor_of(Props::new({
      let restarts = Arc::clone(&restarts);
      move || SurvivingParent(Arc::clone(&restarts))
    }));
    let routee = CountRoutee::default();
    let routee_props = Props::new({
      let routee = routee.clone();
      move || routee.clone()
    });
    let config = RouterConfig::new(PoolKind::RoundRobin, 1).with_resizer(FirstTimeFailing(AtomicBool::new(false)));
    let strategy = SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Restart);
    let router = system
      .downgrade()
      .try_spawn_child(&parent, routee_props.with_router(config), Some("attached-pool"), strategy)
      .expect("attach returns ref");
    router.tell("before the restart", system.dead_letters());
    let _ = wait_until(|| restarts.load(Ordering::SeqCst) >= 1);
    router.tell("after the restart", system.dead_letters());
    self.state.attached_routee_delivered = routee.delivered(&system);
    self.state.system_alive = !system.is_terminated();
    self.state.parent_restarts += restarts.load(Ordering::SeqCst) as i64;
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.last_outcome = String::from("attached_pool_start_failed_never_started");
  }

  fn run_refused_child_outlives_parent(&mut self) {
    let refusing = Rejecting::default();
    refusing.set(true);
    let mut system = pooled_system(refusing.dispatchers());
    let reports = record_reports(&mut system);
    // `KeepsChildren` does not stop the child as it restarts.
    struct KeepsChildren;
    impl Actor for KeepsChildren {
      fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
        Ok(())
      }
      fn pre_restart(
        &mut self,
        _context: &mut ActorContext<'_>,
        _reason: &FailureCause,
        _message: Option<&Message>,
      ) -> Result<(), ActorError> {
        Ok(())
      }
    }
    let parent = system.actor_of(Props::new(|| KeepsChildren));
    parent.tell("warmup", system.dead_letters());
    let child = system
      .downgrade()
      .try_spawn_child(
        &parent,
        Props::new(|| CountingActor).with_dispatcher(REJECTING_DISPATCHER),
        Some("refused"),
        SupervisorStrategy::default_strategy(),
      )
      .expect("attach returns ref");
    assert!(wait_until(|| count_rejection_reports(&reports) == 1));

    let ended = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&ended);
    let watcher = system.function_ref("end-recorder", move |_, message: Message| {
      if let Some(terminated) = message.downcast_ref::<Terminated>() {
        sink.lock().unwrap().push(terminated.target().clone());
      }
    });
    let lost = Arc::new(AtomicUsize::new(0));
    let (count, recipient) = (Arc::clone(&lost), child.clone());
    let letters = system.function_ref("letter-recorder", move |_, message: Message| {
      if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.recipient() == &recipient) {
        count.fetch_add(1, Ordering::SeqCst);
      }
    });
    system.event_stream().subscribe(Some(letters), EventClass::of::<DeadLetter>());
    system.watch(&watcher, &child);
    system.watch(&watcher, &parent);
    child.tell("before the end", system.dead_letters());
    system.stop(&parent);
    assert!(wait_until(|| ended.lock().unwrap().contains(&parent)), "the parent does not wait for the child");
    child.tell("after the end", system.dead_letters());
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));

    self.state.refused_child_released = ended.lock().unwrap().contains(&child) || lost.load(Ordering::SeqCst) > 0;
    self.state.system_alive = !system.is_terminated();
    self.state.last_error_count = count_rejection_reports(&reports);
    self.state.last_outcome = String::from("refused_child_outlived_parent");
    drop(system.terminate());
    assert!(wait_until(|| system.is_terminated()), "nothing waits for the refused child");
    refusing.set(false);
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "spawnPlainRejected" | "mutantPlainFreesChild" => self.run_plain_rejected(),
      | "spawnPlainUnhandled" => self.run_plain_unhandled(),
      | "spawnPoolRouterHeadRejected" | "mutantRefusedPoolOmitsUnregisteredError" => {
        self.run_router_rejected("pool_head", "pool_head_rejected_config_err");
      },
      | "spawnGroupRouterHeadRejected" => self.run_router_rejected("group_head", "group_head_rejected_config_err"),
      | "spawnFixedPoolRouteeRejected" => {
        self.run_router_rejected("fixed_routee", "fixed_pool_routee_rejected_config_err");
      },
      | "spawnResizablePoolRouteeRejected" | "mutantResizableLeaksRouterName" => {
        self.run_router_rejected("resizable_routee", "resizable_pool_routee_rejected_config_err");
      },
      | "spawnWhileSuspended" | "mutantSuspendedWrongErrorCount" => self.run_suspended_parent(),
      | "attachedPoolHeadRejected" | "mutantAttachedPoolRoutesHeldMessages" => self.run_attached_pool_head_rejected(),
      | "attachedChildRefusedWhileSending" | "mutantSenderAsksForRefusedChild" => {
        self.run_attached_child_refused_while_sending();
      },
      | "attachedPoolHeadRefusedWhileSending" | "mutantSenderAsksForRefusedPoolHead" => {
        self.run_attached_pool_head_refused_while_sending();
      },
      | "attachedChildKeptMessagesRefused" | "mutantOneRunForKeptMessages" => {
        self.run_attached_child_kept_messages_refused();
      },
      | "attachedChildStoppedAheadOfOwnMessage" | "mutantOwnMessageOvertakesTerminate" => {
        self.run_attached_child_stopped_ahead_of_own_message();
      },
      | "attachedTeamMemberLeavesOwnMessageToTeam" | "mutantTeamTakesMessageBeforeStart" => {
        self.run_attached_team_member_leaves_own_message_to_team();
      },
      | "attachedTeamMemberHandsBackOwnMessage"
      | "mutantStoppedMemberKeepsOwnMessage"
      | "mutantNobodyRunsForHandedBackMessage" => self.run_first_run_beside_start(Meanwhile::Terminate),
      | "suspendedTeamMemberHandsBackOwnMessage" | "mutantSuspendedMemberKeepsOwnMessage" => {
        self.run_first_run_beside_start(Meanwhile::Suspend);
      },
      | "fullTeamQueueRefusesOwnMessage" | "mutantRefusedOwnMessageIsLost" => {
        self.run_first_run_beside_start(Meanwhile::TerminateAndFull);
      },
      | "attachedPoolStartFails" | "mutantAttachedPoolStartsAgain" => self.run_attached_pool_start_fails(),
      | "refusedChildOutlivesParent" | "mutantRefusedChildReleased" => self.run_refused_child_outlives_parent(),
      | "systemActorOfRejected" | "mutantSystemActorOfStaysAlive" => self.run_system_actor_of_rejected(),
      | "spawnPlainUnmakeable" => self.run_plain_unmakeable(),
      | "spawnPlainUnmakeableUnhandled" | "mutantUnmakeableEndsSystem" => self.run_plain_unmakeable_unhandled(),
      | "spawnPoolRouterHeadUnmakeable" | "mutantUnmakeablePoolHeadCreated" => {
        self.run_router_unmakeable("pool_head", "pool_head_unmakeable_config_err");
      },
      | "spawnGroupRouterHeadUnmakeable" | "mutantUnmakeableLeaksRouterName" => {
        self.run_router_unmakeable("group_head", "group_head_unmakeable_config_err");
      },
      | "spawnFixedPoolRouteeUnmakeable" => {
        self.run_router_unmakeable("fixed_routee", "fixed_pool_routee_unmakeable_config_err");
      },
      | "spawnResizablePoolRouteeUnmakeable" => {
        self.run_router_unmakeable("resizable_routee", "resizable_pool_routee_unmakeable_config_err");
      },
      | "systemActorOfUnmakeable" | "mutantSystemActorOfUnmakeableStaysAlive" => self.run_system_actor_of_unmakeable(),
      | "spawnFixedPoolLaterRouteeRejected" => {
        self.run_router_rejected_after(1, "fixed_later_routee", "fixed_pool_later_routee_rejected_config_err");
      },
      | "spawnResizablePoolLaterRouteeRejected" => {
        self.run_router_rejected_after(1, "resizable_later_routee", "resizable_pool_later_routee_rejected_config_err");
      },
      | "spawnPoolResizerFails" | "mutantPartlyStartedPoolStopsRoutees" => self.run_pool_resizer_fails(),
      | "spawnPoolResizerFailsOnHeldMessage" | "mutantHeldMessageFailureStopsHead" => {
        self.run_pool_resizer_fails_on_held_message();
      },
      | "stayTerminated" => {},
      | other => panic!("unexpected Quint action: {other}"),
    }
  }
}

#[derive(Debug, Default)]
struct Trail {
  step_index: usize,
  last_action: String,
  steps_replayed: usize,
  differences: BTreeMap<(usize, String), Vec<&'static str>>,
  /// What the model and the actor system reported at the last difference.
  model_report: Report,
  actual_report: Report,
}

/// The outcome of a step, and how many errors it logged.
type Report = (String, i64);

impl PartialEq for ComparedState {
  fn eq(&self, other: &Self) -> bool {
    let (model, actual, trail) = match (&self.trail, &other.trail) {
      | (Some(trail), None) => (other, self, trail),
      | (None, Some(trail)) => (self, other, trail),
      | _ => return self.differing_fields(other).is_empty(),
    };
    let mut trail = trail.borrow_mut();
    let fields = model.differing_fields(actual);
    if !fields.is_empty() {
      let key = (trail.step_index, trail.last_action.clone());
      trail.differences.insert(key, fields);
      (trail.model_report, trail.actual_report) = (model.report(), actual.report());
    }
    true
  }
}

#[derive(Default)]
struct ReplayDriver {
  harness: Option<Harness>,
  trail: Rc<RefCell<Trail>>,
}

impl ItfReplayDriver for ReplayDriver {
  type State = ComparedState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "init" {
      self.harness = Some(Harness::new());
      let mut trail = self.trail.borrow_mut();
      trail.step_index = 0;
      trail.last_action = step.action_taken().to_owned();
    } else {
      {
        let mut trail = self.trail.borrow_mut();
        trail.step_index += 1;
        trail.steps_replayed += 1;
        trail.last_action = step.action_taken().to_owned();
      }
      self.harness.as_mut().expect("init before step").apply(step.action_taken());
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReplayDriver {
  type State = ComparedState;

  fn config() -> DriverConfig {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl State<ReplayDriver> for ComparedState {
  fn from_driver(driver: &ReplayDriver) -> QuintResult<Self> {
    let mut state = driver.harness.as_ref().map(|h| h.state.clone()).unwrap_or_default();
    state.trail = Some(Rc::clone(&driver.trail));
    Ok(state)
  }
}

fn replay_action(step_action: &str, max_samples: usize, max_steps: usize) -> Trail {
  let driver = ReplayDriver::default();
  let trail = Rc::clone(&driver.trail);
  let config = TestRunner {
    test_name: format!("rejected_actor_start {step_action}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: Some(String::from("rejected_actor_start_contract")),
      init: Some(String::from("init")),
      step: Some(String::from(step_action)),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: String::from(SEED),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{step_action} replay failed: {error:#}"));
  Rc::into_inner(trail).expect("replay finished").into_inner()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rejected_actor_start_matches_quint() {
  for action in [
    "spawnPlainRejected",
    "spawnPlainUnhandled",
    "spawnPoolRouterHeadRejected",
    "spawnGroupRouterHeadRejected",
    "spawnFixedPoolRouteeRejected",
    "spawnResizablePoolRouteeRejected",
    "spawnWhileSuspended",
    "attachedPoolHeadRejected",
    "attachedPoolStartFails",
    "attachedChildRefusedWhileSending",
    "attachedPoolHeadRefusedWhileSending",
    "attachedChildKeptMessagesRefused",
    "attachedChildStoppedAheadOfOwnMessage",
    "attachedTeamMemberLeavesOwnMessageToTeam",
    "attachedTeamMemberHandsBackOwnMessage",
    "suspendedTeamMemberHandsBackOwnMessage",
    "fullTeamQueueRefusesOwnMessage",
    "refusedChildOutlivesParent",
    "systemActorOfRejected",
    "spawnPlainUnmakeable",
    "spawnPlainUnmakeableUnhandled",
    "spawnPoolRouterHeadUnmakeable",
    "spawnGroupRouterHeadUnmakeable",
    "spawnFixedPoolRouteeUnmakeable",
    "spawnResizablePoolRouteeUnmakeable",
    "systemActorOfUnmakeable",
    "spawnFixedPoolLaterRouteeRejected",
    "spawnResizablePoolLaterRouteeRejected",
    "spawnPoolResizerFails",
    "spawnPoolResizerFailsOnHeldMessage",
  ] {
    let single = replay_action(action, 1, 1);
    assert_eq!(single.steps_replayed, 1, "{action} must replay 1 step");
    assert_eq!(single.differences, BTreeMap::new(), "{action} replay diverged: {:?}", single.differences);
  }

  let random = replay_action("step", 2, 3);
  assert!(random.steps_replayed >= 2, "random trace must replay steps");
  assert_eq!(random.differences, BTreeMap::new(), "random replay diverged: {:?}", random.differences);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn rejected_actor_start_rejects_mutants() {
  // What the model and the actor system report at step 1: the outcome and the error count.
  let reported = [
    (
      "mutantOneRunForKeptMessages",
      [("attached_child_kept_messages_stall", 1), ("attached_child_handles_kept_messages", 2)],
    ),
    (
      "mutantOwnMessageOvertakesTerminate",
      [("attached_child_own_message_overtook_terminate", 0), ("attached_child_stopped_ahead_of_own_message", 0)],
    ),
    (
      "mutantTeamTakesMessageBeforeStart",
      [("attached_team_member_message_taken_before_start", 0), ("attached_team_member_left_own_message_to_team", 0)],
    ),
    (
      "mutantStoppedMemberKeepsOwnMessage",
      [("attached_team_member_own_message_overtook_terminate", 0), ("attached_team_member_handed_back_own_message", 0)],
    ),
    (
      "mutantSuspendedMemberKeepsOwnMessage",
      [("suspended_team_member_handled_own_message", 0), ("suspended_team_member_handed_back_own_message", 0)],
    ),
    (
      "mutantNobodyRunsForHandedBackMessage",
      [("handed_back_message_left_on_the_queue", 0), ("attached_team_member_handed_back_own_message", 0)],
    ),
    ("mutantRefusedOwnMessageIsLost", [("refused_own_message_lost", 0), ("full_team_queue_refused_own_message", 0)]),
  ];
  let mutants = [
    ("mutantPlainFreesChild", vec!["childRegistered"]),
    ("mutantResizableLeaksRouterName", vec!["routerNameFree"]),
    ("mutantSuspendedWrongErrorCount", vec!["lastErrorCount"]),
    ("mutantSystemActorOfStaysAlive", vec!["systemAlive"]),
    ("mutantAttachedPoolRoutesHeldMessages", vec!["attachedRouteeDelivered"]),
    ("mutantSenderAsksForRefusedChild", vec!["lastErrorCount"]),
    ("mutantSenderAsksForRefusedPoolHead", vec!["lastErrorCount"]),
    ("mutantOneRunForKeptMessages", vec!["lastOutcome", "lastErrorCount"]),
    ("mutantOwnMessageOvertakesTerminate", vec!["lastOutcome"]),
    ("mutantTeamTakesMessageBeforeStart", vec!["lastOutcome"]),
    ("mutantStoppedMemberKeepsOwnMessage", vec!["lastOutcome"]),
    ("mutantSuspendedMemberKeepsOwnMessage", vec!["lastOutcome"]),
    ("mutantNobodyRunsForHandedBackMessage", vec!["lastOutcome"]),
    ("mutantRefusedOwnMessageIsLost", vec!["lastOutcome"]),
    ("mutantAttachedPoolStartsAgain", vec!["parentRestarts", "attachedRouteeDelivered"]),
    ("mutantRefusedChildReleased", vec!["refusedChildReleased"]),
    ("mutantRefusedPoolOmitsUnregisteredError", vec!["refusedPoolRouteesAlive", "unregisteredSuperviseError"]),
    ("mutantUnmakeableEndsSystem", vec!["systemAlive"]),
    ("mutantUnmakeableLeaksRouterName", vec!["routerNameFree"]),
    ("mutantUnmakeablePoolHeadCreated", vec!["routerNameFree", "lastOutcome", "unregisteredSuperviseError"]),
    ("mutantSystemActorOfUnmakeableStaysAlive", vec!["systemAlive"]),
    ("mutantPartlyStartedPoolStopsRoutees", vec!["refusedPoolRouteesAlive"]),
    ("mutantHeldMessageFailureStopsHead", vec!["startedHeadRunning"]),
  ];
  for (action, fields) in mutants {
    let trail = replay_action(action, 1, 1);
    let expected = BTreeMap::from([((1, String::from(action)), fields)]);
    assert_eq!(trail.differences, expected, "{action}: mutant divergence must match step, action, and field");
    let reports = [&trail.model_report, &trail.actual_report].map(|(outcome, errors)| (outcome.as_str(), *errors));
    if let Some((_, expected)) = reported.iter().find(|(mutant, _)| *mutant == action) {
      assert_eq!(reports, *expected, "{action}: step 1 must differ in these outcomes and error counts");
    }
  }
}
