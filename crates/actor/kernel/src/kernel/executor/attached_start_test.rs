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

//! An attached actor counts as started once its dispatcher has taken its first run, and only
//! the start asks for that run (`RepointableActorRef.scala:129-131`, #3873).
//!
//! The executor of the actor answers each task as the test says, so somebody can send while
//! the start is under way, and the first run can end before the start does. What the actor is
//! sent until then, also by itself, waits behind the system messages of that time (#3932).

use super::pooled_ticket_test::{executor_with, HeldPool};
use super::*;
use crate::kernel::actor::logging::{EventSink, LogEvent};
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::message_queue::UnboundedQueue;
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind};
use crate::kernel::executor::dispatcher_execution_context::DISPATCHER_LOG_SOURCE;
use crate::kernel::routing::router_config::{PoolKind, RouterConfig};
use crate::kernel::tests::StdLockFactory;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use std::sync::{Condvar, OnceLock};
use std::time::Instant;

const REFUSED_TWICE: &str = "registerForExecution was rejected twice!";
const FAILED_SEND: &str = "swallowing exception during message send";

/// What the executor does with a task.
#[derive(Clone, Copy)]
enum Answer {
  /// Runs it to its end on another thread before `execute` returns.
  Run,
  /// The same, and then somebody sends the actor these messages.
  RunThenSend(&'static [&'static str]),
  /// The same, and then somebody stops the actor that is `Shared::actor`.
  RunThenStop,
  /// Runs it on another thread up to the message that it takes, and then somebody stops the
  /// actor. The run goes on once the start has put a message on the queue of [`Halting`].
  StopDuringRun,
  /// Runs it as `Run` does, and then a thread of its own begins to stop the actor. The test
  /// gives that thread a while and goes on without it.
  RunWhileStopping,
  Refuse,
  Panic,
}

#[derive(Default)]
struct Shared {
  answers: Mutex<VecDeque<Answer>>,
  asked: AtomicUsize,
  actor: OnceLock<WeakActorRef>,
  /// Whether somebody sends the actor a message as the first refusal is reported.
  sends_at_report: AtomicBool,
  reports: Mutex<Vec<String>>,
  handled: Mutex<Vec<&'static str>>,
  halt: Halt,
  overlapping_run: Mutex<Option<thread::JoinHandle<()>>>,
  stopping: Mutex<Option<thread::JoinHandle<()>>>,
  stop_was_early: AtomicBool,
}

impl Shared {
  fn send(&self, text: &'static str) {
    self.on_another_thread(move |actor| actor.tell(text, actor.no_sender()));
  }

  fn stop(&self) {
    self.on_another_thread(|actor| assert!(actor.send_system_message(SystemMessage::Terminate).is_ok()));
  }

  fn begin_to_stop(self: &Arc<Self>) {
    let shared = Arc::clone(self);
    let stopping = thread::spawn(move || shared.stop());
    let deadline = Instant::now() + dilated(Duration::from_millis(100));
    while !stopping.is_finished() && Instant::now() < deadline {
      thread::yield_now();
    }
    self.stop_was_early.store(stopping.is_finished(), Ordering::SeqCst);
    *self.stopping.lock().unwrap() = Some(stopping);
  }

  fn stop_during(&self, task: Runnable) {
    self.halt.next.store(true, Ordering::SeqCst);
    *self.overlapping_run.lock().unwrap() = Some(thread::spawn(|| task.run()));
    self.halt.reached.wait();
    self.stop();
  }

  fn on_another_thread(&self, act: impl FnOnce(ActorRef) + Send + 'static) {
    let actor = self.actor.get().and_then(WeakActorRef::upgrade).expect("the actor is attached");
    thread::spawn(move || act(actor)).join().expect("the other thread returns");
  }
}

/// Something that happens once, and that another thread waits for.
#[derive(Default)]
struct Event(Mutex<bool>, Condvar);

impl Event {
  fn raise(&self) {
    *self.0.lock().unwrap() = true;
    self.1.notify_all();
  }

  fn wait(&self) {
    let limit = dilated(Duration::from_secs(30));
    let (raised, _) = self.1.wait_timeout_while(self.0.lock().unwrap(), limit, |raised| !*raised).unwrap();
    assert!(*raised, "the other thread hangs");
  }
}

/// Where the next run that takes a message from [`Halting`] waits for the start.
#[derive(Default)]
struct Halt {
  next: AtomicBool,
  reached: Event,
  moved: Event,
  taken: Event,
}

/// The queue of a team. It holds a run between its look at the system messages and the message
/// that it takes, and the start until the run has that message.
struct Halting {
  inner: UnboundedQueue,
  shared: Arc<Shared>,
}

impl MessageQueue for Halting {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    let put = self.inner.enqueue_classified(envelope);
    if self.shared.halt.next.load(Ordering::SeqCst) {
      self.shared.halt.moved.raise();
      self.shared.halt.taken.wait();
    }
    put
  }

  fn enqueue_first(&self, envelopes: Vec<Envelope>) -> Result<(), Vec<Envelope>> {
    self.inner.enqueue_first(envelopes)
  }

  fn dequeue(&self) -> Option<Envelope> {
    let halt = &self.shared.halt;
    if !halt.next.load(Ordering::SeqCst) {
      return self.inner.dequeue();
    }
    halt.reached.raise();
    halt.moved.wait();
    let taken = self.inner.dequeue();
    halt.taken.raise();
    taken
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

impl MessageQueueFactory for Answering {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(Halting { inner: UnboundedQueue::new(locks), shared: Arc::clone(&self.0) })
  }
}

#[derive(Clone, Default)]
struct Answering(Arc<Shared>);

impl DispatcherExecutor for Answering {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.asked.fetch_add(1, Ordering::SeqCst);
    let answer = self.0.answers.lock().unwrap().pop_front().expect("the test expects this task");
    match answer {
      | Answer::Refuse => return Err(RejectedExecution::new(task).into()),
      | Answer::Panic => panic!("the executor fails (expected)"),
      | Answer::StopDuringRun => {
        self.0.stop_during(task);
        return Ok(());
      },
      | Answer::Run | Answer::RunThenSend(_) | Answer::RunThenStop | Answer::RunWhileStopping => {},
    }
    thread::spawn(|| task.run()).join().expect("the run returns");
    match answer {
      | Answer::RunThenSend(texts) => texts.iter().for_each(|text| self.0.send(text)),
      | Answer::RunThenStop => self.0.stop(),
      | Answer::RunWhileStopping => self.0.begin_to_stop(),
      | _ => {},
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for Answering {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

impl EventSink for Answering {
  fn publish(&self, event: &dyn LogEvent) {
    // The failure of the parent has the text of the refusal as well.
    let is_dispatcher = event.log_source() == DISPATCHER_LOG_SOURCE;
    let Some(text) = event.message().filter(|text| is_dispatcher || *text == FAILED_SEND) else { return };
    self.0.reports.lock().unwrap().push(text.into());
    if self.0.sends_at_report.swap(false, Ordering::SeqCst) {
      self.0.send("during the report");
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Makes itself a function reference and sends itself a message in its first run.
struct Busy(Arc<Shared>);

impl Actor for Busy {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.add_function_ref(|_, _| {});
    let own = context.self_ref();
    own.tell("its own", own.no_sender());
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.handled.lock().unwrap().extend(message.downcast_ref::<&'static str>());
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.handled.lock().unwrap().push("post_stop");
    Ok(())
  }
}

/// Counts its restarts, and keeps its children over them.
struct Parent(Arc<AtomicUsize>);

impl Actor for Parent {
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

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A system whose dispatcher "answering" does with its tasks what `answers` say, and which
/// runs everybody else on the pool.
fn system_with(answers: &[Answer]) -> (HeldPool, Answering, Arc<Executor>) {
  system_on(Dispatchers::with_defaults(), answers)
}

/// The same with the kind that `dispatchers` gives the dispatcher "answering".
fn system_on(dispatchers: Dispatchers, answers: &[Answer]) -> (HeldPool, Answering, Arc<Executor>) {
  let (pool, answering) = (HeldPool::default(), Answering::default());
  answering.0.answers.lock().unwrap().extend(answers);
  let dispatchers = dispatchers
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
    .with_executor("answering", Arc::new(answering.clone()), Throughput::new(5));
  let executor =
    executor_with("AttachedStart", &Arc::new(ChannelBoundary::new()), dispatchers, Arc::new(StdLockFactory));
  executor.set_event_sink(Arc::new(answering.clone()));
  (pool, answering, executor)
}

/// A parent that has started an attached actor, or has failed to.
struct Attached {
  answering: Answering,
  parent_restarts: usize,
  is_started: bool,
  executor: Arc<Executor>,
}

impl Attached {
  fn new(sends_at_report: bool, answers: &[Answer]) -> Self {
    Self::below(Some("parent"), sends_at_report, answers)
  }

  /// Attaches the actor below one named `parent`, or below the guardian without a name.
  fn below(parent: Option<&str>, sends_at_report: bool, answers: &[Answer]) -> Self {
    let (pool, answering, executor) = system_with(answers);
    answering.0.sends_at_report.store(sends_at_report, Ordering::SeqCst);
    let restarts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&restarts);
    let recipe = Props::new(move || Parent(Arc::clone(&counted)));
    let parent = parent.map(|name| executor.try_spawn_user(recipe, Some(name)).unwrap());
    while pool.run_next() {}

    let shared = Arc::clone(&answering.0);
    let props = Props::new(move || Busy(Arc::clone(&shared))).with_dispatcher("answering");
    let strategy = SupervisorStrategy::default_strategy();
    let actor = match &parent {
      | Some(parent) => executor.try_spawn_child_from_weak(parent, props, Some("attached"), strategy).unwrap(),
      | None => executor.try_attach_user(props, Some("attached")).unwrap(),
    };
    answering.0.actor.set(actor.downgrade()).ok().expect("one actor");
    while pool.run_next() {}
    let is_started = actor.mailbox_endpoint().expect("the actor has its mailbox").is_started();
    Self { answering, parent_restarts: restarts.load(Ordering::SeqCst), is_started, executor }
  }

  fn asked(&self) -> usize {
    self.answering.0.asked.load(Ordering::SeqCst)
  }

  fn reports(&self) -> Vec<String> {
    self.answering.0.reports.lock().unwrap().clone()
  }

  fn handled(&self) -> Vec<&'static str> {
    self.answering.0.handled.lock().unwrap().clone()
  }
}

impl Drop for Attached {
  fn drop(&mut self) {
    self.executor.force_release();
  }
}

/// The first run has its cell, as Pekko's `ActorCell` runs before `replaceWith` swaps it in.
/// The message that the actor sends itself there waits for `replaceWith`, which asks for a run
/// of its own (`RepointableActorRef.scala:195-197`, `:224-250`).
#[test]
fn the_first_run_may_end_before_the_start_does() {
  let attached = Attached::new(false, &[Answer::Run, Answer::Run]);

  assert_eq!(attached.handled(), ["its own"]);
  assert_eq!((attached.asked(), attached.reports()), (2, vec![]));
  assert!(attached.is_started && attached.parent_restarts == 0);
}

/// The run that `replaceWith` asks for its message can be refused as any other one. The first
/// run has handled only what the start is for by then.
#[test]
fn the_first_run_leaves_the_message_of_the_actor_to_the_start() {
  let attached = Attached::new(false, &[Answer::Run, Answer::Refuse, Answer::Refuse]);

  assert_eq!(attached.handled(), [""; 0]);
  assert_eq!((attached.asked(), attached.reports()), (3, vec![REFUSED_TWICE.into(), FAILED_SEND.into()]));
  assert!(attached.is_started && attached.parent_restarts == 0);
}

/// `replaceWith` hands on what came meanwhile, each message with a task of its own
/// (`RepointableActorRef.scala:242-246`, #4033).
#[test]
fn a_message_that_comes_behind_the_first_run_gets_a_run_after_the_start() {
  let attached = Attached::new(false, &[Answer::RunThenSend(&["during the start"]), Answer::Run, Answer::Run]);

  assert_eq!(attached.handled(), ["its own", "during the start"]);
  assert_eq!((attached.asked(), attached.reports()), (3, vec![]));
  assert!(attached.is_started && attached.parent_restarts == 0);
}

/// `replaceWith` hands each message to `cell.sendMessage`, which catches its refusal alone
/// (`RepointableActorRef.scala:242-246`, `dungeon/Dispatch.scala:172-179`). So the message
/// behind the refused one asks the executor again, and its run finds both.
#[test]
fn a_message_behind_a_refused_one_gets_its_own_run() {
  let sent = Answer::RunThenSend(&["first", "second"]);
  let attached = Attached::new(false, &[sent, Answer::Refuse, Answer::Refuse, Answer::Run, Answer::Run]);

  assert_eq!(attached.handled(), ["its own", "first", "second"]);
  assert_eq!((attached.asked(), attached.reports()), (5, vec![REFUSED_TWICE.into(), FAILED_SEND.into()]));
  assert!(attached.is_started && attached.parent_restarts == 0);
}

/// Each of these refusals is one of a send and not of the start. The actor sent itself a
/// message before it counted as started, so that one waited in the `UnstartedCell` as well.
#[test]
fn refused_runs_for_messages_that_came_meanwhile_do_not_fail_the_parent() {
  let mut answers = vec![Answer::RunThenSend(&["during the start"])];
  answers.extend([Answer::Refuse; 4]);
  let attached = Attached::new(false, &answers);

  let refused_send = || [REFUSED_TWICE.into(), FAILED_SEND.into()];
  assert_eq!(attached.handled(), [""; 0]);
  assert_eq!((attached.asked(), attached.reports()), (5, [refused_send(), refused_send()].concat()));
  assert!(attached.is_started && attached.parent_restarts == 0);
}

/// The cell catches whatever else its dispatcher throws there as well.
#[test]
fn a_failed_run_for_a_message_that_came_meanwhile_does_not_fail_the_parent() {
  let attached = Attached::new(false, &[Answer::RunThenSend(&["during the start"]), Answer::Panic]);

  assert_eq!((attached.asked(), attached.reports()), (2, vec![FAILED_SEND.into()]));
  assert!(attached.is_started && attached.parent_restarts == 0);
}

/// The sender leaves its message in the cell and asks nobody (`RepointableActorRef.scala:267-290`).
#[test]
fn a_message_that_comes_while_a_refused_start_is_reported_asks_the_executor_for_nothing() {
  let attached = Attached::new(true, &[Answer::Refuse, Answer::Refuse]);

  assert_eq!((attached.asked(), attached.reports()), (2, vec![REFUSED_TWICE.into()]));
  assert_eq!(attached.handled(), [""; 0]);
  assert!(!attached.is_started && attached.parent_restarts == 1);
}

/// `Terminate` waits in the `UnstartedCell` as well, and `replaceWith` hands it to the cell
/// behind its `Create` and ahead of what the actor has sent itself
/// (`RepointableActorRef.scala:224-250`, `:292-304`, `dispatch/Mailbox.scala:262-270`, #3932).
#[test]
fn a_stop_that_comes_behind_the_first_run_ends_the_actor_ahead_of_its_own_message() {
  for parent in [Some("parent"), None] {
    let attached = Attached::below(parent, false, &[Answer::RunThenStop, Answer::Run]);

    assert_eq!(attached.handled(), ["post_stop"], "below {parent:?}");
    assert_eq!((attached.asked(), attached.reports()), (2, vec![]), "below {parent:?}");
    assert!(attached.is_started && attached.parent_restarts == 0, "below {parent:?}");
  }
}

/// A `Terminate` that comes while `replaceWith` hands the messages on waits for its lock, and
/// its sender then asks for the run itself (`RepointableActorRef.scala:292-304`, #3969).
#[test]
fn a_stop_that_comes_while_the_messages_are_handed_on_waits_for_the_start() {
  for parent in [Some("parent"), None] {
    let attached = Attached::below(parent, false, &[Answer::Run, Answer::RunWhileStopping, Answer::Run]);
    let shared = &attached.answering.0;
    let stopping = shared.stopping.lock().unwrap().take().expect("a thread stops the actor");
    stopping.join().expect("the sender returns once the actor has started");

    assert!(!shared.stop_was_early.load(Ordering::SeqCst), "below {parent:?}");
    assert_eq!(attached.handled(), ["its own", "post_stop"], "below {parent:?}");
    assert_eq!((attached.asked(), attached.reports()), (3, vec![]), "below {parent:?}");
    assert!(attached.is_started && attached.parent_restarts == 0, "below {parent:?}");
  }
}

/// Notes the messages it takes, and sends itself none.
struct Quiet(Arc<Shared>);

impl Actor for Quiet {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.handled.lock().unwrap().extend(message.downcast_ref::<&'static str>());
    Ok(())
  }
}

/// The system of [`system_with`], where the actors on "answering" share one queue.
fn balancing_system_with(answers: &[Answer]) -> (HeldPool, Answering, Arc<Executor>) {
  let team = DispatcherConfig { id: "answering".into(), kind: DispatcherKind::Balancing };
  system_on(Dispatchers::new(vec![team]), answers)
}

/// Attaches an idle [`Quiet`] to the team of "answering", and then an actor made by `props`,
/// which goes below `parent` if there is one.
fn attach_to_team(
  executor: &Executor,
  pool: &HeldPool,
  answering: &Answering,
  props: Props,
  parent: Option<&ActorRef>,
) -> [ActorRef; 2] {
  let teammate = attach_quiet(executor, pool, answering);
  [teammate, attach_behind(executor, pool, answering, props, parent)]
}

fn attach_quiet(executor: &Executor, pool: &HeldPool, answering: &Answering) -> ActorRef {
  let shared = Arc::clone(&answering.0);
  let quiet = Props::new(move || Quiet(Arc::clone(&shared)));
  let teammate = executor.try_attach_user(quiet.with_dispatcher("answering"), None).unwrap();
  while pool.run_next() {}
  assert_eq!(answering.0.asked.load(Ordering::SeqCst), 1, "the teammate has started");
  teammate
}

fn attach_behind(
  executor: &Executor,
  pool: &HeldPool,
  answering: &Answering,
  props: Props,
  parent: Option<&ActorRef>,
) -> ActorRef {
  let props = props.with_dispatcher("answering");
  let strategy = SupervisorStrategy::default_strategy();
  let actor = match parent {
    | Some(parent) => executor.try_spawn_child_from_weak(parent, props, None, strategy).unwrap(),
    | None => executor.try_attach_user(props, None).unwrap(),
  };
  answering.0.actor.set(actor.downgrade()).ok().expect("one actor");
  while pool.run_next() {}
  actor
}

/// The message of a balancing actor waits for `replaceWith` as well, which puts it on the shared
/// queue behind `Terminate` (`RepointableActorRef.scala:224-250`,
/// `BalancingDispatcher.scala:106-109`). There the rest of the team takes it. No teammate gets
/// it before the start ends, although one is idle all the time. That holds below a guardian and
/// below any other actor (`dungeon/Children.scala:64-67`).
#[test]
fn a_stop_goes_ahead_of_the_own_message_of_a_balancing_actor() {
  for is_below_actor in [false, true] {
    let answers = [Answer::Run, Answer::RunThenStop, Answer::Run, Answer::Run];
    let (pool, answering, executor) = balancing_system_with(&answers);
    let parent = is_below_actor.then(|| executor.try_spawn_user(Props::empty(), Some("parent")).unwrap());
    let shared = Arc::clone(&answering.0);
    let props = Props::new(move || Busy(Arc::clone(&shared)));
    let _team = attach_to_team(&executor, &pool, &answering, props, parent.as_ref());

    assert_eq!(*answering.0.handled.lock().unwrap(), ["post_stop", "its own"], "below an actor: {is_below_actor}");
    assert_eq!(answering.0.asked.load(Ordering::SeqCst), 4, "below an actor: {is_below_actor}");
    executor.force_release();
  }
}

/// The first run of the second actor of a team is under way while its start goes on. The run has
/// found no system message, and then `Terminate` comes and the start puts the message that the
/// actor has sent itself on the shared queue. `left` has been there before.
fn handled_around_a_stop_during_the_first_run(left: Option<&'static str>) -> Vec<&'static str> {
  // The executor refuses each run for what is left there twice: the one that its sender asks
  // for, and the one of the teammate that the actor wakes when it sends itself its message.
  let refused = left.map_or(&[][..], |_| &[Answer::Refuse; 2]);
  let answers = [&[Answer::Run][..], refused, &[Answer::StopDuringRun], refused, &[Answer::Run; 4]].concat();
  let (pool, answering, executor) = balancing_system_with(&answers);
  let mut settings = DispatchSettings::new();
  let queues = MailboxKind::Custom(Arc::new(answering.clone()), MailboxSemantics::Unbounded);
  settings.set_dispatcher_mailbox_kind("answering", queues);
  executor.set_dispatch_settings(settings);
  let teammate = attach_quiet(&executor, &pool, &answering);
  if let Some(text) = left {
    teammate.tell(text, teammate.no_sender());
  }
  let shared = Arc::clone(&answering.0);
  let _actor = attach_behind(&executor, &pool, &answering, Props::new(move || Busy(Arc::clone(&shared))), None);
  let run = answering.0.overlapping_run.lock().unwrap().take().expect("the run overlaps the start");
  run.join().expect("the run returns");
  while pool.run_next() {}

  let handled = answering.0.handled.lock().unwrap().clone();
  executor.force_release();
  handled
}

/// `replaceWith` hands `Terminate` to the cell before it puts the message on the shared queue
/// (`RepointableActorRef.scala:224-250`), also when the run has looked for system messages
/// before that. The rest of the team takes the message (#3932).
#[test]
fn a_stop_during_the_first_run_goes_ahead_of_the_own_message_of_a_balancing_actor() {
  assert_eq!(handled_around_a_stop_during_the_first_run(None), ["post_stop", "its own"]);
}

/// A message for a teammate does not wait for the start, and the run takes it as Pekko's does,
/// which looks at the system messages only behind it (`dispatch/Mailbox.scala:262-301`).
#[test]
fn a_stop_during_the_first_run_does_not_hold_up_a_message_for_a_teammate() {
  let mut handled = handled_around_a_stop_during_the_first_run(Some("for the team"));
  // The teammate takes this one at any time.
  handled.retain(|text| *text != "its own");

  assert_eq!(handled, ["for the team", "post_stop"]);
}

/// Sends itself a message and stops itself in its first run.
struct Leaving(Arc<Shared>);

impl Actor for Leaving {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let own = context.self_ref();
    own.tell("its own", own.no_sender());
    context.stop(&own);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.handled.lock().unwrap().push("taken by the actor that has stopped");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.handled.lock().unwrap().push("post_stop");
    Ok(())
  }
}

/// `replaceWith` sends what waited to the cell of an actor that has stopped as well, and the
/// shared queue takes it for the team (`RepointableActorRef.scala:242-243`). The stop comes in the
/// first run, so the start hands it on ahead of the message and asks for a run of it (`:227-240`).
#[test]
fn a_balancing_actor_that_stops_in_its_first_run_leaves_its_own_message_to_the_team() {
  let (pool, answering, executor) = balancing_system_with(&[Answer::Run; 4]);
  let shared = Arc::clone(&answering.0);
  let _team = attach_to_team(&executor, &pool, &answering, Props::new(move || Leaving(Arc::clone(&shared))), None);

  assert_eq!(*answering.0.handled.lock().unwrap(), ["post_stop", "its own"]);
  assert_eq!(answering.0.asked.load(Ordering::SeqCst), 4);
  executor.force_release();
}

/// What lies on the shared queue is no message of the actor that starts, so its first run takes
/// it, and asks for another run when it has reached its throughput
/// (`BalancingDispatcher.scala:66-88`, `dispatch/Mailbox.scala:262-270`).
#[test]
fn the_first_run_of_a_balancing_actor_takes_what_its_team_has_left() {
  // The start of the first actor asks once for the run of its message, and so does each of the
  // five sends behind it. The executor refuses each of them twice.
  let answers = [&[Answer::Run][..], &[Answer::Refuse; 12], &[Answer::Run; 2]].concat();
  let (pool, answering, executor) = balancing_system_with(&answers);
  let shared = Arc::clone(&answering.0);
  let props = Props::new(move || Busy(Arc::clone(&shared))).with_dispatcher("answering");
  let first = executor.try_attach_user(props, None).unwrap();
  while pool.run_next() {}
  assert_eq!(*answering.0.handled.lock().unwrap(), [""; 0]);
  assert_eq!(*answering.0.reports.lock().unwrap(), [REFUSED_TWICE, FAILED_SEND]);
  for _ in 0..5 {
    first.tell("more", first.no_sender());
  }

  let shared = Arc::clone(&answering.0);
  let props = Props::new(move || Quiet(Arc::clone(&shared))).with_dispatcher("answering");
  let _second = executor.try_attach_user(props, None).unwrap();
  while pool.run_next() {}

  assert_eq!(*answering.0.handled.lock().unwrap(), ["its own", "more", "more", "more", "more", "more"]);
  assert_eq!(answering.0.asked.load(Ordering::SeqCst), 15);
  executor.force_release();
}

/// Makes a pool, whose head runs on the dispatcher "answering", for each message.
struct PoolMaker(Arc<Shared>);

impl Actor for PoolMaker {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let shared = Arc::clone(&self.0);
    let router = RouterConfig::new(PoolKind::RoundRobin, 1).with_router_dispatcher("answering");
    context.actor_of(Props::new(move || Busy(Arc::clone(&shared))).with_router(router), "pool").unwrap();
    self.0.handled.lock().unwrap().push("made the pool");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.handled.lock().unwrap().push("parent's post_stop");
    Ok(())
  }
}

/// `context.actorOf` starts the head in the turn of the parent (`RepointableActorRef.scala:95-104`),
/// so the parent takes a `Terminate` that comes meanwhile only behind the start. It then finds a
/// head that has started, stops it as any other child and waits for it
/// (`dungeon/Children.scala:132-146`, `dungeon/FaultHandling.scala:180-212`).
#[test]
fn a_parent_that_is_stopped_while_the_head_of_its_pool_starts_waits_for_the_pool() {
  let (pool, answering, executor) = system_with(&[Answer::RunThenStop, Answer::Run, Answer::Run]);
  let shared = Arc::clone(&answering.0);
  let parent = executor.try_spawn_user(Props::new(move || PoolMaker(Arc::clone(&shared))), None).unwrap();
  answering.0.actor.set(parent.downgrade()).ok().expect("one actor");
  parent.tell("make it", parent.no_sender());
  while pool.run_next() {}

  assert_eq!(*answering.0.handled.lock().unwrap(), ["made the pool", "post_stop", "parent's post_stop"]);
  assert!(!executor.has_entry(&parent) && answering.0.answers.lock().unwrap().is_empty());
  executor.force_release();
}
