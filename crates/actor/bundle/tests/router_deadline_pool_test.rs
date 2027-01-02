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

//! The deadlines of a router whose actors run on a thread pool, in a system
//! that nobody drives (#2409).
//!
//! Pekko v2.0.0 books them on the system's scheduler (`TailChopping.scala:91-106`,
//! `AskSupport.scala:728`), so they come while no actor runs. The cases are not
//! ported from one spec file and are not counted in the ledger.
//!
//! The tests wait on a channel of the standard library. A test probe or the
//! system's own waits would drive the system, and so run the deadlines
//! themselves.

use std::num::NonZeroUsize;
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::{SchedulerTask, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_kernel::kernel::routing::scatter_gather::ScatterGatherFirstCompletedRoutingLogic;
use fraktor_actor_kernel::kernel::routing::tail_chopping::TailChoppingRoutingLogic;
use fraktor_actor_kernel::kernel::routing::{AskTimeoutError, Routee, Router, RoutingLogic};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const DEADLINE: Duration = Duration::from_millis(100);
const LIMIT: Duration = Duration::from_secs(5);

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

/// Creates a system whose default dispatcher has threads.
fn system(name: &str) -> ActorSystem {
  let threads = NonZeroUsize::new(3).expect("three threads");
  let factory = Arc::new(ForkJoinExecutorFactory::new(threads));
  let calling = DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let dispatchers = Dispatchers::with_defaults().with_config_if_absent(calling).with_executor(
    DEFAULT_DISPATCHER_ID,
    factory,
    Throughput::new(5),
  );
  start(name, dispatchers)
}

fn start(name: &str, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

#[derive(Debug, PartialEq, Eq)]
enum Seen {
  Asked,
  Awake,
}

/// Reports each question. The first actor asked sleeps for a second.
struct Slow {
  asked: Arc<AtomicBool>,
  seen: Sender<Seen>,
}

impl Actor for Slow {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.seen.send(Seen::Asked).unwrap_or(());
    if !self.asked.swap(true, Ordering::SeqCst) {
      thread::sleep(dilated(Duration::from_secs(1)));
      self.seen.send(Seen::Awake).unwrap_or(());
    }
    Ok(())
  }
}

/// Forwards what it receives to the test.
struct Forward(Sender<Message>);

impl Actor for Forward {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.send(message).unwrap_or(());
    Ok(())
  }
}

fn forward(system: &mut ActorSystem) -> (ActorRef, Receiver<Message>) {
  forward_on(system, DEFAULT_DISPATCHER_ID)
}

fn forward_on(system: &mut ActorSystem, dispatcher: &str) -> (ActorRef, Receiver<Message>) {
  let (sender, received) = channel();
  let props = Props::new(move || Forward(sender.clone())).with_dispatcher(dispatcher);
  (system.actor_of(props), received)
}

#[test]
fn a_tail_chopping_router_asks_the_second_routee_while_the_first_is_slow() {
  let mut system = system("TailChoppingPool");
  let (sender, seen) = channel();
  let asked = Arc::new(AtomicBool::new(false));
  let props = Props::new(move || Slow { asked: Arc::clone(&asked), seen: sender.clone() });
  let routees = (0..2).map(|_| Routee::ActorRef(system.actor_of(props.clone()))).collect();
  let router = Router::new(Arc::new(TailChoppingRoutingLogic::new(LIMIT, DEADLINE)), routees);
  let (client, _replies) = forward(&mut system);
  router.route(Message::new("question"), client, &system.dead_letters());

  let next = || seen.recv_timeout(dilated(LIMIT)).expect("a routee is asked");
  assert_eq!([next(), next()], [Seen::Asked, Seen::Asked]);
}

/// Asks `routees` through `logic` for the actor `client`.
fn ask(system: &ActorSystem, logic: Arc<dyn RoutingLogic>, routees: &[ActorRef], client: ActorRef) {
  let routees = routees.iter().cloned().map(Routee::ActorRef).collect();
  Router::new(logic, routees).route(Message::new("question"), client, &system.dead_letters());
}

fn scatter_gather(within: Duration) -> Arc<dyn RoutingLogic> {
  Arc::new(ScatterGatherFirstCompletedRoutingLogic::new(within))
}

fn tail_chopping(within: Duration, interval: Duration) -> Arc<dyn RoutingLogic> {
  Arc::new(TailChoppingRoutingLogic::new(within, interval))
}

fn is_ask_timeout(reply: &Message) -> bool {
  let cause = reply.downcast_ref::<Status>().and_then(Status::cause);
  cause.is_some_and(|cause| cause.is::<AskTimeoutError>())
}

/// Whether nothing arrives for several times the deadline.
fn stays_quiet<T>(received: &Receiver<T>) -> bool {
  received.recv_timeout(dilated(DEADLINE * 5)).is_err()
}

#[test]
fn a_scatter_gather_router_fails_when_no_routee_answers_in_time() {
  let mut system = system("ScatterGatherPool");
  let (silent, _questions) = forward(&mut system);
  let (client, replies) = forward(&mut system);
  ask(&system, scatter_gather(DEADLINE), &[silent], client);

  let reply = replies.recv_timeout(dilated(LIMIT)).expect("the failure arrives");
  assert!(is_ask_timeout(&reply), "{reply:?}");
  assert!(stays_quiet(&replies), "one failure arrives");
}

#[test]
fn a_tail_chopping_router_fails_when_no_routee_answers_in_time() {
  let mut system = system("TailChoppingPoolWithin");
  let (first, first_asked) = forward(&mut system);
  let (second, second_asked) = forward(&mut system);
  let (client, replies) = forward(&mut system);
  ask(&system, tail_chopping(DEADLINE * 3, DEADLINE), &[first, second], client);

  let reply = replies.recv_timeout(dilated(LIMIT)).expect("the failure arrives");
  assert!(is_ask_timeout(&reply), "{reply:?}");
  assert!(first_asked.try_recv().is_ok() && second_asked.try_recv().is_ok(), "both routees were asked");
  assert!(stays_quiet(&replies), "one failure arrives");
}

/// Answers each question.
struct Answer;

impl Actor for Answer {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.sender().tell("answer", context.self_ref());
    Ok(())
  }
}

fn assert_only_the_answer_arrives(name: &str, logic: Arc<dyn RoutingLogic>) {
  let mut system = system(name);
  let answering = system.actor_of(Props::new(|| Answer));
  let (client, replies) = forward(&mut system);
  ask(&system, logic, &[answering], client);

  let reply = replies.recv_timeout(dilated(LIMIT)).expect("the answer arrives");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"answer"));
  assert!(stays_quiet(&replies), "no failure arrives after the answer");
}

#[test]
fn a_scatter_gather_router_sends_no_failure_after_a_reply() {
  assert_only_the_answer_arrives("ScatterGatherPoolReply", scatter_gather(dilated(DEADLINE * 3)));
}

#[test]
fn a_tail_chopping_router_sends_no_failure_after_a_reply() {
  let (within, interval) = (dilated(DEADLINE * 3), dilated(DEADLINE));
  assert_only_the_answer_arrives("TailChoppingPoolReply", tail_chopping(within, interval));
}

/// Reports the thread it runs on.
struct OnThread(Sender<ThreadId>);

impl Actor for OnThread {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.send(thread::current().id()).unwrap_or(());
    Ok(())
  }
}

/// Starts an actor that runs on whatever thread sends to it.
fn on_calling_thread(system: &mut ActorSystem) -> (ActorRef, Receiver<ThreadId>) {
  let (sender, threads) = channel();
  let props = Props::new(move || OnThread(sender.clone())).with_dispatcher(CALLING_THREAD_DISPATCHER_ID);
  let actor = system.actor_of(props);
  actor.tell("ready?", system.dead_letters());
  threads.recv_timeout(dilated(LIMIT)).expect("the actor starts");
  (actor, threads)
}

struct InPlace;

impl TaskExecutor for InPlace {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }
}

struct ReportThread(Sender<ThreadId>);

impl SchedulerTask for ReportThread {
  fn run(&self) {
    self.0.send(thread::current().id()).unwrap_or(());
  }
}

fn thread_of_the_scheduler(system: &ActorSystem) -> ThreadId {
  let (sender, thread) = channel();
  let task = Arc::new(ReportThread(sender));
  let _booked = system.scheduler().schedule_once(DEADLINE, task, Arc::new(InPlace)).expect("the task is booked");
  thread.recv_timeout(dilated(LIMIT)).expect("the scheduler runs the task")
}

/// The expiry of an ask runs on `ExecutionContext.parasitic`
/// (`AskSupport.scala:727`), so its failure runs an actor of the calling-thread
/// dispatcher on the scheduler's thread.
#[test]
fn a_scatter_gather_failure_is_sent_on_the_schedulers_thread() {
  let mut system = system("ScatterGatherPoolCalling");
  let scheduler = thread_of_the_scheduler(&system);
  let (silent, _questions) = forward(&mut system);
  let (client, threads) = on_calling_thread(&mut system);
  ask(&system, scatter_gather(DEADLINE), &[silent], client);

  let ran_on = threads.recv_timeout(dilated(LIMIT)).expect("the failure arrives");
  assert_eq!(ran_on, scheduler);
}

/// A logic that names no dispatcher uses the default one.
#[test]
fn a_backup_request_is_sent_on_the_default_dispatcher() {
  let mut system = system("TailChoppingPoolCalling");
  let scheduler = thread_of_the_scheduler(&system);
  let (first, first_threads) = on_calling_thread(&mut system);
  let (second, second_threads) = on_calling_thread(&mut system);
  let (client, _replies) = forward(&mut system);
  ask(&system, tail_chopping(LIMIT, DEADLINE), &[first, second], client);

  for threads in [first_threads, second_threads] {
    let ran_on = threads.recv_timeout(dilated(LIMIT)).expect("the routee is asked");
    assert!(ran_on != scheduler && ran_on != thread::current().id());
  }
}

/// Occupies the thread it runs on until the test lets it go, then answers.
struct Occupy(Sender<()>, Arc<Mutex<Receiver<()>>>);

impl Actor for Occupy {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.send(()).unwrap_or(());
    self.1.lock().expect("lock the release").recv().unwrap_or(());
    context.sender().tell("answer", context.self_ref());
    Ok(())
  }
}

/// Props of an actor that occupies its thread, with the reports of its start
/// and the end that lets it go.
fn occupying() -> (Props, Receiver<()>, Sender<()>) {
  let ((started, is_started), (release, released)) = (channel(), channel());
  let released = Arc::new(Mutex::new(released));
  (Props::new(move || Occupy(started.clone(), Arc::clone(&released))), is_started, release)
}

/// Occupies the only thread of `dispatcher`.
fn occupy(system: &mut ActorSystem, dispatcher: &str) -> Sender<()> {
  let (props, is_occupied, release) = occupying();
  system.actor_of(props.with_dispatcher(dispatcher)).tell("start", system.dead_letters());
  is_occupied.recv_timeout(dilated(LIMIT)).expect("the dispatcher is occupied");
  release
}

/// Creates a system with `threads` for the default dispatcher and one thread
/// for the dispatcher `router`.
fn system_with_router_thread(name: &str, threads: usize) -> ActorSystem {
  let factory = |threads| Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(threads).expect("a thread")));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, factory(threads), Throughput::new(5))
    .with_executor("router", factory(1), Throughput::new(5));
  start(name, dispatchers)
}

#[test]
fn a_scatter_gather_failure_needs_no_thread_of_the_default_dispatcher() {
  let mut system = system_with_router_thread("ScatterGatherDefaultOccupied", 1);
  let ((client, replies), (routee, _questions)) =
    (forward_on(&mut system, "router"), forward_on(&mut system, "router"));
  let release = occupy(&mut system, DEFAULT_DISPATCHER_ID);
  ask(&system, scatter_gather(DEADLINE), &[routee], client);

  let reply = replies.recv_timeout(dilated(LIMIT / 2));
  release.send(()).expect("let the default dispatcher go");
  assert!(reply.as_ref().is_ok_and(is_ask_timeout), "{reply:?}");
}

/// Reports the address that each question wants its answer at.
struct Addressed(Sender<ActorRef>);

impl Actor for Addressed {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.send(context.sender()).unwrap_or(());
    Ok(())
  }
}

/// A question that waits for the only thread of its tail-chopping router.
///
/// The deadline of the delivery counts from the send, and that of the round
/// from the moment the thread asks the routee (`TailChopping.scala:91-104`).
struct WaitingQuestion {
  addresses: Receiver<ActorRef>,
  replies: Receiver<Message>,
  /// Lets the thread ask the routee. It is occupied again right after that.
  ask: Sender<()>,
  is_occupied: Receiver<()>,
  release: Sender<()>,
}

fn waiting_question(system: &mut ActorSystem, within: Duration) -> WaitingQuestion {
  let (sender, addresses) = channel();
  let pool = RouterConfig::new(PoolKind::TailChopping { within, interval: LIMIT * 10 }, 1);
  let props = Props::new(move || Addressed(sender.clone())).with_router(pool.with_router_dispatcher("router"));
  let router = system.actor_of(props);
  let (client, replies) = forward(system);
  let ask = occupy(system, "router");
  router.tell("question", client);
  let (next, is_occupied, release) = occupying();
  system.actor_of(next.with_dispatcher("router")).tell("start", system.dead_letters());
  WaitingQuestion { addresses, replies, ask, is_occupied, release }
}

/// The ask of a round expires on `ExecutionContext.parasitic`
/// (`AskSupport.scala:727-745`) and fails the promise (`TailChopping.scala:96`)
/// while the router's dispatcher has no thread. Only the pipe to the client
/// waits for one (`TailChopping.scala:113`). An answer that comes in between is
/// a dead letter (`AskSupport.scala:615-619`).
#[test]
fn a_round_expires_without_a_thread_of_the_routers_dispatcher() {
  let mut system = system_with_router_thread("TailChoppingLateReply", 3);
  let question = waiting_question(&mut system, dilated(DEADLINE * 3));
  question.ask.send(()).expect("let the router ask");
  let address = question.addresses.recv_timeout(dilated(LIMIT)).expect("the routee is asked");
  question.is_occupied.recv_timeout(dilated(LIMIT)).expect("the router's dispatcher is occupied");

  let asked = Instant::now();
  while !address.is_terminated() {
    assert!(asked.elapsed() < dilated(LIMIT), "the round expires");
    thread::sleep(dilated(Duration::from_millis(10)));
  }
  address.tell("answer", system.dead_letters());
  assert!(stays_quiet(&question.replies), "the failure waits for a thread");
  question.release.send(()).expect("let the router's dispatcher go");

  let reply = question.replies.recv_timeout(dilated(LIMIT)).expect("the failure arrives");
  let cause = reply.downcast_ref::<Status>().and_then(Status::cause).expect("a failure");
  let failure = cause.downcast_ref::<AskTimeoutError>().expect("a failure of an ask").message();
  assert!(failure.contains("]. Message of type [&str]."), "the round has failed, not the delivery: {failure}");
  assert!(stays_quiet(&question.replies), "one failure arrives");
}

/// Answers at the address of the question on the thread of the scheduler.
struct AnswerLate {
  addresses: Mutex<Receiver<ActorRef>>,
  is_answered: Sender<bool>,
  sender: ActorRef,
}

impl SchedulerTask for AnswerLate {
  fn run(&self) {
    let address = self.addresses.lock().expect("lock the addresses").try_recv();
    let is_waiting = address.is_ok_and(|address| {
      let is_waiting = !address.is_terminated();
      address.tell("answer", self.sender.clone());
      is_waiting
    });
    self.is_answered.send(is_waiting).unwrap_or(());
  }
}

/// The expiry of the delivery fails the promise when its task runs on the
/// router's dispatcher (`TailChopping.scala:104-105`). Until then the answer of
/// a round that still waits wins. The scheduler answers between the two
/// deadlines, so their order does not depend on how fast the test runs.
#[test]
fn a_reply_after_the_deadline_wins_while_the_expiry_waits_for_a_thread() {
  let mut system = system_with_router_thread("TailChoppingWaitingExpiry", 3);
  let (within, lag) = (dilated(DEADLINE * 10), dilated(DEADLINE * 2));
  let WaitingQuestion { addresses, replies, ask, is_occupied, release } = waiting_question(&mut system, within);
  let (is_answered, answered) = channel();
  let answer = AnswerLate { addresses: Mutex::new(addresses), is_answered, sender: system.dead_letters() };
  let _booked = system
    .scheduler()
    .schedule_once(within + lag / 2, Arc::new(answer), Arc::new(InPlace))
    .expect("the answer is booked");
  thread::sleep(lag);
  ask.send(()).expect("let the router ask");
  is_occupied.recv_timeout(dilated(LIMIT)).expect("the router's dispatcher is occupied");

  assert!(answered.recv_timeout(dilated(LIMIT)).expect("the answer is sent"), "the round still waits");
  assert!(stays_quiet(&replies), "the answer waits for a thread, as the expiry does");
  release.send(()).expect("let the router's dispatcher go");
  let reply = replies.recv_timeout(dilated(LIMIT)).expect("the answer arrives");
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"answer"), "{reply:?}");
  assert!(stays_quiet(&replies), "no failure arrives after the answer");
}

/// `TailChopping.scala:202-204` gives the logic the dispatcher of the router.
#[test]
fn a_tail_chopping_pool_runs_its_deadlines_on_the_routers_dispatcher() {
  let mut system = system_with_router_thread("TailChoppingOwnDispatcher", 1);
  let (sender, questions) = channel();
  let pool = RouterConfig::new(PoolKind::TailChopping { within: LIMIT, interval: DEADLINE }, 2);
  let props = Props::new(move || Forward(sender.clone()))
    .with_dispatcher("router")
    .with_router(pool.with_router_dispatcher("router"));
  let router = system.actor_of(props);
  let release = occupy(&mut system, DEFAULT_DISPATCHER_ID);
  router.tell("question", system.dead_letters());

  let asked = [(); 2].map(|()| questions.recv_timeout(dilated(LIMIT / 2)).is_ok());
  release.send(()).expect("let the default dispatcher go");
  assert_eq!(asked, [true, true]);
}

/// Starts a tail-chopping pool of two routees that report the thread that
/// sends to them. Its head runs on `dispatcher`.
fn pool_that_reports_senders(system: &mut ActorSystem, dispatcher: &str) -> (ActorRef, Receiver<ThreadId>) {
  let (sender, threads) = channel();
  let pool = RouterConfig::new(PoolKind::TailChopping { within: LIMIT, interval: DEADLINE }, 2);
  let props = Props::new(move || OnThread(sender.clone()))
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID)
    .with_router(pool.with_router_dispatcher(dispatcher));
  (system.actor_of(props), threads)
}

/// A calling-thread dispatcher runs a task on the thread that hands it over:
/// the one that routes for the first question, and the scheduler for the next.
#[test]
fn a_router_on_the_calling_thread_asks_on_the_schedulers_thread() {
  let mut system = system("TailChoppingRouterCalling");
  let scheduler = thread_of_the_scheduler(&system);
  let (router, threads) = pool_that_reports_senders(&mut system, CALLING_THREAD_DISPATCHER_ID);
  router.tell("question", system.dead_letters());

  let ran_on = [(); 2].map(|()| threads.recv_timeout(dilated(LIMIT)).expect("the routee is asked"));
  assert!(ran_on[0] != scheduler && ran_on[1] == scheduler, "{ran_on:?}, the scheduler is {scheduler:?}");
}

/// `createRouter` looks its dispatcher up once, and a pinned one is then one
/// thread for all the deliveries of the router (`Dispatchers.scala:395-404`).
#[test]
fn a_router_on_a_pinned_dispatcher_asks_on_one_thread() {
  let pinned = DispatcherConfig { id: "pinned".to_string(), kind: DispatcherKind::Pinned };
  let calling = DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let factory = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(3).expect("three threads")));
  let dispatchers = Dispatchers::with_defaults()
    .with_config_if_absent(calling)
    .with_config_if_absent(pinned)
    .with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let mut system = start("TailChoppingRouterPinned", dispatchers);
  let (router, threads) = pool_that_reports_senders(&mut system, "pinned");
  router.tell("question", system.dead_letters());
  router.tell("question", system.dead_letters());

  let ran_on = [(); 4].map(|()| threads.recv_timeout(dilated(LIMIT)).expect("the routee is asked"));
  assert_ne!(ran_on[0], thread::current().id());
  assert_eq!(ran_on, [ran_on[0]; 4]);
}

/// Longer than the wheel of the scheduler can count
/// (`LightArrayRevolverScheduler.scala:248-253`).
const TOO_LONG: Duration = Duration::from_secs(400 * 24 * 60 * 60);

fn assert_refused_without_a_question(name: &str, logic: Arc<dyn RoutingLogic>) {
  let mut system = system(name);
  let (routee, questions) = forward(&mut system);
  let (client, replies) = forward(&mut system);
  ask(&system, logic, &[routee], client);

  let reply = replies.recv_timeout(dilated(LIMIT)).expect("the refusal arrives");
  let cause = reply.downcast_ref::<Status>().and_then(Status::cause).expect("a failure");
  assert!(cause.to_string().contains("too far in future"), "{cause}");
  assert!(stays_quiet(&questions), "the routee is not asked");
  assert!(replies.try_recv().is_err(), "one failure arrives");
}

#[test]
fn a_scatter_gather_router_refuses_a_deadline_too_far_away() {
  assert_refused_without_a_question("ScatterGatherTooLong", scatter_gather(TOO_LONG));
}

#[test]
fn a_tail_chopping_router_refuses_a_deadline_too_far_away() {
  assert_refused_without_a_question("TailChoppingTooLong", tail_chopping(TOO_LONG, DEADLINE));
}

/// Even when the first round runs before `scheduleOnce(within)`, `ref.ask(message)(Timeout(within))`
/// rejects an out-of-range `within` before sending to the routee (`TailChopping.scala:84,96`).
#[test]
fn a_tail_chopping_router_on_calling_thread_refuses_a_deadline_too_far_away() {
  let mut system = system("TailChoppingTooLongCalling");
  let (sender, questions) = channel();
  let pool = RouterConfig::new(PoolKind::TailChopping { within: TOO_LONG, interval: DEADLINE }, 1);
  let props = Props::new(move || Forward(sender.clone()))
    .with_dispatcher(CALLING_THREAD_DISPATCHER_ID)
    .with_router(pool.with_router_dispatcher(CALLING_THREAD_DISPATCHER_ID));
  let router = system.actor_of(props);
  let (client, replies) = forward(&mut system);
  router.tell("question", client);

  let reply = replies.recv_timeout(dilated(LIMIT)).expect("the refusal arrives");
  let cause = reply.downcast_ref::<Status>().and_then(Status::cause).expect("a failure");
  assert!(cause.to_string().contains("too far in future"), "{cause}");
  assert!(stays_quiet(&questions), "the routee is not asked");
  assert!(replies.try_recv().is_err(), "one failure arrives");
}

/// `LightArrayRevolverScheduler.scala:127-132` checks the interval before the
/// first question.
#[test]
fn a_tail_chopping_router_refuses_an_interval_too_far_away() {
  assert_refused_without_a_question("TailChoppingLongInterval", tail_chopping(DEADLINE, TOO_LONG));
}

/// A default dispatcher without threads leaves the deadlines to whoever drives
/// the system, though its scheduler has a thread.
#[test]
fn a_system_driven_by_hand_runs_the_deadline_when_it_is_driven() {
  let mut system = start("ScatterGatherByHand", Dispatchers::with_defaults());
  let (silent, _questions) = forward(&mut system);
  let (client, replies) = forward(&mut system);
  system.run_until_idle();
  ask(&system, scatter_gather(DEADLINE), &[silent], client);

  assert!(stays_quiet(&replies), "nobody drives the system");
  system.run_until_idle();
  assert!(replies.try_recv().is_ok_and(|reply| is_ask_timeout(&reply)));
}

/// Starts threads that refuse every task while the flag is set.
struct Refusing(Arc<AtomicBool>);

struct RefusingExecutor(Box<dyn DispatcherExecutor>, Arc<AtomicBool>);

impl DispatcherExecutor for RefusingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.1.load(Ordering::SeqCst) {
      Err(RejectedExecution::new(task).into())
    } else {
      self.0.execute(task)
    }
  }

  fn shutdown(&self) {
    self.0.shutdown();
  }
}

impl DispatcherExecutorFactory for Refusing {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let threads = NonZeroUsize::new(1).expect("one thread");
    Box::new(RefusingExecutor(ForkJoinExecutorFactory::new(threads).create(name), Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Pekko reports a task that the dispatcher refuses and drops it
/// (`LightArrayRevolverScheduler.scala:403-413`). Each deadline has a task of
/// its own, so the others come all the same.
#[test]
fn a_refused_deadline_is_lost_and_leaves_the_others_alone() {
  let refuses = Arc::new(AtomicBool::new(false));
  let threads = NonZeroUsize::new(2).expect("two threads");
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ForkJoinExecutorFactory::new(threads)), Throughput::new(5))
    .with_executor("router", Arc::new(Refusing(Arc::clone(&refuses))), Throughput::new(5));
  let mut system = start("RouterPoolOneRefused", dispatchers);
  let within = dilated(DEADLINE * 3);
  let (sender, questions) = channel();
  let pool = RouterConfig::new(PoolKind::TailChopping { within, interval: LIMIT }, 1);
  let props = Props::new(move || Forward(sender.clone())).with_router(pool.with_router_dispatcher("router"));
  let router = system.actor_of(props);
  let (silent, _questions) = forward(&mut system);
  let ((refused, no_replies), (client, replies)) = (forward(&mut system), forward(&mut system));
  router.tell("question", refused);
  questions.recv_timeout(dilated(LIMIT)).expect("the routee is asked");
  refuses.store(true, Ordering::SeqCst);
  ask(&system, scatter_gather(within * 2), slice::from_ref(&silent), client);

  let reply = replies.recv_timeout(dilated(LIMIT)).expect("the failure arrives");
  assert!(is_ask_timeout(&reply), "{reply:?}");
  refuses.store(false, Ordering::SeqCst);
  silent.tell("run", system.dead_letters());
  assert!(stays_quiet(&no_replies), "the refused deadline is lost");
}
