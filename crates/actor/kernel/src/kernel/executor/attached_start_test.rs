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
//! the start is under way, and the first run can end before the start does.

use super::pooled_ticket_test::{executor_with, HeldPool};
use super::*;
use crate::kernel::actor::logging::{EventSink, LogEvent};
use crate::kernel::actor::ActorContext;
use crate::kernel::executor::dispatcher_execution_context::DISPATCHER_LOG_SOURCE;
use crate::kernel::routing::router_config::{PoolKind, RouterConfig};
use crate::kernel::tests::StdLockFactory;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use std::sync::OnceLock;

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
}

impl Shared {
  fn send(&self, text: &'static str) {
    self.on_another_thread(move |actor| actor.tell(text, actor.no_sender()));
  }

  fn stop(&self) {
    self.on_another_thread(|actor| assert!(actor.send_system_message(SystemMessage::Terminate).is_ok()));
  }

  fn on_another_thread(&self, act: impl FnOnce(ActorRef) + Send + 'static) {
    let actor = self.actor.get().and_then(WeakActorRef::upgrade).expect("the actor is attached");
    thread::spawn(move || act(actor)).join().expect("the other thread returns");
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
      | Answer::Run | Answer::RunThenSend(_) | Answer::RunThenStop => {},
    }
    thread::spawn(|| task.run()).join().expect("the run returns");
    match answer {
      | Answer::RunThenSend(texts) => texts.iter().for_each(|text| self.0.send(text)),
      | Answer::RunThenStop => self.0.stop(),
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
  let (pool, answering) = (HeldPool::default(), Answering::default());
  answering.0.answers.lock().unwrap().extend(answers);
  let dispatchers = Dispatchers::with_defaults()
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
    let (pool, answering, executor) = system_with(answers);
    answering.0.sends_at_report.store(sends_at_report, Ordering::SeqCst);
    let restarts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&restarts);
    let parent = executor.try_spawn_user(Props::new(move || Parent(Arc::clone(&counted))), Some("parent")).unwrap();
    while pool.run_next() {}

    let shared = Arc::clone(&answering.0);
    let props = Props::new(move || Busy(Arc::clone(&shared))).with_dispatcher("answering");
    let strategy = SupervisorStrategy::default_strategy();
    let actor = executor.try_spawn_child_from_weak(&parent, props, Some("attached"), strategy).unwrap();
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
#[test]
fn the_first_run_may_end_before_the_start_does() {
  let attached = Attached::new(false, &[Answer::Run]);

  assert_eq!(attached.handled(), ["its own"]);
  assert_eq!((attached.asked(), attached.reports()), (1, vec![]));
  assert!(attached.is_started && attached.parent_restarts == 0);
}

/// `replaceWith` hands on what came meanwhile (`RepointableActorRef.scala:224-250`).
#[test]
fn a_message_that_comes_behind_the_first_run_gets_a_run_after_the_start() {
  let attached = Attached::new(false, &[Answer::RunThenSend(&["during the start"]), Answer::Run]);

  assert_eq!(attached.handled(), ["its own", "during the start"]);
  assert_eq!((attached.asked(), attached.reports()), (2, vec![]));
  assert!(attached.is_started && attached.parent_restarts == 0);
}

/// `replaceWith` hands each message to `cell.sendMessage`, which catches its refusal alone
/// (`RepointableActorRef.scala:242-246`, `dungeon/Dispatch.scala:172-179`). So the message
/// behind the refused one asks the executor again, and its run finds both.
#[test]
fn a_message_behind_a_refused_one_gets_its_own_run() {
  let sent = Answer::RunThenSend(&["first", "second"]);
  let attached = Attached::new(false, &[sent, Answer::Refuse, Answer::Refuse, Answer::Run]);

  assert_eq!(attached.handled(), ["its own", "first", "second"]);
  assert_eq!((attached.asked(), attached.reports()), (4, vec![REFUSED_TWICE.into(), FAILED_SEND.into()]));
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
  assert_eq!(attached.handled(), ["its own"]);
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
/// behind its `Create` (`RepointableActorRef.scala:224-250`, `:292-304`).
#[test]
fn a_stop_that_comes_behind_the_first_run_ends_the_actor_after_the_start() {
  let attached = Attached::new(false, &[Answer::RunThenStop, Answer::Run]);

  assert_eq!(attached.handled(), ["its own", "post_stop"]);
  assert_eq!((attached.asked(), attached.reports()), (2, vec![]));
  assert!(attached.is_started && attached.parent_restarts == 0);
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
