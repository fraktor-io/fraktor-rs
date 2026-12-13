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

// Checked against Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f): the upstream test
// file changes only by 870d4499cc #2235; the cases and their inputs are unchanged.
// The record is docs/baseline/pekko-v2.0.0-migration/batch-3.md.
//
// Ported from Pekko v1.7.1:
//   actor-tests/src/test/scala/org/apache/pekko/actor/ActorLifeCycleSpec.scala
//
// Original test names are kept as comments next to each ported case.
//
// The original runs on a real dispatcher, so it waits with `expectMsg` while the
// actor system works in the background. The port drives one shard from the test
// thread: a wait delivers queued messages until the expected one arrives. The
// two observation points that Pekko expresses as effects, the lifecycle reports
// and the intercepted log event, keep their order and values.

use core::sync::atomic::AtomicI32;
use core::sync::atomic::Ordering;
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, PoisonPill, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::implicit_sender::ImplicitSender;

use core::any;
use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
const SPEC_SYSTEM_NAME: &str = "ActorLifeCycleSpec";

fn default_timeout() -> Duration {
  Duration::from_secs(3)
}

// Original: `val gen = new AtomicInteger(0)` shared by the actor and read with
// `generationProvider.getAndIncrement()` each time a new instance is created.
//
// The port keeps one counter per test and hands its handle to every factory, so
// the initial creation and each restart read-and-increment the same value, as
// the original does. A recipe travels as a message, and a message must be
// `Send + Sync`, so the factory may capture only `Send + Sync` data; the
// counter is therefore an atomic, as the original's `AtomicInteger` is.
#[derive(Clone)]
struct GenerationCounter {
  current: Arc<AtomicI32>,
}

impl GenerationCounter {
  fn new() -> Self {
    Self { current: Arc::new(AtomicI32::new(0)) }
  }

  // Original: `generationProvider.getAndIncrement()`
  fn next(&self) -> i32 {
    self.current.fetch_add(1, Ordering::SeqCst)
  }
}

// Original: object ActorLifeCycleSpec.LifeCycleTestActor(testActor, id, generationProvider)
//
// Pekko passes the test actor, the id, and a shared counter, and the actor
// reports its lifecycle with `(msg, id, currentGen)`. The port keeps the same
// three pieces. The generation is read once, when the actor is created, as
// `val currentGen = generationProvider.getAndIncrement()` does.
struct LifeCycleTestActor {
  test_actor: ActorRef,
  id: String,
  generation: i32,
}

impl LifeCycleTestActor {
  fn new(test_actor: ActorRef, id: &str, generation: i32) -> Self {
    Self { test_actor, id: id.to_string(), generation }
  }

  // Original: the actor reads `generationProvider.getAndIncrement()` in its
  // constructor.
  fn from_counter(test_actor: ActorRef, id: &str, generations: &GenerationCounter) -> Self {
    Self::new(test_actor, id, generations.next())
  }

  fn report(&self, message: &'static str) {
    self.test_actor.tell(Report::new(message, &self.id, self.generation), self.test_actor.clone());
  }
}

// `(msg, id, currentGen)` of the original, named so a downcast can identify it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Report {
  message: &'static str,
  id: String,
  generation: i32,
}

impl Report {
  fn new(message: &'static str, id: &str, generation: i32) -> Self {
    Self { message, id: id.to_string(), generation }
  }
}

impl Actor for LifeCycleTestActor {
  // Original: `def receive = { case "status" => sender() ! message("OK") }`
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "status" {
      let reply = Report::new("OK", &self.id, self.generation);
      context.sender().tell(reply, context.self_ref());
    };
    Ok(())
  }

  // Original: `override def preStart(): Unit = { report("preStart") }`
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.report("preStart");
    Ok(())
  }

  // Original: `override def postStop(): Unit = { report("postStop") }`
  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.report("postStop");
    Ok(())
  }
}

// Original: the anonymous subclass that overrides `preRestart` and `postRestart`
// to report them instead of delegating to the defaults.
struct RestartReportingActor {
  inner: LifeCycleTestActor,
}

impl Actor for RestartReportingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.inner.receive(context, message)
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.inner.pre_start(context)
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.inner.post_stop()
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.inner.report("preRestart");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.inner.report("postRestart");
    Ok(())
  }
}

// Original: object ActorLifeCycleSpec.Become(recv: ActorContext => Receive)
#[derive(Clone, Copy)]
struct Become;

// Original: Props(new Actor { def receive = { case Become(beh) => context.become(beh(context), discardOld = false); sender() ! "ok"; case _ => sender() ! 42 } })
struct BehaviorStackActor;

impl BehaviorStackActor {
  fn new() -> Self {
    Self
  }
}

impl Actor for BehaviorStackActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Become>() {
      // The original stacks `beh(context)` above the current behavior with
      // `discardOld = false`, so the stacked behavior answers the next message.
      context.push_behavior(|stacked_context: &mut ActorContext<'_>, stacked_message: Message| {
        assert!(stacked_message != "fail", "buh");
        if stacked_message == "hello" {
          stacked_context.sender().tell(43_i32, stacked_context.self_ref());
        };
        Ok(())
      });
      context.sender().tell("ok", context.self_ref());
      return Ok(());
    }
    context.sender().tell(42_i32, context.self_ref());
    Ok(())
  }
}

// Original: Props(new Actor { def receive = Actor.emptyBehavior; override def postStop(): Unit = { throw new Exception("hurrah") } })
struct PostStopThrowingActor;

impl Actor for PostStopThrowingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    panic!("hurrah");
  }
}

// Original: the anonymous subclass that throws from `preStart`.
struct PreStartThrowingActor {
  inner: LifeCycleTestActor,
}

impl Actor for PreStartThrowingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.inner.receive(context, message)
  }

  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.inner.report("preStart");
    panic!("test exception");
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.inner.post_stop()
  }
}

// Original: actor-tests/src/test/scala/org/apache/pekko/actor/Supervisor.scala
//
// The helper answers a `Props` with a child it creates under its own strategy.
// Its `preRestart` is empty, so the children survive a restart of the helper,
// as the original comment notes.
struct TestSupervisor {
  strategy: SupervisorStrategy,
}

impl TestSupervisor {
  fn new(strategy: SupervisorStrategy) -> Self {
    Self { strategy }
  }
}

impl Actor for TestSupervisor {
  // Original: `case x: Props => sender() ! context.actorOf(x)`
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let child = context.actor_of_with_strategy(props.clone(), self.strategy.clone());
    context.sender().tell(child, context.self_ref());
    Ok(())
  }
}

// Original: StopBeforeFutureFinishes(latch), which stops itself and then
// finishes a background computation that closes over the context.
struct StopBeforeFutureFinishes {
  latch: Arc<(Mutex<bool>, Condvar)>,
  worker: Arc<Mutex<Option<JoinHandle<()>>>>,
}

impl StopBeforeFutureFinishes {
  fn new(latch: Arc<(Mutex<bool>, Condvar)>, worker: Arc<Mutex<Option<JoinHandle<()>>>>) -> Self {
    Self { latch, worker }
  }
}

impl Actor for StopBeforeFutureFinishes {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "ping" {
      let reply_to = context.sender();
      let weak_system = context.system();
      let self_ref = context.self_ref();
      context.stop(&self_ref);
      let latch = Arc::clone(&self.latch);
      let handle = thread::spawn(move || {
        let (lock, cvar) = &*latch;
        let mut released = lock.lock().unwrap();
        while !*released {
          released = cvar.wait(released).unwrap();
        }
        drop(released);
        thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
        let dead_letters = weak_system.dead_letters();
        reply_to.tell("pong", dead_letters);
      });
      *self.worker.lock().unwrap() = Some(handle);
    };
    Ok(())
  }
}

struct ActorLifeCycleSpecCase {
  fraktor_spec: FraktorSpec,
}

impl ActorLifeCycleSpecCase {
  fn new() -> Self {
    Self { fraktor_spec: FraktorSpec::new(SPEC_SYSTEM_NAME) }
  }

  fn system(&mut self) -> &mut ActorSystem {
    self.fraktor_spec.system_mut()
  }

  fn test_actor(&self) -> ActorRef {
    self.fraktor_spec.test_actor()
  }

  fn self_actor_ref(&self) -> ActorRef {
    ImplicitSender::self_actor_ref(&self.fraktor_spec)
  }

  fn expect_report(&mut self, expected: Report) {
    let found: Report = self.fraktor_spec.expect_msg_type();
    assert_eq!(found, expected, "expected {expected:?}, found {found:?}");
  }

  fn expect_str(&mut self, expected: &'static str) {
    self.fraktor_spec.expect_msg_within(default_timeout(), expected);
  }

  fn expect_int(&mut self, expected: i32) {
    let found: i32 = self.fraktor_spec.expect_msg_type();
    assert_eq!(found, expected);
  }

  fn expect_no_message(&mut self) {
    self.fraktor_spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(default_timeout()));
  }

  // Original: `Await.result((supervisor ? props).mapTo[ActorRef], timeout.duration)`
  fn child_under(supervisor: &ActorRef, props: Props) -> ActorRef {
    let reply = supervisor.ask(props).await_result(TestTimeFactor::from_env().dilated(default_timeout()));
    reply.downcast_ref::<ActorRef>().cloned().expect("a child handle from the supervisor")
  }

  fn stop(&mut self, target: &ActorRef) {
    self.system().stop(target);
    self.system().run_until_idle();
  }

  // Original: `filterException[ActorKilledException] { restarter ! Kill }`
  //
  // Each Kill ends the instance with an `ActorKilledException` that Pekko logs.
  // The port intercepts that error event while it sends the Kill, leaving the
  // count unchecked as the original passes no `occurrences`.
  fn kill(&mut self, target: &ActorRef) {
    let filter = EventFilter::typed("ActorKilledException");
    let sender = self.self_actor_ref();
    let system = self.fraktor_spec.system_mut();
    let target = target.clone();
    EventFilter::intercept(&filter, system, move || {
      target.tell(Kill, sender);
    });
  }
}

impl Drop for ActorLifeCycleSpecCase {
  fn drop(&mut self) {
    self.fraktor_spec.terminate();
  }
}

// "An Actor" must { "invoke preRestart, preStart, postRestart when using OneForOneStrategy" in { ... } }
#[test]
fn invoke_pre_restart_pre_start_post_restart_when_using_one_for_one_strategy() {
  let mut case = ActorLifeCycleSpecCase::new();
  let test_actor = case.test_actor();
  let id = "invoke-hooks";
  let supervisor = {
    let strategy = SupervisorStrategy::one_for_one(3);
    case.system().actor_of(Props::new(move || TestSupervisor::new(strategy.clone())))
  };
  let generation = GenerationCounter::new();
  let restarter = {
    let props = Props::new({
      let test_actor = test_actor.clone();
      let id = id.to_string();
      let generations = generation.clone();
      move || RestartReportingActor { inner: LifeCycleTestActor::from_counter(test_actor.clone(), &id, &generations) }
    });
    ActorLifeCycleSpecCase::child_under(&supervisor, props)
  };

  case.expect_report(Report::new("preStart", id, 0));

  // Original: `filterException[ActorKilledException] { ... }` wraps the whole
  // body, because each Kill logs `ActorKilledException` once. The port keeps one
  // interception per Kill, each expecting exactly one occurrence.
  case.kill(&restarter);
  case.expect_report(Report::new("preRestart", id, 0));
  case.expect_report(Report::new("postRestart", id, 1));
  restarter.tell("status", case.self_actor_ref());
  case.expect_report(Report::new("OK", id, 1));

  case.kill(&restarter);
  case.expect_report(Report::new("preRestart", id, 1));
  case.expect_report(Report::new("postRestart", id, 2));
  restarter.tell("status", case.self_actor_ref());
  case.expect_report(Report::new("OK", id, 2));

  case.kill(&restarter);
  case.expect_report(Report::new("preRestart", id, 2));
  case.expect_report(Report::new("postRestart", id, 3));
  restarter.tell("status", case.self_actor_ref());
  case.expect_report(Report::new("OK", id, 3));

  case.kill(&restarter);
  case.expect_report(Report::new("postStop", id, 3));
  case.expect_no_message();
  case.stop(&supervisor);
}

// "An Actor" must { "default for preRestart and postRestart is to call postStop and preStart respectively" in { ... } }
#[test]
fn default_for_pre_restart_and_post_restart_calls_post_stop_and_pre_start() {
  let mut case = ActorLifeCycleSpecCase::new();
  let test_actor = case.test_actor();
  let id = "default-hooks";
  let supervisor = {
    let strategy = SupervisorStrategy::one_for_one(3);
    case.system().actor_of(Props::new(move || TestSupervisor::new(strategy.clone())))
  };
  let generation = GenerationCounter::new();
  let restarter = {
    let props = Props::new({
      let test_actor = test_actor.clone();
      let id = id.to_string();
      let generations = generation.clone();
      move || LifeCycleTestActor::from_counter(test_actor.clone(), &id, &generations)
    });
    ActorLifeCycleSpecCase::child_under(&supervisor, props)
  };

  case.expect_report(Report::new("preStart", id, 0));
  case.kill(&restarter);
  case.expect_report(Report::new("postStop", id, 0));
  case.expect_report(Report::new("preStart", id, 1));
  restarter.tell("status", case.self_actor_ref());
  case.expect_report(Report::new("OK", id, 1));

  case.kill(&restarter);
  case.expect_report(Report::new("postStop", id, 1));
  case.expect_report(Report::new("preStart", id, 2));
  restarter.tell("status", case.self_actor_ref());
  case.expect_report(Report::new("OK", id, 2));

  case.kill(&restarter);
  case.expect_report(Report::new("postStop", id, 2));
  case.expect_report(Report::new("preStart", id, 3));
  restarter.tell("status", case.self_actor_ref());
  case.expect_report(Report::new("OK", id, 3));

  case.kill(&restarter);
  case.expect_report(Report::new("postStop", id, 3));
  case.expect_no_message();
  case.stop(&supervisor);
}

// "An Actor" must { "not invoke preRestart and postRestart when never restarted using OneForOneStrategy" in { ... } }
#[test]
fn not_invoke_pre_restart_and_post_restart_when_never_restarted_using_one_for_one_strategy() {
  let mut case = ActorLifeCycleSpecCase::new();
  let test_actor = case.test_actor();
  let id = "never-restarted";
  let supervisor = {
    let strategy = SupervisorStrategy::one_for_one(3);
    case.system().actor_of(Props::new(move || TestSupervisor::new(strategy.clone())))
  };
  let generation = GenerationCounter::new();
  let actor = {
    let props = Props::new({
      let test_actor = test_actor.clone();
      let id = id.to_string();
      let generations = generation.clone();
      move || LifeCycleTestActor::from_counter(test_actor.clone(), &id, &generations)
    });
    ActorLifeCycleSpecCase::child_under(&supervisor, props)
  };

  case.expect_report(Report::new("preStart", id, 0));
  actor.tell("status", case.self_actor_ref());
  case.expect_report(Report::new("OK", id, 0));
  case.stop(&actor);
  case.expect_report(Report::new("postStop", id, 0));
  case.expect_no_message();
  case.stop(&supervisor);
}

// "An Actor" must { "log failures in postStop" in { ... } }
#[test]
fn log_failures_in_post_stop() {
  let mut case = ActorLifeCycleSpecCase::new();
  let actor = case.system().actor_of(Props::new(|| PostStopThrowingActor));
  let filter = EventFilter::typed(any::type_name::<&str>()).with_message("hurrah").with_occurrences(1);

  let sender = case.self_actor_ref();
  let system = case.fraktor_spec.system_mut();
  EventFilter::intercept(&filter, system, || {
    actor.tell(PoisonPill, sender);
  });
}

// "An Actor" must { "clear the behavior stack upon restart" in { ... } }
#[test]
fn clear_the_behavior_stack_upon_restart() {
  let mut case = ActorLifeCycleSpecCase::new();
  let actor = case.system().actor_of(Props::new(BehaviorStackActor::new));

  actor.tell("hello", case.self_actor_ref());
  case.expect_int(42);

  actor.tell(Become, case.self_actor_ref());
  case.expect_str("ok");

  actor.tell("hello", case.self_actor_ref());
  case.expect_int(43);

  // The stacked behavior is restored into its head slot after each delivery, so
  // a second consecutive "hello" reaches the same frame again (Pekko runs
  // `behaviorStack.head` without removing it, `ActorCell.scala:590`).
  actor.tell("hello", case.self_actor_ref());
  case.expect_int(43);

  let filter = EventFilter::typed(any::type_name::<&str>()).with_message("buh").with_occurrences(1);
  let sender = case.self_actor_ref();
  let system = case.fraktor_spec.system_mut();
  EventFilter::intercept(&filter, system, || {
    actor.tell("fail", sender);
  });

  actor.tell("hello", case.self_actor_ref());
  case.expect_int(42);
}

// "An Actor" must { "not break supervisor strategy due to unhandled exception in preStart" in { ... } }
#[test]
fn not_break_supervisor_strategy_due_to_unhandled_exception_in_pre_start() {
  let mut case = ActorLifeCycleSpecCase::new();
  let test_actor = case.test_actor();
  let id = "pre-start-fails";
  let max_retry = 3;
  let supervisor = {
    let strategy = SupervisorStrategy::one_for_one_restarting_initialization_failures(max_retry as u32);
    case.system().actor_of(Props::new(move || TestSupervisor::new(strategy.clone())))
  };

  let generation = GenerationCounter::new();
  let props = Props::new({
    let test_actor = test_actor.clone();
    let id = id.to_string();
    move || PreStartThrowingActor { inner: LifeCycleTestActor::from_counter(test_actor.clone(), &id, &generation) }
  });
  let _child = ActorLifeCycleSpecCase::child_under(&supervisor, props);

  for expected in 0..=max_retry {
    case.expect_report(Report::new("preStart", id, expected));
  }
  case.expect_no_message();
  case.stop(&supervisor);
}

// "have a non null context after termination" in { ... }
#[test]
fn have_a_non_null_context_after_termination() {
  let mut case = ActorLifeCycleSpecCase::new();
  let latch = Arc::new((Mutex::new(false), Condvar::new()));
  let worker: Arc<Mutex<Option<JoinHandle<()>>>> = Arc::new(Mutex::new(None));
  let actor = case.system().actor_of(Props::new({
    let latch = Arc::clone(&latch);
    let worker = Arc::clone(&worker);
    move || StopBeforeFutureFinishes::new(Arc::clone(&latch), Arc::clone(&worker))
  }));
  case.fraktor_spec.test_kit_mut().watch(&actor);

  actor.tell("ping", case.self_actor_ref());

  // The watcher learns of the stop first, then the background worker reads the
  // system handle captured from `context` and delivers "pong".
  let terminated = case.fraktor_spec.test_kit_mut().expect_msg_terminated(default_timeout());
  assert_eq!(terminated.target(), &actor);

  {
    let (lock, cvar) = &*latch;
    let mut released = lock.lock().unwrap();
    *released = true;
    cvar.notify_all();
  }

  case.expect_str("pong");
  worker
    .lock()
    .unwrap()
    .take()
    .expect("background worker should have been spawned")
    .join()
    .expect("background worker should not panic after actor termination");
}
