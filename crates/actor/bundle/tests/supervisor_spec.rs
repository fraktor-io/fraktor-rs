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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/SupervisorSpec.scala
//
// The design is docs/design/issue-202-supervisor-spec.md (#202). Original test
// names and lines are kept as comments next to each ported case. This file
// holds all 28 cases (#720, #747, #721, #725 and #28 / #6). The waits of the
// original (500 milliseconds, 1 second, 3 seconds and the 5-second `Timeout`)
// are kept as they are.
//
// Case 2 ("restart properly when same instance is returned", L242-292) is an
// approximation, which the owner adopted (tracked in #747). The original's `Props(childInstance)`
// hands the same instance back on every restart, and Pekko's `newActor()` takes
// that already constructed instance (ActorCell.scala L640-657, Actor.scala
// L499-508). Whether a `Props` can return the same instance cannot be checked
// in Rust: the factory returns an owned `Box<dyn Actor>`, and
// `ActorCell::restart` builds the new value before it drops the old one, so
// the old value is still in the cell when the factory runs. The port keeps one
// shared body (`ChildBody`) across restarts instead, behind a thin actor the
// factory builds anew each time, and checks every observation the original
// makes through that body on the ordinary restart path.

use core::fmt;
use core::num::NonZeroUsize;
use core::time::Duration;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::panic::panic_any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{
  Directive, FailureCause, FailureKind, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Status;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::dispatch::{
  message_queue::{MessageQueue, MessageQueueFactory},
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::routing::router_config::PoolKind;
use fraktor_actor_kernel::kernel::routing::router_config::RouterConfig;
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::ImplicitSender;

use core::any;
use core::error;
use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "SupervisorSpec";

// Original: `val Timeout = 5.seconds` (L38)
const TIMEOUT: Duration = Duration::from_secs(5);

// Original: `PingMessage`, `PongMessage` and `ExceptionMessage` (L46-48)
const PING_MESSAGE: &str = "ping";
const PONG_MESSAGE: &str = "pong";
const EXCEPTION_MESSAGE: &str = "Expected exception; to test fault-tolerance";

// Original: `org.apache.pekko.Ping`
#[derive(Clone, Debug, PartialEq)]
struct Ping;

// Original: `org.apache.pekko.Die`
#[derive(Clone, Debug, PartialEq)]
struct Die;

// Original: `case object DieReply` (L40)
#[derive(Clone, Debug, PartialEq)]
struct DieReply;

// Original: `new RuntimeException(message)`, the cause a `Status.Failure` carries.
#[derive(Clone, Debug, PartialEq)]
struct RuntimeException(&'static str);

impl fmt::Display for RuntimeException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.0)
  }
}

impl error::Error for RuntimeException {}

fn text_of(message: &Message) -> Option<&'static str> {
  message.downcast_ref::<&'static str>().copied()
}

// Original: `expectMsg("<text>")` for a text the actor builds with `+`, which
// the port sends as a `String`; `Message` compares only a `&'static str` with
// a text, so the `String` is taken and compared here.
fn expect_text(spec: &mut FraktorSpec, expected: &str) {
  let text: String = spec.expect_msg_type();
  assert_eq!(text, expected);
}

// Original: `expectMsg(Timeout, ExceptionMessage)`, the text `PingPongActor`
// sends from `postRestart(reason)` as an `Option<String>`.
fn expect_exception_message(spec: &mut FraktorSpec) {
  let received = spec.test_kit_mut().receive_n(1, TIMEOUT);
  let text = received.first().and_then(|message| message.downcast_ref::<Option<String>>());
  assert_eq!(text.and_then(Option::as_deref), Some(EXCEPTION_MESSAGE));
}

// Original: `val DilatedTimeout = Timeout.dilated` (L137)
fn dilated_timeout(spec: &FraktorSpec) -> Duration {
  spec.test_kit_settings().dilated(TIMEOUT)
}

// Original: `OneForOneStrategy(maxNrOfRetries, withinTimeRange)(List(classOf[Exception]))`
fn one_for_one(max_retries: RestartLimit, window: RestartWindow) -> SupervisorStrategy {
  SupervisorStrategy::one_for_one_with_window(max_retries, window).with_decider(|_, _| Directive::Restart)
}

// Original: `AllForOneStrategy(maxNrOfRetries, withinTimeRange)(List(classOf[Exception]))`.
// The default decider of `all_for_one_with_window` restarts.
fn all_for_one(max_retries: RestartLimit, window: RestartWindow) -> SupervisorStrategy {
  SupervisorStrategy::all_for_one_with_window(max_retries, window)
}

// Original: `class PingPongActor(sendTo: ActorRef)` (L54-71)
struct PingPongActor {
  send_to: ActorRef,
}

impl Actor for PingPongActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Ping>().is_some() {
      self.send_to.tell(PING_MESSAGE, context.self_ref());
      if context.sender() != self.send_to {
        context.sender().tell(PONG_MESSAGE, context.self_ref());
      }
    } else if message.downcast_ref::<Die>().is_some() {
      panic_any(EXCEPTION_MESSAGE);
    } else if message.downcast_ref::<DieReply>().is_some() {
      context.sender().tell(Status::failure(RuntimeException(EXCEPTION_MESSAGE)), context.self_ref());
      panic_any(EXCEPTION_MESSAGE);
    };
    Ok(())
  }

  // Original: `override def postRestart(reason: Throwable): Unit = { sendTo ! reason.getMessage }` (L68-70)
  //
  // `getMessage` is `null` for a cause without text; the port sends the
  // message as an `Option<String>`, `None` for that cause.
  fn post_restart(&mut self, context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    self.send_to.tell(reason.message().map(String::from), context.self_ref());
    Ok(())
  }
}

fn ping_pong_props(send_to: &ActorRef) -> Props {
  let send_to = send_to.clone();
  Props::new(move || PingPongActor { send_to: send_to.clone() })
}

// Original: the `Supervisor` helper of `actor-tests/.../Supervisor.scala`. It
// answers a `Props` with a child under its own strategy, and its empty
// `preRestart` keeps the children across its restart. The original's children
// have no name; the port numbers them.
struct SupervisorActor {
  strategy: SupervisorStrategy,
  created: u32,
}

impl Actor for SupervisorActor {
  // Original: `case x: Props => sender() ! context.actorOf(x)`
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("child-{}", self.created);
    self.created += 1;
    let child = context.actor_of(props.clone(), &name).expect("the supervisor starts its child");
    context.sender().tell(child, context.self_ref());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  // Original: `override def preRestart(cause: Throwable, msg: Option[Any]): Unit = {}`
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

fn supervisor_props(strategy: SupervisorStrategy) -> Props {
  Props::new(move || SupervisorActor { strategy: strategy.clone(), created: 0 })
}

// Original: `private def child(supervisor: ActorRef, props: Props): ActorRef` (L143-144)
fn child(spec: &FraktorSpec, supervisor: &ActorRef, props: Props) -> ActorRef {
  let timeout = spec.test_kit_settings().default_timeout().duration();
  let reply = supervisor.ask(props).await_result(timeout);
  reply.downcast_ref::<ActorRef>().cloned().expect("a child handle in reply to Props")
}

// Original: `def temporaryActorAllForOne` (L146-152)
fn temporary_actor_all_for_one(spec: &mut FraktorSpec) -> (ActorRef, ActorRef) {
  let test_actor = spec.test_actor();
  let supervisor =
    spec.system_mut().actor_of(supervisor_props(all_for_one(RestartLimit::new(0), RestartWindow::Unbounded)));
  let temporary_actor = child(spec, &supervisor, ping_pong_props(&test_actor));
  (temporary_actor, supervisor)
}

// The supervisors of `singleActorAllForOne` and `singleActorOneForOne`
// (L154-170): one `PingPongActor` under `strategy`.
fn single_actor(spec: &mut FraktorSpec, strategy: SupervisorStrategy) -> (ActorRef, ActorRef) {
  let test_actor = spec.test_actor();
  let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));
  let pingpong = child(spec, &supervisor, ping_pong_props(&test_actor));
  (pingpong, supervisor)
}

// Original: `def singleActorAllForOne` (L154-161)
fn single_actor_all_for_one(spec: &mut FraktorSpec) -> (ActorRef, ActorRef) {
  let window = RestartWindow::Within(dilated_timeout(spec));
  single_actor(spec, all_for_one(RestartLimit::new(3), window))
}

// Original: `def singleActorOneForOne` (L163-170)
fn single_actor_one_for_one(spec: &mut FraktorSpec) -> (ActorRef, ActorRef) {
  let window = RestartWindow::Within(dilated_timeout(spec));
  single_actor(spec, one_for_one(RestartLimit::new(3), window))
}

// The supervisors of `multipleActorsAllForOne` and `multipleActorsOneForOne`
// (L172-192): three `PingPongActor`s under `strategy`.
fn multiple_actors(spec: &mut FraktorSpec, strategy: SupervisorStrategy) -> (ActorRef, ActorRef, ActorRef, ActorRef) {
  let test_actor = spec.test_actor();
  let supervisor = spec.system_mut().actor_of(supervisor_props(strategy));
  let pingpong1 = child(spec, &supervisor, ping_pong_props(&test_actor));
  let pingpong2 = child(spec, &supervisor, ping_pong_props(&test_actor));
  let pingpong3 = child(spec, &supervisor, ping_pong_props(&test_actor));
  (pingpong1, pingpong2, pingpong3, supervisor)
}

// Original: `def multipleActorsAllForOne` (L172-181)
fn multiple_actors_all_for_one(spec: &mut FraktorSpec) -> (ActorRef, ActorRef, ActorRef, ActorRef) {
  let window = RestartWindow::Within(dilated_timeout(spec));
  multiple_actors(spec, all_for_one(RestartLimit::new(3), window))
}

// Original: `def multipleActorsOneForOne` (L183-192)
fn multiple_actors_one_for_one(spec: &mut FraktorSpec) -> (ActorRef, ActorRef, ActorRef, ActorRef) {
  let window = RestartWindow::Within(dilated_timeout(spec));
  multiple_actors(spec, one_for_one(RestartLimit::new(3), window))
}

// Original: `def nestedSupervisorsAllForOne` (L194-207)
fn nested_supervisors_all_for_one(spec: &mut FraktorSpec) -> (ActorRef, ActorRef, ActorRef, ActorRef) {
  let test_actor = spec.test_actor();
  let window = RestartWindow::Within(dilated_timeout(spec));
  let top_supervisor = spec.system_mut().actor_of(supervisor_props(all_for_one(RestartLimit::new(3), window)));
  let pingpong1 = child(spec, &top_supervisor, ping_pong_props(&test_actor));

  // Original: `AllForOneStrategy(maxNrOfRetries = 3, withinTimeRange = DilatedTimeout)(Nil)`.
  // `makeDecider` on an empty list escalates every failure.
  let middle_strategy = all_for_one(RestartLimit::new(3), window).with_decider(|_, _| Directive::Escalate);
  let middle_supervisor = child(spec, &top_supervisor, supervisor_props(middle_strategy));
  let pingpong2 = child(spec, &middle_supervisor, ping_pong_props(&test_actor));
  let pingpong3 = child(spec, &middle_supervisor, ping_pong_props(&test_actor));

  (pingpong1, pingpong2, pingpong3, top_supervisor)
}

// Original: `intercept[RuntimeException] { Await.result(<ask>, DilatedTimeout) }`.
// The `Status.Failure` reply fails the ask with its cause.
fn expect_failed_with_runtime_exception(outcome: Result<Message, AskError>) {
  let error = outcome.expect_err("the ask fails with the Status.Failure the actor replied");
  let AskError::Failed(cause) = error else {
    panic!("expected AskError::Failed, got {error:?}");
  };
  assert!(cause.downcast_ref::<RuntimeException>().is_some(), "expected a RuntimeException, got {cause}");
}

// Original: `def ping(pingPongActor: ActorRef)` (L215-218)
fn ping(spec: &mut FraktorSpec, ping_pong_actor: &ActorRef) {
  let timeout = dilated_timeout(spec);
  let reply = ping_pong_actor.ask(Ping).await_result(timeout);
  assert_eq!(text_of(&reply), Some(PONG_MESSAGE));
  spec.expect_msg_within(TIMEOUT, &PING_MESSAGE);
}

// Original: `def kill(pingPongActor: ActorRef)` (L220-224)
fn kill(spec: &mut FraktorSpec, ping_pong_actor: &ActorRef) {
  let timeout = dilated_timeout(spec);
  let result = ping_pong_actor.ask(DieReply);
  expect_exception_message(spec); // this is sent from PingPongActor's postRestart()
  expect_failed_with_runtime_exception(result.try_await_result(timeout));
}

// Original: `def killExpectNoRestart(pingPongActor: ActorRef)` (L226-230)
fn kill_expect_no_restart(spec: &mut FraktorSpec, ping_pong_actor: &ActorRef) {
  let timeout = dilated_timeout(spec);
  let result = ping_pong_actor.ask(DieReply);
  spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(500)));
  expect_failed_with_runtime_exception(result.try_await_result(timeout));
}

// Original: `class Master(sendTo: ActorRef)` (L73-85)
struct Master {
  send_to: ActorRef,
  temp: Option<ActorRef>,
}

impl Actor for Master {
  // Original: `val temp = context.watch(context.actorOf(Props(new PingPongActor(sendTo))))`
  // in the constructor. The port's recipe has no context, so `pre_start`
  // creates it.
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let temp = context.actor_of(ping_pong_props(&self.send_to), "temp").expect("the master starts temp");
    self.temp = Some(context.watch(&temp)?);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let temp = self.temp.clone().expect("temp was created in pre_start");
    if message.downcast_ref::<Die>().is_some() {
      // Original: `case Die => temp.forward(Die)`
      temp.tell(Die, context.sender());
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      // Original: `case Terminated(`temp`) => sendTo ! "terminated"`
      if terminated.target() == &temp {
        self.send_to.tell("terminated", context.self_ref());
      }
    };
    Ok(())
    // Original: `case Status.Failure(_) => /*Ignore*/`
  }

  // Original: `override val supervisorStrategy = OneForOneStrategy(maxNrOfRetries = 0)(List(classOf[Exception]))`
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    one_for_one(RestartLimit::new(0), RestartWindow::Unbounded)
  }
}

// "A supervisor" must {
//   "not restart child more times than permitted" in { ... } (L234-240)
// }
#[test]
fn not_restart_child_more_times_than_permitted() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let sender = ImplicitSender::self_actor_ref(&spec);
  let master = spec.system_mut().actor_of(Props::new(move || Master { send_to: test_actor.clone(), temp: None }));

  master.tell(Die, sender);
  spec.expect_msg_within(Duration::from_secs(3), &"terminated");
  spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  spec.terminate();
}

// Original: the members of `lazy val childInstance = new Actor { ... }`. They
// stay in one value across every restart, as the original's single instance
// keeps them.
struct ChildBody {
  test_actor: ActorRef,
  pre_restarts: u32,
  post_restarts: u32,
  pre_starts: u32,
  post_stops: u32,
}

impl ChildBody {
  // Original: `case "crash" => { testActor ! "crashed"; throw new RuntimeException("Expected") }`
  // and `case "ping" => sender() ! "pong"`. Returns whether the message asks to
  // crash, so the caller panics after it has released the body.
  fn receive(&mut self, context: &mut ActorContext<'_>, message: &Message) -> bool {
    match text_of(message) {
      | Some("crash") => {
        self.test_actor.tell("crashed", context.self_ref());
        true
      },
      | Some("ping") => {
        context.sender().tell("pong", context.self_ref());
        false
      },
      | _ => false,
    }
  }
}

// The thin actor the factory builds on every start and restart. Every hook
// goes to the shared body; the panic of "crash" happens after the lock is
// released, so the body's lock is never poisoned.
struct SharedInstance {
  body: Arc<Mutex<ChildBody>>,
}

impl SharedInstance {
  fn body(&self) -> MutexGuard<'_, ChildBody> {
    self.body.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

impl Actor for SharedInstance {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let crash = self.body().receive(context, &message);
    if crash {
      panic_any("Expected");
    };
    Ok(())
  }

  // Original: `override def preStart(): Unit = { preStarts += 1; testActor ! ("preStart" + preStarts) }`
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let mut body = self.body();
    body.pre_starts += 1;
    body.test_actor.tell(format!("preStart{}", body.pre_starts), context.self_ref());
    Ok(())
  }

  // Original: `override def preRestart(reason: Throwable, message: Option[Any]): Unit = {
  //   preRestarts += 1; testActor ! ("preRestart" + preRestarts) }`
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let mut body = self.body();
    body.pre_restarts += 1;
    body.test_actor.tell(format!("preRestart{}", body.pre_restarts), context.self_ref());
    Ok(())
  }

  // Original: `override def postRestart(reason: Throwable): Unit = {
  //   postRestarts += 1; testActor ! ("postRestart" + postRestarts) }`
  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let mut body = self.body();
    body.post_restarts += 1;
    body.test_actor.tell(format!("postRestart{}", body.post_restarts), context.self_ref());
    Ok(())
  }

  // Original: `override def postStop(): Unit = { postStops += 1; testActor ! ("postStop" + postStops) }`
  fn post_stop(&mut self) -> Result<(), ActorError> {
    let mut body = self.body();
    body.post_stops += 1;
    let test_actor = body.test_actor.clone();
    test_actor.tell(format!("postStop{}", body.post_stops), test_actor.clone());
    Ok(())
  }
}

// Original: the anonymous master of case 2. It creates the child in its
// constructor and forwards every message to it.
struct SameInstanceMaster {
  child_props: Props,
  child: Option<ActorRef>,
}

impl Actor for SameInstanceMaster {
  // Original: `val child = context.actorOf(Props(childInstance))`. The port's
  // recipe has no context, so `pre_start` creates it.
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.child = Some(context.actor_of(self.child_props.clone(), "child").expect("the master starts its child"));
    Ok(())
  }

  // Original: `case msg => child.forward(msg)`. The case sends only text.
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let child = self.child.clone().expect("the child was created in pre_start");
    if let Some(text) = text_of(&message) {
      child.tell(text, context.sender());
    };
    Ok(())
  }

  // Original: `OneForOneStrategy(maxNrOfRetries = restarts)(List(classOf[Exception]))`
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    one_for_one(RestartLimit::new(3), RestartWindow::Unbounded)
  }
}

// "restart properly when same instance is returned" in { ... }
//
// Observations of the original, one per step:
// O1 the first start sends "preStart1" once
// O2 a ping before any crash is answered
// O3 each of three crashes sends "crashed", "preRestart" i, "postRestart" i
//    with i going 1, 2, 3 on the same body, and a ping after it is answered
// O4 the fourth crash sends "crashed" and "postStop1", and the child stops
// O5 exactly four `RuntimeException("Expected")` events
// O6 nothing more arrives within one second
#[test]
fn restart_properly_when_same_instance_is_returned() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let sender = ImplicitSender::self_actor_ref(&spec);
  let restarts: usize = 3; // max number of restarts

  // Original: `lazy val childInstance = new Actor { ... }`
  let body =
    Arc::new(Mutex::new(ChildBody { test_actor, pre_restarts: 0, post_restarts: 0, pre_starts: 0, post_stops: 0 }));
  let child_props = Props::new(move || SharedInstance { body: Arc::clone(&body) });
  let master = spec
    .system_mut()
    .actor_of(Props::new(move || SameInstanceMaster { child_props: child_props.clone(), child: None }));

  // O1
  expect_text(&mut spec, "preStart1");

  // O2
  master.tell("ping", sender.clone());
  spec.expect_msg(&"pong");

  // O5: `filterEvents(EventFilter[RuntimeException]("Expected", occurrences = restarts + 1))`
  let filter = EventFilter::typed(any::type_name::<&str>()).with_message("Expected").with_occurrences(restarts + 1);
  spec.filter_events(&[filter], |spec| {
    // O3
    for i in 1..=restarts {
      master.tell("crash", sender.clone());
      spec.expect_msg(&"crashed");

      expect_text(spec, &format!("preRestart{i}"));
      expect_text(spec, &format!("postRestart{i}"));

      master.tell("ping", sender.clone());
      spec.expect_msg(&"pong");
    }
    // O4
    master.tell("crash", sender.clone());
    spec.expect_msg(&"crashed");
    expect_text(spec, "postStop1");
  });

  // O6
  spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  spec.terminate();
}

// "not restart temporary actor" in { ... } (L294-300)
#[test]
fn not_restart_temporary_actor() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (temporary_actor, _) = temporary_actor_all_for_one(&mut spec);
  let timeout = dilated_timeout(&spec);

  expect_failed_with_runtime_exception(temporary_actor.ask(DieReply).try_await_result(timeout));

  spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  spec.terminate();
}

// "start server for nested supervisor hierarchy" in { ... } (L302-306)
#[test]
fn start_server_for_nested_supervisor_hierarchy() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (actor1, _, _, _) = nested_supervisors_all_for_one(&mut spec);
  ping(&mut spec, &actor1);
  spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  spec.terminate();
}

// "kill single actor OneForOne" in { ... } (L308-311)
#[test]
fn kill_single_actor_one_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (actor, _) = single_actor_one_for_one(&mut spec);
  kill(&mut spec, &actor);
  spec.terminate();
}

// "call-kill-call single actor OneForOne" in { ... } (L313-318)
#[test]
fn call_kill_call_single_actor_one_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (actor, _) = single_actor_one_for_one(&mut spec);
  ping(&mut spec, &actor);
  kill(&mut spec, &actor);
  ping(&mut spec, &actor);
  spec.terminate();
}

// "kill single actor AllForOne" in { ... } (L320-323)
#[test]
fn kill_single_actor_all_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (actor, _) = single_actor_all_for_one(&mut spec);
  kill(&mut spec, &actor);
  spec.terminate();
}

// "call-kill-call single actor AllForOne" in { ... } (L325-330)
#[test]
fn call_kill_call_single_actor_all_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (actor, _) = single_actor_all_for_one(&mut spec);
  ping(&mut spec, &actor);
  kill(&mut spec, &actor);
  ping(&mut spec, &actor);
  spec.terminate();
}

// "kill multiple actors OneForOne 1" in { ... } (L332-335)
#[test]
fn kill_multiple_actors_one_for_one_1() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (actor1, _, _, _) = multiple_actors_one_for_one(&mut spec);
  kill(&mut spec, &actor1);
  spec.terminate();
}

// "kill multiple actors OneForOne 2" in { ... } (L337-340)
#[test]
fn kill_multiple_actors_one_for_one_2() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (_, _, actor3, _) = multiple_actors_one_for_one(&mut spec);
  kill(&mut spec, &actor3);
  spec.terminate();
}

// "call-kill-call multiple actors OneForOne" in { ... } (L342-354)
#[test]
fn call_kill_call_multiple_actors_one_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (actor1, actor2, actor3, _) = multiple_actors_one_for_one(&mut spec);

  ping(&mut spec, &actor1);
  ping(&mut spec, &actor2);
  ping(&mut spec, &actor3);

  kill(&mut spec, &actor2);

  ping(&mut spec, &actor1);
  ping(&mut spec, &actor2);
  ping(&mut spec, &actor3);
  spec.terminate();
}

// "kill multiple actors AllForOne" in { ... } (L356-364)
#[test]
fn kill_multiple_actors_all_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (_, actor2, _, _) = multiple_actors_all_for_one(&mut spec);

  kill(&mut spec, &actor2);

  // and two more exception messages
  expect_exception_message(&mut spec);
  expect_exception_message(&mut spec);
  spec.terminate();
}

// "call-kill-call multiple actors AllForOne" in { ... } (L366-382)
#[test]
fn call_kill_call_multiple_actors_all_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (actor1, actor2, actor3, _) = multiple_actors_all_for_one(&mut spec);

  ping(&mut spec, &actor1);
  ping(&mut spec, &actor2);
  ping(&mut spec, &actor3);

  kill(&mut spec, &actor2);

  // and two more exception messages
  expect_exception_message(&mut spec);
  expect_exception_message(&mut spec);

  ping(&mut spec, &actor1);
  ping(&mut spec, &actor2);
  ping(&mut spec, &actor3);
  spec.terminate();
}

// "one-way kill single actor OneForOne" in { ... } (L384-389)
#[test]
fn one_way_kill_single_actor_one_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let sender = ImplicitSender::self_actor_ref(&spec);
  let (actor, _) = single_actor_one_for_one(&mut spec);

  actor.tell(Die, sender);
  expect_exception_message(&mut spec);
  spec.terminate();
}

// "one-way call-kill-call single actor OneForOne" in { ... } (L391-401)
#[test]
fn one_way_call_kill_call_single_actor_one_for_one() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let sender = ImplicitSender::self_actor_ref(&spec);
  let (actor, _) = single_actor_one_for_one(&mut spec);

  actor.tell(Ping, sender.clone());
  actor.tell(Die, sender.clone());
  actor.tell(Ping, sender);

  spec.expect_msg_within(TIMEOUT, &PING_MESSAGE);
  expect_exception_message(&mut spec);
  spec.expect_msg_within(TIMEOUT, &PING_MESSAGE);
  spec.terminate();
}

// "restart killed actors in nested supervisor hierarchy" in { ... } (L403-419)
#[test]
fn restart_killed_actors_in_nested_supervisor_hierarchy() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (actor1, actor2, actor3, _) = nested_supervisors_all_for_one(&mut spec);

  ping(&mut spec, &actor1);
  ping(&mut spec, &actor2);
  ping(&mut spec, &actor3);

  kill(&mut spec, &actor2);

  // and two more exception messages
  expect_exception_message(&mut spec);
  expect_exception_message(&mut spec);

  ping(&mut spec, &actor1);
  ping(&mut spec, &actor2);
  ping(&mut spec, &actor3);
  spec.terminate();
}

// Original: the anonymous `dyingProps` actor of "attempt restart when exception
// during restart" (L426-441). Its constructor throws on every third instance
// from the second, and its `preRestart` throws on every third instance from
// the first.
struct DyingActor {
  init: usize,
}

impl Actor for DyingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Ping>().is_some() {
      // Original: `case Ping => sender() ! PongMessage`
      context.sender().tell(PONG_MESSAGE, context.self_ref());
    } else if message.downcast_ref::<DieReply>().is_some() {
      // Original: `case DieReply => val e = new RuntimeException("Expected");
      //   sender() ! Status.Failure(e); throw e`
      context.sender().tell(Status::failure(RuntimeException("Expected")), context.self_ref());
      panic_any("Expected");
    };
    Ok(())
  }

  // Original: `override def preRestart(cause: Throwable, msg: Option[Any]): Unit = {
  //   if (init % 3 == 0) throw new IllegalStateException("Don't wanna!") }`
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    if self.init.is_multiple_of(3) {
      panic_any("Don't wanna!");
    };
    Ok(())
  }
}

// "attempt restart when exception during restart" in { ... } (L421-460)
//
// The first instance (init 0) fails on `DieReply`, and its `pre_restart`
// fails as well, which is published as a `PreRestartException` while the
// restart goes on. The second instance (init 1) fails in its recipe, which the
// parent decides as a `PostRestartException` and restarts. That restart skips
// `pre_restart` of the failed restart, and the third instance (init 2) answers.
#[test]
fn attempt_restart_when_exception_during_restart() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let sender = ImplicitSender::self_actor_ref(&spec);
  let inits = Arc::new(AtomicUsize::new(0));
  let supervisor = spec
    .system_mut()
    .actor_of(supervisor_props(one_for_one(RestartLimit::new(3), RestartWindow::Within(Duration::from_secs(10)))));

  // Original: `val init = inits.getAndIncrement(); if (init % 3 == 1) throw new
  // IllegalStateException("Don't wanna!")` in the constructor, which the
  // recipe is.
  let dying_props = {
    let inits = Arc::clone(&inits);
    Props::new(move || {
      let init = inits.fetch_add(1, Ordering::SeqCst);
      if init % 3 == 1 {
        panic_any("Don't wanna!");
      }
      DyingActor { init }
    })
  };
  supervisor.tell(dying_props, sender.clone());
  let dying_actor: ActorRef = spec.expect_msg_type();

  let timeout = dilated_timeout(&spec);
  let filters = [
    EventFilter::typed(any::type_name::<&str>()).with_message("Expected").with_occurrences(1),
    EventFilter::typed("PreRestartException").with_message("Don't wanna!").with_occurrences(1),
    EventFilter::typed("PostRestartException").with_message("Don't wanna!").with_occurrences(1),
  ];
  spec.filter_events(&filters, |_spec| {
    expect_failed_with_runtime_exception(dying_actor.ask(DieReply).try_await_result(timeout));
  });

  dying_actor.tell(Ping, sender);
  spec.expect_msg(&PONG_MESSAGE);

  assert_eq!(inits.load(Ordering::SeqCst), 3);

  spec.system_mut().stop(&supervisor);
  spec.terminate();
}

// Original: `TestLatch`, awaited inside the child's `receive` without driving
// the system on the child's worker thread.
#[derive(Clone, Default)]
struct BlockingLatch(Arc<(Mutex<bool>, Condvar)>);

impl BlockingLatch {
  fn count_down(&self) {
    let (opened, signal) = &*self.0;
    *opened.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = true;
    signal.notify_all();
  }

  fn ready(&self, max: Duration) {
    let (opened, signal) = &*self.0;
    let guard = opened.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let (guard, _) =
      signal.wait_timeout_while(guard, max, |opened| !*opened).unwrap_or_else(|poisoned| poisoned.into_inner());
    assert!(*guard, "Timeout of {max:?} while the child waited for its latch");
  }
}

struct LatchFailingChild {
  test_actor: ActorRef,
  wait: Duration,
}

impl Actor for LatchFailingChild {
  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.test_actor.tell("child restarted", context.self_ref());
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(latch) = message.downcast_ref::<BlockingLatch>() {
      latch.ready(self.wait);
      panic_any("OHNOES");
    } else if text_of(&message) == Some("test") {
      context.sender().tell("child green", context.self_ref());
    }
    Ok(())
  }
}

struct DeciderFailingParent {
  test_actor: ActorRef,
  wait: Duration,
  child: Option<ActorRef>,
}

impl DeciderFailingParent {
  fn spawn_child(&mut self, context: &mut ActorContext<'_>) {
    let test_actor = self.test_actor.clone();
    let wait = self.wait;
    let child = context
      .actor_of(Props::new(move || LatchFailingChild { test_actor: test_actor.clone(), wait }), "child")
      .expect("the parent starts its child");
    context.watch(&child).expect("a first watch is accepted");
    self.child = Some(child);
  }
}

impl Actor for DeciderFailingParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.spawn_child(context);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      |_, failure| {
        if failure.message() == Some("OHNOES") {
          panic_any("OHNOES");
        }
        Directive::Restart
      },
    )
  }

  // Original: `val child = context.watch(context.actorOf(..., "child"))` runs
  // in the constructor of the new instance before `postRestart`.
  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.spawn_child(context);
    self.test_actor.tell("parent restarted", context.self_ref());
    Ok(())
  }

  // Overriding to disable auto-unwatch.
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    for child in context.children() {
      context.stop(&child);
    }
    self.post_stop()
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let child = self.child.as_ref().expect("the parent holds its child");
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if terminated.target().path() == child.path() {
        self.test_actor.tell("child terminated", context.self_ref());
      }
    } else if let Some(latch) = message.downcast_ref::<BlockingLatch>() {
      child.tell(latch.clone(), context.self_ref());
    } else if text_of(&message) == Some("test") {
      context.sender().tell("green", context.self_ref());
    } else if text_of(&message) == Some("testchild") {
      child.forward(Message::new("test"), context);
    } else if text_of(&message) == Some("testchildAndAck") {
      child.forward(Message::new("test"), context);
      context.sender().tell("ack", context.self_ref());
    }
    Ok(())
  }
}

// "not lose system messages when a NonFatal exception occurs when processing a system message" in { ... } (L462-506)
#[test]
fn not_lose_system_messages_when_a_non_fatal_exception_occurs_when_processing_a_system_message() {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).expect("non-zero threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let mut spec = FraktorSpec::with_setup(SPEC_SYSTEM_NAME, setup);
  let sender = ImplicitSender::self_actor_ref(&spec);
  let test_actor = spec.test_actor();
  let wait = dilated_timeout(&spec);
  let parent = spec.system_mut().actor_of(Props::new(move || DeciderFailingParent {
    test_actor: test_actor.clone(),
    wait,
    child: None,
  }));

  let latch = BlockingLatch::default();
  parent.tell(latch.clone(), sender.clone());
  parent.tell("testchildAndAck", sender.clone());
  spec.expect_msg("ack");

  let filters = [
    EventFilter::typed(any::type_name::<&str>()).with_message("OHNOES").with_occurrences(1),
    EventFilter::warning().pattern("dead.*test").with_occurrences(1),
  ];
  spec.filter_events(&filters, |_spec| {
    latch.count_down();
  });

  spec.expect_msg("parent restarted");
  spec.expect_msg("child terminated");
  parent.tell("test", sender.clone());
  spec.expect_msg("green");
  parent.tell("testchild", sender);
  spec.expect_msg("child green");
  spec.terminate();
}

// Original: `val failure = new AssertionError("deliberate test failure")` (L114)
#[derive(Debug, PartialEq)]
struct DeliberateFailure(&'static str);

const FAILURE: DeliberateFailure = DeliberateFailure("deliberate test failure");

// Original: the `error-mailbox` of the spec's config (L122-126)
const ERROR_MAILBOX: &str = "error-mailbox";

// Original: `class Mailbox ... extends MailboxType`, whose `create` throws
// `failure` (L116-120)
struct ThrowingQueue;

impl MessageQueueFactory for ThrowingQueue {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    _: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    panic_any(FAILURE)
  }
}

// Original: `PekkoSpec(SupervisorSpec.config)`, the config that defines `error-mailbox`
fn error_mailbox_spec() -> FraktorSpec {
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(ERROR_MAILBOX, MailboxKind::Custom(Arc::new(ThrowingQueue), MailboxSemantics::Unbounded));
  FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(settings))
}

// Original: `class Creator(target: ActorRef)` (L87-96). Its children have no
// name in the original; the port numbers them.
struct Creator {
  target: ActorRef,
  created: u32,
}

impl Actor for Creator {
  // Original: `case p: Props => sender() ! context.actorOf(p)`. `actorOf`
  // throws the `ConfigurationException` it refuses with, so the port fails
  // with that value.
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let name = format!("child-{}", self.created);
    self.created += 1;
    match context.actor_of(props.clone(), &name) {
      | Ok(child) => context.sender().tell(child, context.self_ref()),
      | Err(ActorCreationError::Configuration(error)) => panic_any(error),
      | Err(other) => panic!("unexpected refusal: {other:?}"),
    };
    Ok(())
  }

  // Original: `override val supervisorStrategy = OneForOneStrategy() {
  //   case ex => target ! ((self, sender(), ex)); SupervisorStrategy.Stop }`.
  // The cases read only `ex`; the port sends the failed child with it.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let target = self.target.clone();
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |child, failure| {
        target.tell((child.clone(), failure.clone()), child.clone());
        Directive::Stop
      },
    )
  }
}

// Original: `def creator(target: ActorRef, fail: Boolean = false)` (L109-112)
fn creator(target: &ActorRef, fail: bool) -> Props {
  let target = target.clone();
  let props = Props::new(move || Creator { target: target.clone(), created: 0 });
  if fail {
    props.with_mailbox(ERROR_MAILBOX)
  } else {
    props
  }
}

// Original: `RoundRobinPool(1)`
fn round_robin_pool_1() -> RouterConfig {
  RouterConfig::new(PoolKind::RoundRobin, 1)
}

// Original: `system.actorOf(props); watch(ref); expectTerminated(ref)` inside
// `EventFilter[ActorInitializationError](occurrences = 1).intercept`.
fn expect_top_level_initialization_failure(failing: impl FnOnce(&ActorRef) -> Props) {
  let mut spec = error_mailbox_spec();
  let filter = EventFilter::typed("ActorInitializationException").with_occurrences(1);
  spec.intercept(&filter, |spec| {
    let test_actor = spec.test_actor();
    let reference = spec.system_mut().actor_of(failing(&test_actor));
    spec.test_kit_mut().watch(&reference);
    assert_eq!(spec.expect_msg_type::<Terminated>().target(), &reference);
  });
  spec.terminate();
}

// Original: the body of the two child cases inside
// `EventFilter[ConfigurationError](occurrences = 1).intercept`. The top
// creator makes `middle`, whose `actorOf` of `failing` throws, and the top's
// decider hands the thrown value to the test actor.
fn expect_child_configuration_failure(failing: impl FnOnce(&ActorRef) -> Props) {
  let mut spec = error_mailbox_spec();
  let sender = ImplicitSender::self_actor_ref(&spec);
  let filter = EventFilter::of::<ConfigurationError>().with_occurrences(1);
  spec.intercept(&filter, |spec| {
    let test_actor = spec.test_actor();
    let top = spec.system_mut().actor_of(creator(&test_actor, false));
    top.tell(creator(&test_actor, false), sender.clone());
    let middle: ActorRef = spec.expect_msg_type();
    middle.tell(failing(&test_actor), sender.clone());
    // Original: `expectMsgPF(hint = "ConfigurationException") {
    //   case (_, _, ex: ConfigurationException) => ex.getCause should ===(failure) }`
    let (_, ex): (ActorRef, FailureCause) = spec.expect_msg_type();
    let cause = ex.with_ref::<ConfigurationError, _>(|ex| {
      ex.with_cause_ref::<DeliberateFailure, _>(|cause| *cause == FAILURE).expect("the cause is readable")
    });
    assert_eq!(cause.expect("the failure is readable"), Some(Some(true)), "ConfigurationError with `failure` as cause");
  });
  spec.terminate();
}

// "log pre-creation check failures" when { "creating a top-level actor" in ... } (L512-516)
#[test]
fn log_pre_creation_check_failures_when_creating_a_top_level_actor() {
  expect_top_level_initialization_failure(|test_actor| creator(test_actor, true));
}

// "log pre-creation check failures" when { "creating a normal child actor" in ... } (L518-527)
#[test]
fn log_pre_creation_check_failures_when_creating_a_normal_child_actor() {
  expect_child_configuration_failure(|test_actor| creator(test_actor, true));
}

// "log pre-creation check failures" when { "creating a top-level router" in ... } (L529-533)
#[test]
fn log_pre_creation_check_failures_when_creating_a_top_level_router() {
  expect_top_level_initialization_failure(|test_actor| creator(test_actor, true).with_router(round_robin_pool_1()));
}

// "log pre-creation check failures" when { "creating a router" in ... } (L535-544)
#[test]
fn log_pre_creation_check_failures_when_creating_a_router() {
  expect_child_configuration_failure(|test_actor| creator(test_actor, true).with_router(round_robin_pool_1()));
}

// Original: `class Child(cnt: Int)` (L98-107)
struct Child {
  cnt: usize,
}

impl Actor for Child {
  // Original: `override def preStart(): Unit = {
  //   if (cnt == 0) throw new RuntimeException("deliberate test failure") }`
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.cnt == 0 {
      panic_any("deliberate test failure");
    };
    Ok(())
  }

  // Original: `case PingMessage => sender() ! PongMessage`
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if text_of(&message) == Some(PING_MESSAGE) {
      context.sender().tell(PONG_MESSAGE, context.self_ref());
    };
    Ok(())
  }
}

// Original: the anonymous "parent" of "supervise exceptions on child actor
// initialize" (L549-566).
struct InitializingParent {
  cnt: Arc<AtomicUsize>,
  child_ref: Option<ActorRef>,
}

impl Actor for InitializingParent {
  // Original: `override def supervisorStrategy = OneForOneStrategy() {
  //   case _: ActorInitializationException => SupervisorStrategy.Restart
  //   case _ => SupervisorStrategy.Stop }`
  //
  // `PostRestartException` derives from `ActorInitializationException`, so a
  // failed restart is restarted as well.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      |_, failure| match failure.kind() {
        | FailureKind::Initialization | FailureKind::PostRestart => Directive::Restart,
        | _ => Directive::Stop,
      },
    )
  }

  // Original: `childRef = context.actorOf(Props(new Child(cnt.getAndIncrement())), "child")`.
  // The recipe reads the counter each time it builds an instance, as the
  // original's by-name `Props` does.
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let cnt = Arc::clone(&self.cnt);
    let props = Props::new(move || Child { cnt: cnt.fetch_add(1, Ordering::SeqCst) });
    self.child_ref = Some(context.actor_of(props, "child").expect("the parent starts its child"));
    Ok(())
  }

  // Original: `case msg if msg == PingMessage && childRef != null => childRef.tell(PingMessage, sender())`
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let (Some(PING_MESSAGE), Some(child_ref)) = (text_of(&message), &self.child_ref) {
      child_ref.tell(PING_MESSAGE, context.sender());
    };
    Ok(())
  }
}

// "supervise exceptions on child actor initialize" in { ... } (L548-571)
#[test]
fn supervise_exceptions_on_child_actor_initialize() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let parent = spec
    .system_mut()
    .actor_of_named(Props::new(|| InitializingParent { cnt: Arc::new(AtomicUsize::new(0)), child_ref: None }), "parent")
    .expect("the parent starts");

  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&parent, PING_MESSAGE);
  probe.expect_msg(&PONG_MESSAGE);
  spec.terminate();
}

// "restarts a child infinitely if maxNrOfRetries = -1 and withinTimeRange = Duration.Inf" in { ... } (L574-589)
//
// `maxNrOfRetries = -1` is the omitted maximum, `RestartLimit::unlimited()`.
#[test]
fn restarts_a_child_infinitely_if_max_nr_of_retries_is_minus_1_and_within_time_range_is_duration_inf() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (pingpong, _) = single_actor(&mut spec, one_for_one(RestartLimit::unlimited(), RestartWindow::Unbounded));

  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  ping(&mut spec, &pingpong);
  spec.terminate();
}

// "treats maxNrOfRetries = -1 as maxNrOfRetries = 1 if withinTimeRange is non-infinite Duration" in { ... } (L591-601)
#[test]
fn treats_max_nr_of_retries_minus_1_as_1_if_within_time_range_is_non_infinite_duration() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let window = RestartWindow::Within(Duration::from_secs(10));
  let (pingpong, _) = single_actor(&mut spec, one_for_one(RestartLimit::unlimited(), window));

  ping(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  ping(&mut spec, &pingpong);
  kill_expect_no_restart(&mut spec, &pingpong);
  spec.terminate();
}

// "treats withinTimeRange = Duration.Inf as a single infinite restart window" in { ... } (L603-614)
#[test]
fn treats_within_time_range_duration_inf_as_a_single_infinite_restart_window() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (pingpong, _) = single_actor(&mut spec, one_for_one(RestartLimit::new(3), RestartWindow::Unbounded));

  // impossible to confirm if the restart window is infinite, so making sure maxNrOfRetries is respected correctly
  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  kill_expect_no_restart(&mut spec, &pingpong);
  spec.terminate();
}

// Original: `30.days`, whose `toMillis` (2,592,000,000) exceeds `Int.MaxValue`.
const THIRTY_DAYS: Duration = Duration::from_secs(30 * 24 * 60 * 60);

// "respects maxNrOfRetries with withinTimeRange whose toMillis exceeds Int.MaxValue (OneForOneStrategy)" in { ... } (L616-627)
#[test]
fn respects_max_nr_of_retries_with_within_time_range_whose_to_millis_exceeds_int_max_value_one_for_one_strategy() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (pingpong, _) = single_actor(&mut spec, one_for_one(RestartLimit::new(2), RestartWindow::Within(THIRTY_DAYS)));

  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  kill_expect_no_restart(&mut spec, &pingpong);
  spec.terminate();
}

// "respects maxNrOfRetries with withinTimeRange whose toMillis exceeds Int.MaxValue (AllForOneStrategy)" in { ... } (L629-640)
#[test]
fn respects_max_nr_of_retries_with_within_time_range_whose_to_millis_exceeds_int_max_value_all_for_one_strategy() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let (pingpong, _) = single_actor(&mut spec, all_for_one(RestartLimit::new(2), RestartWindow::Within(THIRTY_DAYS)));

  kill(&mut spec, &pingpong);
  kill(&mut spec, &pingpong);
  kill_expect_no_restart(&mut spec, &pingpong);
  spec.terminate();
}
