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

// The red tests of #336 (design of #234, section 11.13.20, T2 to T5 and T7):
// a panic in `pre_restart` is published as Pekko v2.0.0's
// `PreRestartException`, and the restart goes on.
//
// Pekko's `faultRecreate` (`dungeon/FaultHandling.scala:92-118`) always runs
// `preRestart` inside a `try`. An exception it throws is wrapped in
// `PreRestartException(self, e, cause, optionalMessage)` and published as an
// `Error` whose source is the failed actor's own path and whose message is the
// exception's message (`:105-108`). It is not sent to the parent
// (`Actor.scala:213-217`), and the restart continues as if `preRestart` had
// returned (`:109-114`). The exception's message is
// `<path>: exception in preRestart(<originalCause.getClass>, <m.getClass or None>)`
// (`Actor.scala:203-204`, `:225-236`).
//
// The port writes the Rust type name where the original writes a JVM class
// name, so every expected sentence below is built from
// `core::any::type_name::<T>()`: the text of `type_name` is not stable across
// compilers and depends on where a type is declared.
//
// No filter here says "no other event": a filter's match on a supertype and its
// counting change with #382, so every "exactly one" and "none" is read from
// the event stream instead, which means the same thing before and after #382.
//
// The decider of each scenario sits in the parent actor's
// `supervisor_strategy`, and the parent starts the child through its context:
// a strategy passed to `spawn_child` under a top-level parent does not decide
// the child's failures (the precedence decided in the comment on #350).

use core::any::type_name;
use core::time::Duration;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, RestartLimit, RestartWindow, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;

use core::any;
use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "PreRestartExceptionSpec";

const PRE_RESTART_EXCEPTION: &str = "PreRestartException";

fn default_timeout() -> Duration {
  Duration::from_secs(3)
}

// Original: `case object DieReply` of `SupervisorSpec`.
struct DieReply;

// Original: `case object Ping` and `PongMessage` of `SupervisorSpec`.
struct Ping;

#[derive(Clone)]
struct Pong;

/// One `Error` read from the event stream.
#[derive(Clone, Debug)]
struct SeenError {
  cause_name: Option<String>,
  cause_message: Option<String>,
  log_source: String,
  message: String,
}

type SeenErrors = Arc<Mutex<Vec<SeenError>>>;

/// Subscribes a recorder of every `Error` to the system's event stream.
fn subscribe_errors(system: &mut ActorSystem) -> SeenErrors {
  let seen: SeenErrors = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = system.function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      sink.lock().unwrap().push(SeenError {
        cause_name: error.cause_name().map(String::from),
        cause_message: error.cause_message().map(String::from),
        log_source: String::from(error.log_source()),
        message: String::from(error.message().expect("the event carries a message")),
      });
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  seen
}

fn pre_restart_exceptions(seen: &SeenErrors) -> Vec<SeenError> {
  seen
    .lock()
    .unwrap()
    .iter()
    .filter(|error| error.cause_name.as_deref() == Some(PRE_RESTART_EXCEPTION))
    .cloned()
    .collect()
}

/// The text of a `PreRestartException`, built as `Actor.scala:225-236` and
/// `:203-204` build it, with Rust type names for the classes.
fn pre_restart_text(actor: &ActorRef, original_cause: &str, message: Option<&str>) -> String {
  let message = match message {
    | Some(name) => format!("class {name}"),
    | None => String::from("None"),
  };
  format!("{}: exception in preRestart(class {original_cause}, {message})", actor.path())
}

// Original: the `Supervisor` helper of `actor-tests/.../Supervisor.scala`,
// which answers a `Props` with a child it starts under its own strategy.
struct Supervisor {
  strategy: SupervisorStrategy,
  created: usize,
}

impl Actor for Supervisor {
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

fn start_supervisor(spec: &mut FraktorSpec, strategy: SupervisorStrategy) -> ActorRef {
  spec.system_mut().actor_of(Props::new(move || Supervisor { strategy: strategy.clone(), created: 0 }))
}

/// Asks `supervisor` for a child built from `props`, as
/// `supervisor ! props; expectMsgType[ActorRef]` does.
fn start_child(spec: &mut FraktorSpec, supervisor: &ActorRef, props: Props) -> ActorRef {
  supervisor.tell(props, spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_type::<ActorRef>()
}

/// The strategy of `SupervisorSpec.scala:424`,
/// `OneForOneStrategy(maxNrOfRetries = 3, withinTimeRange = 10.seconds)(classOf[Exception] :: Nil)`,
/// with a decider that counts how often it is asked.
fn counting_one_for_one(decided: &Arc<AtomicUsize>) -> SupervisorStrategy {
  let decided = Arc::clone(decided);
  SupervisorStrategy::one_for_one_with_window(RestartLimit::new(3), RestartWindow::Within(Duration::from_secs(10)))
    .with_decider(move |_, _| {
      decided.fetch_add(1, Ordering::SeqCst);
      Directive::Restart
    })
}

#[derive(Debug, PartialEq, Eq)]
enum RestartHook {
  BeforeRestart(usize),
  AfterRestart(usize),
  Stop(usize),
}

struct FailsSecondPostRestart {
  instance: usize,
  hooks: Arc<Mutex<Vec<RestartHook>>>,
}

impl Actor for FailsSecondPostRestart {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Ping>() {
      context.sender().tell(self.instance, context.self_ref());
    } else if message.is::<DieReply>() {
      panic!("receive on instance 1");
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.hooks.lock().unwrap().push(RestartHook::BeforeRestart(self.instance));
    // The child owns no children, so the default hook only runs post_stop.
    self.post_stop_with_context(context)?;
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.hooks.lock().unwrap().push(RestartHook::AfterRestart(self.instance));
    assert!(self.instance != 2, "post_restart on instance 2");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.hooks.lock().unwrap().push(RestartHook::Stop(self.instance));
    Ok(())
  }
}

struct PostRestartFailure {
  spec: FraktorSpec,
  child: ActorRef,
  hooks: Arc<Mutex<Vec<RestartHook>>>,
  errors: SeenErrors,
}

impl PostRestartFailure {
  fn run(strategy: SupervisorStrategy) -> Self {
    let mut spec = FraktorSpec::new("PostRestartFailureSpec");
    let errors = subscribe_errors(spec.system_mut());
    let parent = start_supervisor(&mut spec, strategy);
    let hooks = Arc::new(Mutex::new(Vec::new()));
    let recorded_hooks = Arc::clone(&hooks);
    let instances = AtomicUsize::new(0);
    let props = Props::new(move || FailsSecondPostRestart {
      instance: instances.fetch_add(1, Ordering::SeqCst) + 1,
      hooks: Arc::clone(&recorded_hooks),
    });
    let child = start_child(&mut spec, &parent, props);
    let watcher = spec.test_actor();
    spec.system_mut().watch(&watcher, &child);
    child.tell(Ping, watcher.clone());
    spec.system_mut().run_until_idle();
    assert_eq!(spec.expect_msg_type::<usize>(), 1);
    child.tell(DieReply, watcher);
    spec.system_mut().run_until_idle();
    Self { spec, child, hooks, errors }
  }

  fn assert_terminated_once(&mut self) {
    let terminated = self.spec.expect_msg_type::<Terminated>();
    assert_eq!(terminated.target(), &self.child);
    assert!(terminated.existence_confirmed());
    self.spec.test_kit_mut().expect_no_message(Duration::ZERO);
  }

  fn assert_supervision_error(&self) {
    let errors = self.errors.lock().unwrap();
    let from_child: Vec<_> = errors.iter().filter(|error| error.log_source == self.child.path().to_string()).collect();
    assert_eq!(from_child.len(), 2, "{from_child:?}");
    assert_eq!(from_child[0].cause_name.as_deref(), Some(core::any::type_name::<&str>()));
    assert_eq!(from_child[0].message, "receive on instance 1");
    assert_eq!(from_child[1].cause_name.as_deref(), Some("PostRestartException"));
    assert!(from_child[1].message.contains("post_restart on instance 2"));
  }
}

#[test]
fn post_restart_failure_parent_can_restart_the_same_child_again() {
  let decisions = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&decisions);
  let strategy = SupervisorStrategy::one_for_one(3).with_decider(move |child, _| {
    recorded.lock().unwrap().push(child.clone());
    Directive::Restart
  });
  let mut scenario = PostRestartFailure::run(strategy);
  assert_eq!(
    decisions.lock().unwrap().as_slice(),
    &[scenario.child.clone(), scenario.child.clone()],
    "the parent must decide twice for the same child"
  );
  assert!(!scenario.spec.system().is_actor_terminated(&scenario.child));
  scenario.child.tell(Ping, scenario.spec.test_actor());
  scenario.spec.system_mut().run_until_idle();
  assert_eq!(scenario.spec.expect_msg_type::<usize>(), 3);
  assert_eq!(
    *scenario.hooks.lock().unwrap(),
    [RestartHook::BeforeRestart(1), RestartHook::Stop(1), RestartHook::AfterRestart(2), RestartHook::AfterRestart(3)]
  );
  scenario.assert_supervision_error();
  scenario.spec.system_mut().stop(&scenario.child);
  scenario.spec.system_mut().run_until_idle();
  scenario.assert_terminated_once();
  assert_eq!(scenario.hooks.lock().unwrap().last(), Some(&RestartHook::Stop(3)));
  assert_eq!(scenario.hooks.lock().unwrap().len(), 5);
}

#[test]
fn post_restart_failure_default_stop_runs_the_installed_instances_hook() {
  let mut scenario = PostRestartFailure::run(SupervisorStrategy::default_strategy());
  scenario.assert_terminated_once();
  assert_eq!(
    *scenario.hooks.lock().unwrap(),
    [RestartHook::BeforeRestart(1), RestartHook::Stop(1), RestartHook::AfterRestart(2), RestartHook::Stop(2)],
    "the default Stop must run post_stop on instance 2"
  );
  scenario.assert_supervision_error();
}

// ----- T2 and T3: `SupervisorSpec` "attempt restart when exception during restart"

// Original: the anonymous `Actor` of `SupervisorSpec.scala:426-441`, without
// the constructor's `throw` on `init % 3 == 1`. That throw makes the second
// instance fail in its recipe, which the parent decides as a
// `PostRestartException` (#301); this scenario keeps only the `preRestart`
// failure, so the second instance starts.
struct Dying {
  init: usize,
}

impl Actor for Dying {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Ping>() {
      context.sender().tell(Pong, context.self_ref());
      return Ok(());
    }
    if message.is::<DieReply>() {
      // Original: `sender() ! Status.Failure(e); throw e`. The port has no
      // `Status.Failure`, so the reply carries the failure's message.
      context.sender().tell("Expected", context.self_ref());
      panic!("Expected");
    };
    Ok(())
  }

  // Original: `if (init % 3 == 0) throw new IllegalStateException("Don't wanna!")`.
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    assert!(!self.init.is_multiple_of(3), "Don't wanna!");
    Ok(())
  }
}

fn dying_props(inits: &Arc<AtomicUsize>) -> Props {
  let inits = Arc::clone(inits);
  Props::new(move || Dying { init: inits.fetch_add(1, Ordering::SeqCst) })
}

/// The scenario T2 and T3 share: the first instance fails on `DieReply` and
/// panics again in its `pre_restart`.
struct DyingScenario {
  spec: FraktorSpec,
  seen: SeenErrors,
  decided: Arc<AtomicUsize>,
  inits: Arc<AtomicUsize>,
  dying: ActorRef,
}

fn dying_scenario() -> DyingScenario {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let seen = subscribe_errors(spec.system_mut());
  let decided = Arc::new(AtomicUsize::new(0));
  let supervisor = start_supervisor(&mut spec, counting_one_for_one(&decided));
  let inits = Arc::new(AtomicUsize::new(0));
  let dying = start_child(&mut spec, &supervisor, dying_props(&inits));
  let test_actor = spec.test_actor();
  // Original: `filterEvents(EventFilter[RuntimeException]("Expected", occurrences = 1),
  // EventFilter[PreRestartException]("Don't wanna!", occurrences = 1), ...)`. The
  // `PostRestartException` filter belongs to the recipe failure this
  // scenario leaves out.
  spec.filter_events(
    &[
      EventFilter::typed(any::type_name::<&str>()).with_message("Expected").with_occurrences(1),
      EventFilter::typed(PRE_RESTART_EXCEPTION).with_message("Don't wanna!").with_occurrences(1),
    ],
    |spec| {
      dying.tell(DieReply, test_actor.clone());
      spec.system_mut().run_until_idle();
    },
  );
  spec.expect_msg_within(default_timeout(), &"Expected");
  DyingScenario { spec, seen, decided, inits, dying }
}

#[test]
fn a_panic_in_pre_restart_is_published_once_as_a_pre_restart_exception_and_the_restart_goes_on() {
  // T2. Original: `SupervisorSpec` "attempt restart when exception during
  // restart" (`SupervisorSpec.scala:421-460`), without the recipe failure.
  // The `preRestart` failure is only published: the parent's decider is not
  // asked again (`Actor.scala:213-217`), and the second instance answers.
  let DyingScenario { mut spec, seen, decided, inits, dying } = dying_scenario();

  let dont_wanna: Vec<SeenError> =
    seen.lock().unwrap().iter().filter(|error| error.message == "Don't wanna!").cloned().collect();
  assert_eq!(dont_wanna.len(), 1, "the `pre_restart` failure is not published once: {dont_wanna:?}");
  assert_eq!(dont_wanna[0].cause_name.as_deref(), Some(PRE_RESTART_EXCEPTION), "{dont_wanna:?}");

  dying.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_type::<Pong>();
  assert_eq!(inits.load(Ordering::SeqCst), 2, "the restart did not build exactly one new instance");
  assert_eq!(decided.load(Ordering::SeqCst), 1, "the `pre_restart` failure reached the parent's decider");
  assert!(!spec.system().is_terminated());
  spec.terminate();
}

#[test]
fn a_pre_restart_exception_carries_the_original_cause_and_the_failed_message() {
  // T3. `Actor.scala:225-236` and `:203-204`: the cause's text names the
  // class of the original cause (`panic!("Expected")` throws a `&'static str`)
  // and the class of the message that failed (`DieReply`). The source is the
  // failed actor's own path and the message is the panic's text
  // (`dungeon/FaultHandling.scala:105-107`). The failure that caused the
  // restart is logged by the parent's strategy before it sends the restart
  // (`actor/FaultHandling.scala:377-379`), so its `Error` comes first.
  let DyingScenario { mut spec, seen, dying, .. } = dying_scenario();

  let pre_restart = pre_restart_exceptions(&seen);
  assert_eq!(pre_restart.len(), 1, "{:?}", seen.lock().unwrap());
  let expected = pre_restart_text(&dying, type_name::<&str>(), Some(type_name::<DieReply>()));
  assert_eq!(pre_restart[0].cause_message.as_deref(), Some(expected.as_str()));
  assert_eq!(pre_restart[0].log_source, dying.path().to_string());
  assert_eq!(pre_restart[0].message, "Don't wanna!");

  let messages: Vec<String> = seen.lock().unwrap().iter().map(|error| error.message.clone()).collect();
  assert_eq!(messages, vec![String::from("Expected"), String::from("Don't wanna!")]);
  spec.terminate();
}

// ----- T4: a sibling restarted by an all-for-one strategy

// The child that fails. Its own `pre_restart` does not panic.
struct Perpetrator;

impl Actor for Perpetrator {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(!message.is::<DieReply>(), "Expected");
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

// The sibling the all-for-one strategy restarts with the perpetrator. It has
// only handled ordinary messages, so it has no failed message: Pekko's
// `currentMessage` is `null` after a successful `invoke`
// (`ActorCell.scala:578`), and the text ends in `None`.
struct Sibling {
  restarts: Arc<AtomicUsize>,
}

impl Actor for Sibling {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Ping>() {
      context.sender().tell(Pong, context.self_ref());
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    panic!("Don't wanna!");
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn a_sibling_restarted_by_all_for_one_publishes_its_pre_restart_failure_without_a_message() {
  // T4. The sibling's restart is caused by the perpetrator's failure
  // (`panic!("Expected")`, a `&'static str`), and the sibling has no failed
  // message of its own.
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let seen = subscribe_errors(spec.system_mut());
  let supervisor = start_supervisor(&mut spec, SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded));
  let perpetrator = start_child(&mut spec, &supervisor, Props::new(|| Perpetrator));
  let restarts = Arc::new(AtomicUsize::new(0));
  let sibling = start_child(&mut spec, &supervisor, {
    let restarts = Arc::clone(&restarts);
    Props::new(move || Sibling { restarts: Arc::clone(&restarts) })
  });
  sibling.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_type::<Pong>();

  perpetrator.tell(DieReply, spec.test_actor());
  spec.system_mut().run_until_idle();

  let pre_restart = pre_restart_exceptions(&seen);
  assert_eq!(pre_restart.len(), 1, "{:?}", seen.lock().unwrap());
  assert_eq!(pre_restart[0].log_source, sibling.path().to_string());
  let expected = pre_restart_text(&sibling, type_name::<&str>(), None);
  assert_eq!(pre_restart[0].cause_message.as_deref(), Some(expected.as_str()));
  assert_eq!(restarts.load(Ordering::SeqCst), 1, "the sibling was not restarted once");
  sibling.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_type::<Pong>();
  spec.terminate();
}

// ----- T5: a `pre_restart` that stops a child and then panics

struct Kid {
  probe: ActorRef,
}

impl Actor for Kid {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.probe.tell("kid post_stop", self.probe.clone());
    Ok(())
  }
}

// Its `pre_restart` writes Pekko's default body for its one child
// (`Actor.scala:627-633`: `context.unwatch(child); context.stop(child)`), through
// the public context, and then panics.
struct KidParent {
  probe: ActorRef,
}

impl Actor for KidParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let probe = self.probe.clone();
    context.actor_of(Props::new(move || Kid { probe: probe.clone() }), "kid").expect("the parent starts its kid");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(!message.is::<DieReply>(), "Expected");
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    if let Some(kid) = context.child("kid") {
      context.unwatch(&kid);
      context.stop(&kid);
    }
    panic!("Don't wanna!");
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.probe.tell("post_restart", self.probe.clone());
    Ok(())
  }
}

#[test]
fn a_pre_restart_that_stops_its_child_and_panics_waits_for_the_child_before_restarting() {
  // T5. `dungeon/FaultHandling.scala:114`: after a failing `preRestart` the
  // restart still waits, as `Recreation`, for the children `preRestart`
  // stopped, so the kid's `postStop` comes before the parent's
  // `postRestart`. The failure is published once.
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let seen = subscribe_errors(spec.system_mut());
  let probe = spec.test_actor();
  let supervisor = start_supervisor(&mut spec, SupervisorStrategy::one_for_one(3));
  let parent = start_child(&mut spec, &supervisor, {
    let probe = probe.clone();
    Props::new(move || KidParent { probe: probe.clone() })
  });

  parent.tell(DieReply, probe);
  spec.system_mut().run_until_idle();

  spec.expect_msg_within(default_timeout(), &"kid post_stop");
  spec.expect_msg_within(default_timeout(), &"post_restart");
  let pre_restart = pre_restart_exceptions(&seen);
  assert_eq!(pre_restart.len(), 1, "{:?}", seen.lock().unwrap());
  assert_eq!(pre_restart[0].log_source, parent.path().to_string());
  assert_eq!(pre_restart[0].message, "Don't wanna!");
  spec.terminate();
}

// ----- T7: `ActorSystem::new` with no explicit catcher

type Lifecycle = Arc<Mutex<Vec<&'static str>>>;

// Keeps the default `pre_restart`, which runs `post_stop`
// (`actor_trait.rs`; Pekko's default `preRestart` calls `postStop()`,
// `Actor.scala:627-633`), and has no children. The first instance's
// `post_stop` panics.
struct PanickingPostStop {
  init: usize,
  lifecycle: Lifecycle,
}

impl Actor for PanickingPostStop {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(!message.is::<DieReply>(), "Expected");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.lifecycle.lock().unwrap().push("post_stop");
    assert!(self.init != 0, "Don't wanna!");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.lifecycle.lock().unwrap().push("post_restart");
    Ok(())
  }
}

// Starts the child on its own start and hands the child's reference out.
struct PostStopParent {
  props: Props,
  started: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for PostStopParent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let child = context.actor_of(self.props.clone(), "dying").expect("the parent starts its child");
    *self.started.lock().unwrap() = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn a_system_built_with_new_on_the_channel_boundary_publishes_a_pre_restart_exception() {
  // T7. Decision 1 of section 11.13.20: on std the system catches as Pekko
  // does (`dungeon/FaultHandling.scala:102-108`, `ActorCell.scala:579-581`),
  // with no catcher given by the caller. The default `pre_restart` runs the
  // panicking `post_stop`, which is published as a `PreRestartException`;
  // the restart goes on and the system keeps running.
  let mut system = ActorSystem::new(SPEC_SYSTEM_NAME, Arc::new(ChannelBoundary::new()));
  let seen = subscribe_errors(&mut system);
  let lifecycle: Lifecycle = Arc::new(Mutex::new(Vec::new()));
  let inits = Arc::new(AtomicUsize::new(0));
  let props = {
    let lifecycle = Arc::clone(&lifecycle);
    let inits = Arc::clone(&inits);
    Props::new(move || PanickingPostStop {
      init: inits.fetch_add(1, Ordering::SeqCst),
      lifecycle: Arc::clone(&lifecycle),
    })
  };
  let started = Arc::new(Mutex::new(None));
  let parent = system.actor_of({
    let started = Arc::clone(&started);
    Props::new(move || PostStopParent { props: props.clone(), started: Arc::clone(&started) })
  });
  system.run_until_idle();
  let dying = started.lock().unwrap().clone().expect("the parent started its child");

  dying.tell(DieReply, parent.clone());
  system.run_until_idle();

  assert!(!system.is_terminated(), "the panic ended the system");
  assert_eq!(*lifecycle.lock().unwrap(), vec!["post_stop", "post_restart"]);
  let pre_restart = pre_restart_exceptions(&seen);
  assert_eq!(pre_restart.len(), 1, "{:?}", seen.lock().unwrap());
  assert_eq!(pre_restart[0].message, "Don't wanna!");
  let expected = pre_restart_text(&dying, type_name::<&str>(), Some(type_name::<DieReply>()));
  assert_eq!(pre_restart[0].cause_message.as_deref(), Some(expected.as_str()));
}

#[derive(Debug, PartialEq, Eq)]
enum FactoryRestartEvent {
  FactoryAttempt(usize),
  PostStop(usize),
}

struct FactoryRestartLeaf {
  instance: usize,
  events: Arc<Mutex<Vec<FactoryRestartEvent>>>,
}

impl Actor for FactoryRestartLeaf {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Ping>() {
      context.sender().tell(self.instance, context.self_ref());
    } else if message.is::<DieReply>() {
      panic!("receive failure before factory restart");
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.events.lock().unwrap().push(FactoryRestartEvent::PostStop(self.instance));
    Ok(())
  }
}

#[test]
fn factory_failure_on_restart_stops_the_previous_instance_again() {
  let mut spec = FraktorSpec::new("FactoryRestartFailureSpec");
  let errors = subscribe_errors(spec.system_mut());
  let parent = start_supervisor(&mut spec, SupervisorStrategy::default_strategy());
  let events = Arc::new(Mutex::new(Vec::new()));
  let recorded_events = Arc::clone(&events);
  let attempts = AtomicUsize::new(0);
  let child = start_child(
    &mut spec,
    &parent,
    Props::new(move || {
      let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
      recorded_events.lock().unwrap().push(FactoryRestartEvent::FactoryAttempt(attempt));
      assert!(attempt != 2, "factory failed before returning instance 2");
      FactoryRestartLeaf { instance: attempt, events: Arc::clone(&recorded_events) }
    }),
  );
  let watcher = spec.test_actor();
  spec.system_mut().watch(&watcher, &child);
  child.tell(Ping, watcher.clone());
  spec.system_mut().run_until_idle();
  assert_eq!(spec.expect_msg_type::<usize>(), 1);

  child.tell(DieReply, watcher);
  spec.system_mut().run_until_idle();
  let terminated = spec.expect_msg_type::<Terminated>();
  assert_eq!(terminated.target(), &child);
  assert!(terminated.existence_confirmed());
  spec.test_kit_mut().expect_no_message(Duration::ZERO);

  use FactoryRestartEvent::{FactoryAttempt, PostStop};
  // The first stop hook comes from the default pre_restart. The factory
  // never installs instance 2, so final termination runs instance 1's hook.
  assert_eq!(
    *events.lock().unwrap(),
    [FactoryAttempt(1), PostStop(1), FactoryAttempt(2), PostStop(1)],
    "the default Stop must run the previous instance's final post_stop"
  );
  let errors = errors.lock().unwrap();
  let source = child.path().to_string();
  let child_errors: Vec<_> = errors.iter().filter(|error| error.log_source == source).collect();
  assert_eq!(child_errors.len(), 2, "{child_errors:?}");
  assert_eq!(child_errors[0].cause_name.as_deref(), Some(core::any::type_name::<&str>()));
  assert_eq!(child_errors[1].cause_name.as_deref(), Some("PostRestartException"));
  assert!(child_errors[1].message.contains("factory failed before returning instance 2"));
}

#[test]
fn issue301_custom_stop_is_the_parents_second_decision() {
  let decisions = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&decisions);
  let strategy = SupervisorStrategy::one_for_one(3).with_decider(move |child, cause| {
    let mut decisions = recorded.lock().unwrap();
    let directive = if decisions.is_empty() { Directive::Restart } else { Directive::Stop };
    decisions.push((child.clone(), format!("{:?}", cause.kind()), directive));
    directive
  });
  let mut scenario = PostRestartFailure::run(strategy);
  scenario.assert_terminated_once();
  assert_eq!(
    *decisions.lock().unwrap(),
    [
      (scenario.child.clone(), String::from("MessageHandling"), Directive::Restart),
      (scenario.child.clone(), String::from("PostRestart"), Directive::Stop),
    ],
    "the parent must explicitly stop the same child after its second failure"
  );
  assert_eq!(
    *scenario.hooks.lock().unwrap(),
    [RestartHook::BeforeRestart(1), RestartHook::Stop(1), RestartHook::AfterRestart(2), RestartHook::Stop(2)]
  );
  scenario.assert_supervision_error();
}

#[test]
fn issue301_exhausted_restart_permission_stops_the_second_instance() {
  let decisions = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&decisions);
  let strategy = SupervisorStrategy::one_for_one(1).with_decider(move |child, _| {
    recorded.lock().unwrap().push(child.clone());
    Directive::Restart
  });
  let mut scenario = PostRestartFailure::run(strategy);
  scenario.assert_terminated_once();
  assert!(
    scenario.hooks.lock().unwrap().starts_with(&[
      RestartHook::BeforeRestart(1),
      RestartHook::Stop(1),
      RestartHook::AfterRestart(2),
    ]),
    "the permitted first Restart must reach instance 2"
  );
  assert_eq!(
    *decisions.lock().unwrap(),
    [scenario.child.clone(), scenario.child.clone()],
    "the parent must ask its decider about the second failure before applying the exhausted limit"
  );
  assert_eq!(
    *scenario.hooks.lock().unwrap(),
    [RestartHook::BeforeRestart(1), RestartHook::Stop(1), RestartHook::AfterRestart(2), RestartHook::Stop(2)],
    "the exhausted limit must stop instance 2 without restarting it"
  );
  scenario.assert_supervision_error();
}

#[test]
fn issue301_user_guardian_default_stop_runs_the_installed_instances_hook() {
  let mut spec = FraktorSpec::new("GuardianPostRestartFailureSpec");
  let errors = subscribe_errors(spec.system_mut());
  let hooks = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&hooks);
  let instances = AtomicUsize::new(0);
  let child = spec.system_mut().actor_of(Props::new(move || FailsSecondPostRestart {
    instance: instances.fetch_add(1, Ordering::SeqCst) + 1,
    hooks: Arc::clone(&recorded),
  }));
  let watcher = spec.test_actor();
  spec.system_mut().watch(&watcher, &child);
  child.tell(Ping, watcher.clone());
  spec.system_mut().run_until_idle();
  assert_eq!(spec.expect_msg_type::<usize>(), 1);
  child.tell(DieReply, watcher);
  spec.system_mut().run_until_idle();
  let mut scenario = PostRestartFailure { spec, child, hooks, errors };
  scenario.assert_terminated_once();
  assert!(!scenario.spec.system().is_terminated(), "/user stays up after deciding the child's failure");
  assert_eq!(
    *scenario.hooks.lock().unwrap(),
    [RestartHook::BeforeRestart(1), RestartHook::Stop(1), RestartHook::AfterRestart(2), RestartHook::Stop(2)],
    "the /user default Stop must run post_stop on instance 2"
  );
  scenario.assert_supervision_error();
}

#[test]
fn issue301_initial_failure_and_failed_restart_reach_distinct_parent_decisions() {
  use fraktor_actor_kernel::kernel::actor::supervision::FailureKind;

  let mut spec = FraktorSpec::new("DistinguishStartAndRestart");
  let attempts = AtomicUsize::new(0);
  let hooks = Arc::new(Mutex::new(Vec::new()));
  let recorded_hooks = Arc::clone(&hooks);
  let decisions = Arc::new(Mutex::new(Vec::new()));
  let recorded_decisions = Arc::clone(&decisions);
  let parent = start_supervisor(
    &mut spec,
    SupervisorStrategy::one_for_one(3).with_decider(move |child, cause| {
      let answer = match cause.kind() {
        | FailureKind::Initialization | FailureKind::MessageHandling => Directive::Restart,
        | FailureKind::Killed | FailureKind::DeathPact | FailureKind::PostRestart => Directive::Stop,
        | FailureKind::NonException => Directive::Escalate,
      };
      recorded_decisions.lock().unwrap().push((child.clone(), cause.kind(), answer));
      answer
    }),
  );
  let child = start_child(
    &mut spec,
    &parent,
    Props::new(move || {
      let attempt = attempts.fetch_add(1, Ordering::SeqCst);
      assert!(attempt != 0, "initial factory attempt fails before returning an instance");
      FailsSecondPostRestart { instance: attempt, hooks: Arc::clone(&recorded_hooks) }
    }),
  );
  let watcher = spec.test_actor();
  spec.system_mut().watch(&watcher, &child);
  child.tell(Ping, watcher.clone());
  spec.system_mut().run_until_idle();
  assert_eq!(spec.expect_msg_type::<usize>(), 1);
  assert_eq!(*decisions.lock().unwrap(), [(child.clone(), FailureKind::Initialization, Directive::Restart)]);

  child.tell(DieReply, watcher);
  spec.system_mut().run_until_idle();
  assert_eq!(
    *decisions.lock().unwrap(),
    [
      (child.clone(), FailureKind::Initialization, Directive::Restart),
      (child.clone(), FailureKind::MessageHandling, Directive::Restart),
      (child.clone(), FailureKind::PostRestart, Directive::Stop),
    ],
    "only the initial factory failure may be classified as Initialization"
  );
  let terminated = spec.expect_msg_type::<Terminated>();
  assert_eq!(terminated.target(), &child);
  assert!(terminated.existence_confirmed());
  spec.test_kit_mut().expect_no_message(Duration::ZERO);
  assert_eq!(
    *hooks.lock().unwrap(),
    [RestartHook::BeforeRestart(1), RestartHook::Stop(1), RestartHook::AfterRestart(2), RestartHook::Stop(2),]
  );
}

#[test]
fn issue301_initialization_retry_policy_defaults_to_stop_after_failed_restart() {
  let mut spec = FraktorSpec::new("InitializationRetryPolicy");
  let hooks = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&hooks);
  let attempts = AtomicUsize::new(0);
  let parent = start_supervisor(&mut spec, SupervisorStrategy::one_for_one_restarting_initialization_failures(4));
  let child = start_child(
    &mut spec,
    &parent,
    Props::new(move || {
      let attempt = attempts.fetch_add(1, Ordering::SeqCst);
      assert!(attempt != 0, "first initialization fails before returning an instance");
      FailsSecondPostRestart { instance: attempt, hooks: Arc::clone(&recorded) }
    }),
  );
  let watcher = spec.test_actor();
  spec.system_mut().watch(&watcher, &child);
  child.tell(Ping, watcher.clone());
  spec.system_mut().run_until_idle();
  assert_eq!(spec.expect_msg_type::<usize>(), 1, "the initial factory failure must be retried");

  child.tell(DieReply, watcher);
  spec.system_mut().run_until_idle();
  assert!(
    spec.system().is_actor_terminated(&child),
    "the initialization retry policy must stop on a failed restart even while retries remain: {:?}",
    hooks.lock().unwrap().as_slice()
  );
  let terminated = spec.expect_msg_type::<Terminated>();
  assert_eq!(terminated.target(), &child);
  assert!(terminated.existence_confirmed());
  spec.test_kit_mut().expect_no_message(Duration::ZERO);
  assert_eq!(
    *hooks.lock().unwrap(),
    [RestartHook::BeforeRestart(1), RestartHook::Stop(1), RestartHook::AfterRestart(2), RestartHook::Stop(2)]
  );
}
