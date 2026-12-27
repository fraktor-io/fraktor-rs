// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/
// BehaviorTestKitSpec.scala.

use std::{
  convert::Infallible,
  error::Error,
  fmt,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, OnceLock},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, Terminated},
  context::ActorContext,
  logging::LogLevel,
  props::Props,
  receptionist::{Receptionist, ServiceKey},
  timer::{TimerKey, TimerMode},
};
use fraktor_testkit_typed::behavior_test_kit::{
  effect::spawned::{Spawned, SpawnedAdapter, SpawnedAnonymous, SpawnedAnonymousAdapter},
  effect::{AskInitiated, Effect, Scheduled},
  BehaviorTestKit, CapturedLogEvent, TestInbox,
};

use std::any::Any;
use std::sync::Mutex;
#[derive(Clone)]
struct AdapterFn<U>(Arc<dyn Fn(U) -> Command + Send + Sync>);

impl<U> fmt::Debug for AdapterFn<U> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("AdapterFn(..)")
  }
}

impl<U> PartialEq for AdapterFn<U> {
  fn eq(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.0, &other.0)
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Reproduce {
  times: usize,
}

#[derive(Clone, Debug, PartialEq)]
enum CookieDistributorCommand {
  GiveMeCookies { nr_cookies: usize, reply_to: ActorRef<CookiesForYou> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CookiesForYou {
  nr_cookies: usize,
}

/// Commands of the `Parent` behavior in Pekko's `BehaviorTestKitSpec`.
#[derive(Clone, Debug, PartialEq)]
enum Command {
  SpawnChild,
  SpawnChildren(usize),
  SpawnChildrenWithProps(usize, Props),
  SpawnAnonymous(usize),
  SpawnAnonymousWithProps(usize, Props),
  /// The original types the child as `ActorRef[String]`; stopping does not
  /// use the message type.
  StopChild(ActorRef<Infallible>),
  SpawnAndWatchUnwatch(String),
  SpawnAndWatchWith(String),
  SpawnSession(ActorRef<ActorRef<String>>, ActorRef<String>),
  /// The original replies with `Done`; `()` plays its part.
  KillSession(ActorRef<String>, ActorRef<()>),
  SpawnAdapter,
  SpawnAdapterWithName(String),
  CreateMessageAdapterString(AdapterFn<String>, Option<ActorRef<ActorRef<String>>>),
  CreateMessageAdapterUsize(AdapterFn<usize>, Option<ActorRef<ActorRef<usize>>>),
  Log(String),
  Schedule {
    key: TimerKey,
    delay: Duration,
    mode: TimerMode,
    cmd: Box<Command>,
  },
  CancelSchedule(TimerKey),
  IsTimerActive(TimerKey, ActorRef<bool>),
  ScheduleOnce {
    delay: Duration,
    target: ActorRef<String>,
    message: String,
    reply_to: ActorRef<Arc<dyn Cancellable>>,
  },
  AskForCookiesFrom(ActorRef<CookieDistributorCommand>),
  RegisterWithReceptionist(String),
}

/// The original `Parent.init` wrapped in `Behaviors::with_timers` (#1335), with
/// the commands of [`Command`] and the `Terminated` signal handler (#1336). The
/// original fails on a command it does not expect, such as spawning no
/// children.
fn parent_init() -> Behavior<Command> {
  Behaviors::with_timers(|timers| {
    Behaviors::receive_with_signal(
      move |context, command: Command| {
        match command {
          | Command::SpawnChild => {
            context.spawn(child_initial(), "child");
          },
          | Command::SpawnChildren(number_of_children) if number_of_children > 0 => {
            for index in 0..number_of_children {
              context.spawn(child_initial(), &format!("child{index}"));
            }
          },
          | Command::SpawnChildrenWithProps(number_of_children, props) if number_of_children > 0 => {
            for index in 0..number_of_children {
              context.spawn_with_props(child_initial(), &format!("child{index}"), props.clone());
            }
          },
          | Command::SpawnAnonymous(number_of_children) if number_of_children > 0 => {
            for _ in 0..number_of_children {
              context.spawn_anonymous(child_initial());
            }
          },
          | Command::SpawnAnonymousWithProps(number_of_children, props) if number_of_children > 0 => {
            for _ in 0..number_of_children {
              context.spawn_anonymous_with_props(child_initial(), props.clone());
            }
          },
          | Command::StopChild(child) => context.stop(&child),
          | Command::SpawnAndWatchUnwatch(name) => {
            let child = context.spawn(child_initial(), &name);
            context.watch(&child);
            context.unwatch(&child);
          },
          | Command::SpawnAndWatchWith(ref name) => {
            let child = context.spawn(child_initial(), name);
            context.watch_with(&child, command.clone());
          },
          | Command::SpawnSession(reply_to, session_handler) => {
            let session = context.spawn_anonymous(Behaviors::receive_message(move |message: String| {
              session_handler.tell(message);
              Behaviors::same()
            }));
            reply_to.tell(session);
          },
          | Command::KillSession(session, reply_to) => {
            context.stop(&session);
            reply_to.tell(());
          },
          | Command::SpawnAdapter => {
            context.spawn_message_adapter(|r: Reproduce| Command::SpawnAnonymous(r.times));
          },
          | Command::SpawnAdapterWithName(name) => {
            context.spawn_message_adapter_named(|r: Reproduce| Command::SpawnAnonymous(r.times), &name);
          },
          | Command::CreateMessageAdapterString(f, reply_to) => {
            let adaptor = context.message_adapter(move |s: String| (f.0)(s));
            if let Some(reply) = reply_to {
              reply.tell(adaptor);
            }
          },
          | Command::CreateMessageAdapterUsize(f, reply_to) => {
            let adaptor = context.message_adapter(move |n: usize| (f.0)(n));
            if let Some(reply) = reply_to {
              reply.tell(adaptor);
            }
          },
          | Command::Log(what) => {
            context.log().info(&what);
          },
          | Command::AskForCookiesFrom(distributor) => {
            let nr_cookies = 3;
            context.ask(
              &distributor,
              Duration::from_secs(10),
              move |reply_to| CookieDistributorCommand::GiveMeCookies { nr_cookies, reply_to },
              |result: Result<CookiesForYou, Arc<dyn Error + Send + Sync>>| match result {
                | Ok(cfy) => Command::Log(format!("Got {} cookies from distributor", cfy.nr_cookies)),
                | Err(ex) => Command::Log(format!("Failed to get cookies: {ex}")),
              },
            );
          },
          | Command::RegisterWithReceptionist(name) => {
            let key = ServiceKey::new(name);
            context.system().receptionist().tell(Receptionist::register(&key, context.self_ref()));
          },
          | Command::Schedule { key, delay, mode, cmd } => {
            let started = match mode {
              | TimerMode::SingleMode => timers.start_single_timer(key, *cmd, delay),
              | TimerMode::FixedDelayMode => timers.start_timer_with_fixed_delay_with_initial(key, *cmd, delay, delay),
              | TimerMode::FixedDelayModeWithInitialDelay(initial_delay) => {
                timers.start_timer_with_fixed_delay_with_initial(key, *cmd, initial_delay, delay)
              },
              | TimerMode::FixedRateMode => timers.start_timer_at_fixed_rate_with_initial(key, *cmd, delay, delay),
              | TimerMode::FixedRateModeWithInitialDelay(initial_delay) => {
                timers.start_timer_at_fixed_rate_with_initial(key, *cmd, initial_delay, delay)
              },
            };
            started.expect("the scheduler takes the timer");
          },
          | Command::CancelSchedule(key) => {
            timers.cancel(key);
          },
          | Command::IsTimerActive(key, reply_to) => {
            reply_to.tell(timers.is_timer_active(key));
          },
          | Command::ScheduleOnce { delay, target, message, reply_to } => {
            let cancellable = context.schedule_once(delay, &target, message);
            reply_to.tell(cancellable);
          },
          | unexpected => panic!("Unexpected command: {unexpected:?}"),
        }
        Behaviors::same()
      },
      |context, signal| match signal {
        | Signal::Terminated(_) | Signal::ChildFailed(_) => {
          context.log().debug("Terminated");
          Behaviors::same()
        },
        | _ => Behaviors::unhandled(),
      },
    )
  })
}

// BehaviorTestKit's receptionist support must "register with receptionist without crash".
#[test]
fn register_with_receptionist_without_crash() {
  let mut kit = BehaviorTestKit::new(parent_init());
  kit.run(Command::RegisterWithReceptionist("aladin".to_owned()));
}

// BehaviorTestKit's receptionist support must "capture Register message in receptionist's inbox".
#[test]
fn capture_register_message_in_receptionist_inbox() {
  let mut kit = BehaviorTestKit::new(parent_init());
  assert!(!kit.receptionist_inbox().has_messages());
  kit.run(Command::RegisterWithReceptionist("aladin".to_owned()));
  assert!(kit.receptionist_inbox().has_messages());
  let actor = kit.self_inbox().actor_ref().clone();
  kit.receptionist_inbox().expect_message(Receptionist::register(&ServiceKey::new("aladin"), actor));
  assert!(!kit.receptionist_inbox().has_messages());
}

/// The original `Child.Action`, a sealed trait with no case.
type Action = Infallible;

/// The original `Child.initial`. It is one value, as the original `val` is:
/// an effect compares the spawned behavior by identity.
fn child_initial() -> Behavior<Action> {
  static INITIAL: OnceLock<Behavior<Action>> = OnceLock::new();
  INITIAL.get_or_init(|| Behaviors::receive(|_, message: Action| match message {})).clone()
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
  match (payload.downcast_ref::<String>(), payload.downcast_ref::<&str>()) {
    | (Some(message), _) => message.clone(),
    | (None, Some(message)) => (*message).to_owned(),
    | (None, None) => String::new(),
  }
}

fn custom_props() -> Props {
  Props::empty().with_dispatcher_from_config("cat")
}

// BehaviorTestKit must "allow assertions on effect type".
#[test]
fn behavior_test_kit_must_allow_assertions_on_effect_type() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAnonymous(1));
  let spawn_anonymous = testkit.expect_effect_matching(|effect| match effect {
    | Effect::SpawnedAnonymous(spawned) => Some(spawned.clone()),
    | _ => None,
  });
  assert_eq!(spawn_anonymous.props(), &Props::empty());
}

// BehaviorTestKit must "allow expecting NoEffects by type".
#[test]
fn behavior_test_kit_must_allow_expecting_no_effects_by_type() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.expect_effect_matching(|effect| matches!(effect, Effect::NoEffects).then_some(()));
}

// BehaviorTestKit must "allow expecting NoEffects".
#[test]
fn behavior_test_kit_must_allow_expecting_no_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.expect_effect(&Effect::NoEffects);
}

// BehaviorTestKit must "return if effects have taken place".
#[test]
fn behavior_test_kit_must_return_if_effects_have_taken_place() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  assert!(!testkit.has_effects());
  testkit.run(Command::SpawnAnonymous(1));
  assert!(testkit.has_effects());
}

// BehaviorTestKit must "allow assertions using partial functions - no match".
#[test]
fn behavior_test_kit_must_allow_assertions_using_partial_functions_no_match() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnChildren(1));
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.expect_effect_matching(|effect| matches!(effect, Effect::SpawnedAnonymous(_)).then_some(()));
  }));
  let Err(payload) = outcome else { panic!("the effect was expected not to match") };
  let message = panic_message(payload.as_ref());
  assert!(message.starts_with("expected matching effect but got: "), "{message}");
}

// BehaviorTestKit must "allow assertions using partial functions - match".
#[test]
fn behavior_test_kit_must_allow_assertions_using_partial_functions_match() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnChildren(1));
  let child_name = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(child_name, "child0");
}

// BehaviorTestKit must "allow assertions using partial functions - match on NoEffect".
#[test]
fn behavior_test_kit_must_allow_assertions_using_partial_functions_match_on_no_effect() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let has_effects = testkit.expect_effect_matching(|effect| match effect {
    | Effect::NoEffects => Some(false),
    | _ => None,
  });
  assert!(!has_effects);
}

// BehaviorTestKit must "return default address" (BehaviorTestKitSpec.scala:288).
#[test]
fn behavior_test_kit_must_return_default_address() {
  let testkit = BehaviorTestKit::new(parent_init());
  let expected = Address::new("fraktor", "StubbedActorContext");
  assert_eq!(testkit.context().system().address(), &expected);
  let context: &dyn ActorContext<Command> = testkit.context();
  assert_eq!(context.system().address(), &expected);
}

// BehaviorTestKit's spawn must "create children when no props specified".
#[test]
fn behavior_test_kit_spawn_must_create_children_when_no_props_specified() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnChildren(2));
  let effects = testkit.retrieve_all_effects();
  assert_eq!(
    effects,
    vec![
      Effect::Spawned(Spawned::new(child_initial(), "child0")),
      Effect::Spawned(Spawned::with_props(child_initial(), "child1", Props::empty())),
    ]
  );
}

// BehaviorTestKit's spawn must "create children when props specified and record effects".
#[test]
fn behavior_test_kit_spawn_must_create_children_when_props_specified_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let props = custom_props();
  testkit.run(Command::SpawnChildrenWithProps(2, props.clone()));
  let effects = testkit.retrieve_all_effects();
  assert_eq!(
    effects,
    vec![
      Effect::Spawned(Spawned::with_props(child_initial(), "child0", props.clone())),
      Effect::Spawned(Spawned::with_props(child_initial(), "child1", props)),
    ]
  );
}

// BehaviorTestkit's spawnAnonymous must "create children when no props specified and record
// effects".
#[test]
fn behavior_test_kit_spawn_anonymous_must_create_children_when_no_props_specified_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAnonymous(2));
  let effects = testkit.retrieve_all_effects();
  assert_eq!(
    effects,
    vec![
      Effect::SpawnedAnonymous(SpawnedAnonymous::with_props(child_initial(), Props::empty())),
      Effect::SpawnedAnonymous(SpawnedAnonymous::with_props(child_initial(), Props::empty())),
    ]
  );
}

// BehaviorTestkit's spawnAnonymous must "create children when props specified and record effects".
#[test]
fn behavior_test_kit_spawn_anonymous_must_create_children_when_props_specified_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let props = custom_props();
  testkit.run(Command::SpawnAnonymousWithProps(2, props.clone()));
  let effects = testkit.retrieve_all_effects();
  assert_eq!(
    effects,
    vec![
      Effect::SpawnedAnonymous(SpawnedAnonymous::with_props(child_initial(), props.clone())),
      Effect::SpawnedAnonymous(SpawnedAnonymous::with_props(child_initial(), props)),
    ]
  );
}

// BehaviorTestKit's watch must "record effects for watching and unwatching".
#[test]
fn behavior_test_kit_watch_must_record_effects_for_watching_and_unwatching() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAndWatchUnwatch("hello".to_owned()));
  let child = testkit.child_inbox_named::<Action>("hello").actor_ref().to_nothing();
  assert_eq!(
    testkit.retrieve_all_effects(),
    vec![
      Effect::Spawned(Spawned::new(child_initial(), "hello")),
      Effect::Watched(child.clone()),
      Effect::Unwatched(child),
    ]
  );
}

// BehaviorTestKit's watch must "record effects for watchWith".
#[test]
fn behavior_test_kit_watch_must_record_effects_for_watch_with() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let spawn_and_watch_with = Command::SpawnAndWatchWith("hello".to_owned());
  testkit.run(spawn_and_watch_with.clone());
  let child = testkit.child_inbox_named::<Action>("hello").actor_ref().to_nothing();
  assert_eq!(
    testkit.retrieve_all_effects(),
    vec![Effect::Spawned(Spawned::new(child_initial(), "hello")), Effect::WatchedWith(child, spawn_and_watch_with),]
  );
}

// BehaviorTestKit's child actor support must "allow retrieving and killing".
#[test]
fn behavior_test_kit_child_actor_support_must_allow_retrieving_and_killing() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let h = TestInbox::<String>::new();

  let session_ref = testkit
    .run_ask::<ActorRef<String>>(|reply_to| Command::SpawnSession(reply_to, h.actor_ref().clone()))
    .receive_reply();

  let s = testkit.expect_effect_matching(|effect| match effect {
    | Effect::SpawnedAnonymous(spawned) => Some(spawned.clone()),
    | _ => None,
  });
  // must be able to get the created ref, even without explicit reply
  assert!(s.child_ref().is_some_and(|child| *child == session_ref));

  let session = testkit.child_test_kit(&session_ref);
  session.run("hello".to_owned());
  assert_eq!(h.receive_all(), vec!["hello".to_owned()]);

  testkit.run_ask(|reply_to| Command::KillSession(session_ref.clone(), reply_to)).expect_reply(());

  testkit.expect_effect_matching(|effect| matches!(effect, Effect::Stopped(_)).then_some(()));
}

// BehaviorTestKit's child actor support must "stop and restart a named child".
#[test]
fn behavior_test_kit_child_actor_support_must_stop_and_restart_a_named_child() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnChild);
  let child = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.clone()),
    | _ => None,
  });

  let Some(child_ref) = child.child_ref() else { panic!("a recorded effect carries the child") };
  testkit.run(Command::StopChild(child_ref.clone()));
  testkit.expect_effect(&Effect::Stopped(child.child_name().to_owned()));

  testkit.run(Command::SpawnChild);
  let new_child = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.clone()),
    | _ => None,
  });
  assert_eq!(child.child_name(), new_child.child_name());
}

// BehaviorTestKit must "allow retrieving log messages issued by behavior".
#[test]
fn behavior_test_kit_must_allow_retrieving_log_messages_issued_by_behavior() {
  let what = "Hello!";
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Log(what.to_owned()));
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, what)]);
}

// BehaviorTestKit must "allow clearing log messages issued by behavior".
#[test]
fn behavior_test_kit_must_allow_clearing_log_messages_issued_by_behavior() {
  let what = "Hi!";
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Log(what.to_owned()));
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Info, what)]);
  testkit.clear_log();
  assert!(testkit.log_entries().is_empty());
}

// BehaviorTestKit's signal must "not throw thread validation errors when context log is accessed".
#[test]
fn behavior_test_kit_signal_must_not_throw_thread_validation_errors_when_context_log_is_accessed() {
  let other = TestInbox::<String>::new();
  let mut testkit = BehaviorTestKit::new(parent_init());
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.signal(&Signal::Terminated(Terminated::new(other.actor_ref())));
  }));
  assert!(outcome.is_ok(), "signal must not fail thread validation when accessing context.log");
  assert_eq!(testkit.log_entries(), vec![CapturedLogEvent::new(LogLevel::Debug, "Terminated")]);
}

// RED tests for #1361 (docs/pekko-differences.md row 189):
// Pekko v2.0.0 `StubbedActorContext.scala:115-129` constructs
// `BehaviorTestKitImpl` inside `spawn` / `spawnAnonymous`, which immediately
// starts the child's behavior. Side effects of `Behaviors.setup` and any panic
// during child start must be observable immediately after `spawn`, without
// calling `child_test_kit` or `child_inbox`.
#[test]
fn stubbed_actor_context_must_start_child_setup_immediately_on_spawn() {
  let started = TestInbox::<&'static str>::named("started");
  let started_ref = started.actor_ref().clone();
  let parent = Behaviors::receive(move |context, ()| {
    let notify = started_ref.clone();
    context.spawn(
      Behaviors::setup(move |_child_ctx| {
        notify.tell("child-started");
        Behaviors::empty::<()>()
      }),
      "eager-child",
    );
    Behaviors::same()
  });

  let mut testkit = BehaviorTestKit::new(parent);
  testkit.run(());

  assert_eq!(
    started.receive_all(),
    vec!["child-started"],
    "StubbedActorContext.scala:121-129 must start child behavior during spawn before child_test_kit is called",
  );
}

#[test]
fn stubbed_actor_context_must_propagate_child_start_panic_on_spawn() {
  let parent = Behaviors::receive(|context, ()| {
    context.spawn(
      Behaviors::setup(|_child_ctx| -> Behavior<()> {
        panic!("child setup boom");
      }),
      "failing-child",
    );
    Behaviors::same()
  });

  let mut testkit = BehaviorTestKit::new(parent);
  let result = panic::catch_unwind(AssertUnwindSafe(|| {
    testkit.run(());
  }));
  let payload =
    result.expect_err("child start panic must fail the parent's spawn immediately (StubbedActorContext.scala:121-129)");
  assert!(panic_message(payload.as_ref()).contains("child setup boom"));
}

// "timer support" must "schedule and cancel timers".
#[test]
fn timer_support_must_schedule_and_cancel_timers() {
  let mut testkit = BehaviorTestKit::new(parent_init());

  testkit.run_ask(|reply_to| Command::IsTimerActive(TimerKey::from("abc"), reply_to)).expect_reply(false);

  testkit.run(Command::Schedule {
    key: TimerKey::from("abc"),
    delay: Duration::from_secs(42),
    mode: TimerMode::SingleMode,
    cmd: Box::new(Command::SpawnChild),
  });
  let duration = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled)
      if scheduled.key() == &TimerKey::from("abc")
        && scheduled.msg() == &Command::SpawnChild
        && scheduled.mode() == TimerMode::SingleMode
        && !scheduled.overriding() =>
    {
      Some(scheduled.delay())
    },
    | _ => None,
  });
  assert_eq!(duration, Duration::from_secs(42));

  testkit.run_ask(|reply_to| Command::IsTimerActive(TimerKey::from("abc"), reply_to)).expect_reply(true);

  testkit.run(Command::CancelSchedule(TimerKey::from("abc")));
  let cancelled_key = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerCancelled(key) => Some(key.clone()),
    | _ => None,
  });
  assert_eq!(cancelled_key, TimerKey::from("abc"));

  testkit.run_ask(|reply_to| Command::IsTimerActive(TimerKey::from("abc"), reply_to)).expect_reply(false);
}

// "timer support" must "schedule and fire timers".
#[test]
fn timer_support_must_schedule_and_fire_timers() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Schedule {
    key: TimerKey::from("abc"),
    delay: Duration::from_secs(42),
    mode: TimerMode::SingleMode,
    cmd: Box::new(Command::SpawnChild),
  });
  let scheduled = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled)
      if scheduled.key() == &TimerKey::from("abc")
        && scheduled.msg() == &Command::SpawnChild
        && scheduled.mode() == TimerMode::SingleMode
        && !scheduled.overriding() =>
    {
      Some(scheduled.clone())
    },
    | _ => None,
  });
  assert_eq!(scheduled.delay(), Duration::from_secs(42));

  scheduled.send();
  testkit.run_one();
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) if spawned.child_name() == "child" => Some(()),
    | _ => None,
  });

  // no effect since the timer's mode was single, hence removed after fired
  scheduled.send();
  assert!(!testkit.self_inbox().has_messages());
}

// "timer support" must "schedule and fire timers multiple times".
#[test]
fn timer_support_must_schedule_and_fire_timers_multiple_times() {
  let delay = Duration::from_secs(42);
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::Schedule {
    key: TimerKey::from("abc"),
    delay,
    mode: TimerMode::FixedRateMode,
    cmd: Box::new(Command::SpawnChild),
  });
  let scheduled = testkit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(scheduled)
      if scheduled.key() == &TimerKey::from("abc")
        && scheduled.msg() == &Command::SpawnChild
        && scheduled.mode() == TimerMode::FixedRateModeWithInitialDelay(delay)
        && !scheduled.overriding() =>
    {
      Some(scheduled.clone())
    },
    | _ => None,
  });
  assert_eq!(scheduled.delay(), delay);

  scheduled.send();
  testkit.run_one();
  let child = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) if spawned.child_name() == "child" => spawned.child_ref().cloned(),
    | _ => None,
  });

  testkit.run(Command::StopChild(child));
  testkit.expect_effect(&Effect::Stopped("child".to_owned()));

  // when scheduling with fixed rate the timer remains scheduled
  scheduled.send();
  testkit.run_one();
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) if spawned.child_name() == "child" => Some(()),
    | _ => None,
  });

  testkit.run(Command::CancelSchedule(TimerKey::from("abc")));
  testkit.expect_effect(&Effect::TimerCancelled(TimerKey::from("abc")));
}

// "BehaviorTestKit's scheduleOnce" must "return a Cancellable that follows the Cancellable
// contract".
#[test]
fn behavior_test_kit_schedule_once_must_return_a_cancellable_that_follows_the_cancellable_contract() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let target = TestInbox::<String>::named("target");
  let reply_to = TestInbox::<Arc<dyn Cancellable>>::named("cancellable");
  let delay = Duration::from_secs(42);

  testkit.run(Command::ScheduleOnce {
    delay,
    target: target.actor_ref().clone(),
    message: "hello".to_owned(),
    reply_to: reply_to.actor_ref().clone(),
  });

  // `case Effect.Scheduled(`delay`, _, "hello")` compares the delay and the
  // message by value (#1989).
  testkit.expect_effect(&Effect::Scheduled(Scheduled::expected(delay, target.actor_ref(), "hello".to_owned())));

  let cancellable = reply_to.receive_message();
  assert!(!cancellable.is_cancelled());

  assert!(cancellable.cancel());
  assert!(cancellable.is_cancelled());

  assert!(!cancellable.cancel());
  assert!(cancellable.is_cancelled());
}

// BehaviorTestkit's spawnMessageAdapter must "create adapters without name and record effects".
#[test]
fn behavior_test_kit_spawn_message_adapter_must_create_adapters_without_name_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAdapter);
  let effects = testkit.retrieve_all_effects();
  assert_eq!(effects, vec![Effect::SpawnedAnonymousAdapter(SpawnedAnonymousAdapter::new())]);
}

// BehaviorTestkit's spawnMessageAdapter must "create adapters with name and record effects".
#[test]
fn behavior_test_kit_spawn_message_adapter_must_create_adapters_with_name_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAdapterWithName("adapter".to_owned()));
  let effects = testkit.retrieve_all_effects();
  assert_eq!(effects, vec![Effect::SpawnedAdapter(SpawnedAdapter::new("adapter"))]);
}

// BehaviorTestkit's messageAdapter must "create message adapters and record effects".
#[test]
fn behavior_test_kit_message_adapter_must_create_message_adapters_and_record_effects() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::CreateMessageAdapterString(AdapterFn(Arc::new(|_: String| Command::SpawnChildren(1))), None));
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::MessageAdapter(adapter) if adapter.is_for::<String>() => Some(()),
    | _ => None,
  });
}

// BehaviorTestkit's messageAdapter must "create message adapter and receive messages via the newly
// created adapter".
#[test]
fn behavior_test_kit_message_adapter_must_create_message_adapter_and_receive_messages_via_newly_created_adapter() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let reply_to = TestInbox::<ActorRef<usize>>::named("replyTo");
  testkit.run(Command::CreateMessageAdapterUsize(
    AdapterFn(Arc::new(Command::SpawnChildren)),
    Some(reply_to.actor_ref().clone()),
  ));
  testkit.expect_effect_matching(|effect| match effect {
    | Effect::MessageAdapter(adapter) if adapter.is_for::<usize>() => Some(()),
    | _ => None,
  });
  let adaptor_ref = reply_to.receive_message();
  adaptor_ref.tell(2);
  assert!(testkit.self_inbox().has_messages());
  testkit.run_one();
  let child0 = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(child0, "child0");
  let child1 = testkit.expect_effect_matching(|effect| match effect {
    | Effect::Spawned(spawned) => Some(spawned.child_name().to_owned()),
    | _ => None,
  });
  assert_eq!(child1, "child1");
}

// BehaviorTestkit's run can "run behaviors with messages without canonicalization".
#[test]
fn behavior_test_kit_run_can_run_behaviors_with_messages_without_canonicalization() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  testkit.run(Command::SpawnAdapterWithName("adapter".to_owned()));
  assert!(!testkit.current_behavior().is_same());
  assert!(testkit.returned_behavior().is_same());
}

// BehaviorTestKit's ask must "reify the ask for inspection".
#[test]
fn behavior_test_kit_ask_must_reify_the_ask_for_inspection() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  assert_eq!(
    effect,
    AskInitiated::expected::<CookieDistributorCommand, CookiesForYou>(cd_inbox.actor_ref(), Duration::from_secs(10))
  );
  let sent = cd_inbox.receive_message();
  assert_eq!(effect.ask_message_cloned::<CookieDistributorCommand>(), Some(sent));

  let success_response = effect.adapt_response(CookiesForYou { nr_cookies: 10 });
  match success_response {
    | Command::Log(what) => assert!(what.starts_with("Got 10 cookies"), "unexpected: {what}"),
    | other => panic!("expected Command::Log, got {other:?}"),
  }

  let timeout_response = effect.adapt_timeout();
  match timeout_response {
    | Command::Log(what) => {
      assert!(what.starts_with("Failed to get cookies: Ask timed out on ["), "unexpected: {what}");
    },
    | other => panic!("expected Command::Log, got {other:?}"),
  }
}

// BehaviorTestKit's ask must "allow the ask to be completed with success".
#[test]
fn behavior_test_kit_ask_must_allow_the_ask_to_be_completed_with_success() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  let CookieDistributorCommand::GiveMeCookies { nr_cookies: cookies_requested, .. } =
    effect.ask_message_cloned::<CookieDistributorCommand>().expect("ask message present");
  let cookies_given = cookies_requested;
  effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: cookies_given });

  assert!(!testkit.self_inbox().has_messages());
  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert_eq!(log_entries[0].message(), format!("Got {cookies_given} cookies from distributor"));
}

// BehaviorTestKit's ask must "allow the ask to be manually timed out".
#[test]
fn behavior_test_kit_ask_must_allow_the_ask_to_be_manually_timed_out() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  assert!(effect.ask_message_cloned::<CookieDistributorCommand>().is_some());

  effect.timeout(&mut testkit);

  assert!(!testkit.self_inbox().has_messages());
  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert!(
    log_entries[0].message().starts_with("Failed to get cookies: Ask timed out on ["),
    "unexpected log: {}",
    log_entries[0].message()
  );
}

// BehaviorTestKit's ask must "not allow a completed ask to be completed or timed out again".
#[test]
fn behavior_test_kit_ask_must_not_allow_a_completed_ask_to_be_completed_or_timed_out_again() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 0 });

  let second_reply = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 1 });
  }));
  assert!(second_reply.is_err(), "completing an already-completed ask must fail");

  let late_timeout = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.timeout(&mut testkit);
  }));
  assert!(late_timeout.is_err(), "timing out an already-completed ask must fail");

  let log_entries = testkit.log_entries();
  assert_eq!(log_entries.len(), 1);
  assert!(log_entries[0].message().starts_with("Got 0 cookies from distributor"));

  assert!(!testkit.has_effects());
  assert!(!testkit.self_inbox().has_messages());
}

// BehaviorTestKit's ask must "not allow a timed-out ask to be completed or timed out again".
#[test]
fn behavior_test_kit_ask_must_not_allow_a_timed_out_ask_to_be_completed_or_timed_out_again() {
  let mut testkit = BehaviorTestKit::new(parent_init());
  let cd_inbox = TestInbox::<CookieDistributorCommand>::new();

  testkit.run(Command::AskForCookiesFrom(cd_inbox.actor_ref().clone()));
  assert!(cd_inbox.has_messages());

  let effect = testkit.expect_effect_matching(|effect| match effect {
    | Effect::AskInitiated(ask) => Some(ask.clone()),
    | _ => None,
  });

  effect.timeout(&mut testkit);

  let log_entries = testkit.log_entries();
  testkit.clear_log();
  assert_eq!(log_entries.len(), 1);
  assert!(log_entries[0].message().starts_with("Failed to get cookies: Ask timed out on ["));

  let late_reply = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.respond_with(&mut testkit, CookiesForYou { nr_cookies: 1 });
  }));
  assert!(late_reply.is_err(), "completing a timed-out ask must fail");

  let second_timeout = panic::catch_unwind(AssertUnwindSafe(|| {
    effect.timeout(&mut testkit);
  }));
  assert!(second_timeout.is_err(), "timing out an already-timed-out ask must fail");

  assert!(testkit.log_entries().is_empty());
  assert!(!testkit.has_effects());
  assert!(!testkit.self_inbox().has_messages());
}

// #1989 (1/3): A child actor spawned from BehaviorTestKit must be able to use
// Behaviors::with_timers and record TimerScheduled in its child BehaviorTestKit.
#[test]
fn a_spawned_child_can_use_with_timers_and_record_timer_effects() {
  #[derive(Clone, Debug, PartialEq, Eq)]
  enum ChildMsg {
    Tick,
  }
  #[derive(Clone, Debug, PartialEq, Eq)]
  enum ParentMsg {
    SpawnTimerChild,
  }

  let child_slot: Arc<Mutex<Option<ActorRef<ChildMsg>>>> = Arc::new(Mutex::new(None));
  let child_slot_in = Arc::clone(&child_slot);
  let parent = Behaviors::receive(move |context, msg| match msg {
    | ParentMsg::SpawnTimerChild => {
      let child = Behaviors::with_timers(|timers| {
        timers
          .start_single_timer("k", ChildMsg::Tick, Duration::from_millis(50))
          .expect("the scheduler takes the timer");
        Behaviors::empty()
      });
      *child_slot_in.lock().unwrap() = Some(context.spawn(child, "timer-child"));
      Behaviors::same()
    },
  });

  let mut kit = BehaviorTestKit::new(parent);
  kit.run(ParentMsg::SpawnTimerChild);
  let child_ref = child_slot.lock().unwrap().clone().expect("child was spawned");
  let child_kit = kit.child_test_kit(&child_ref);
  let scheduled = child_kit.expect_effect_matching(|effect| match effect {
    | Effect::TimerScheduled(timer) => Some(timer.clone()),
    | _ => None,
  });
  assert_eq!(scheduled.msg(), &ChildMsg::Tick);
}

// #1989: the child of `spawn_message_adapter` is a test kit of the adapter's
// input type `U` (Pekko StubbedActorContext.scala:175-189), which the test
// reads with `U`. Pekko also records the input in the child's inbox; fraktor
// does not, as that would ask `U: Clone` of `spawn_message_adapter`
// (docs/pekko-differences.md).
#[test]
fn spawn_message_adapter_child_is_a_test_kit_of_the_input_type() {
  #[derive(Clone, Debug, PartialEq, Eq)]
  enum ParentMsg {
    Adapted(u32),
  }

  let adapter_slot: Arc<Mutex<Option<ActorRef<u32>>>> = Arc::new(Mutex::new(None));
  let adapter_slot_in = Arc::clone(&adapter_slot);
  let parent = Behaviors::setup(move |context| {
    let adapter = context.spawn_message_adapter_named(|n: u32| ParentMsg::Adapted(n), "num");
    *adapter_slot_in.lock().unwrap() = Some(adapter);
    Behaviors::empty()
  });

  let mut kit = BehaviorTestKit::new(parent);
  let typed_adapter = adapter_slot.lock().unwrap().clone().expect("adapter was spawned");
  typed_adapter.tell(42u32);

  assert_eq!(kit.self_inbox().receive_all(), vec![ParentMsg::Adapted(42)]);
  assert!(!kit.child_inbox(&typed_adapter).has_messages());
  let child_kit = kit.child_test_kit(&typed_adapter);
  child_kit.run(7);
  assert!(!child_kit.has_effects());
}

// #1989: a recorded `Effect::Scheduled` compares equal to the one the test
// expects with `Scheduled::expected` when the delay, target and message are
// equal, as Pekko's `final case class Scheduled[U]` (Effect.scala:268-270)
// does in `expectEffect`.
#[test]
fn effect_scheduled_compares_the_message_with_the_expected_one_by_value() {
  #[derive(Clone, Debug, PartialEq, Eq)]
  struct ScheduleTwice(ActorRef<String>);

  let behavior = Behaviors::receive(|context, msg: ScheduleTwice| {
    let _ = context.schedule_once(Duration::from_millis(100), &msg.0, String::from("hello"));
    let _ = context.schedule_once(Duration::from_millis(100), &msg.0, String::from("hello"));
    Behaviors::same()
  });

  let mut kit = BehaviorTestKit::new(behavior);
  let target = TestInbox::<String>::new();
  let other = TestInbox::<String>::new();
  kit.run(ScheduleTwice(target.actor_ref().clone()));

  let delay = Duration::from_millis(100);
  let expected = Effect::Scheduled(Scheduled::expected(delay, target.actor_ref(), String::from("hello")));
  let first = kit.retrieve_effect();
  assert_eq!(first, expected);
  assert_eq!(expected, first);
  assert_ne!(first, Effect::Scheduled(Scheduled::expected(delay, target.actor_ref(), String::from("bye"))));
  assert_ne!(first, Effect::Scheduled(Scheduled::expected(delay * 2, target.actor_ref(), String::from("hello"))));
  assert_ne!(first, Effect::Scheduled(Scheduled::expected(delay, other.actor_ref(), String::from("hello"))));
  assert_eq!(first, first.clone());
  kit.expect_effect(&expected);
}

// Two recorded `Effect::Scheduled` cannot compare their messages by value;
// the comparison says so rather than answering "not equal".
#[test]
#[should_panic(expected = "compare a recorded one with Scheduled::expected")]
fn effect_scheduled_refuses_to_compare_two_recorded_messages() {
  #[derive(Clone, Debug, PartialEq, Eq)]
  struct ScheduleTwice(ActorRef<String>);

  let behavior = Behaviors::receive(|context, msg: ScheduleTwice| {
    let _ = context.schedule_once(Duration::from_millis(100), &msg.0, String::from("hello"));
    let _ = context.schedule_once(Duration::from_millis(100), &msg.0, String::from("hello"));
    Behaviors::same()
  });

  let mut kit = BehaviorTestKit::new(behavior);
  let target = TestInbox::<String>::new();
  kit.run(ScheduleTwice(target.actor_ref().clone()));

  let first = kit.retrieve_effect();
  let second = kit.retrieve_effect();
  let _ = first == second;
}
