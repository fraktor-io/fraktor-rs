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

//! The typed actors of a kernel system, seen through the test kit (#1394):
//! the adapter delivers messages and signals as Pekko's `ActorAdapter` does,
//! and the probe's checks fail where Pekko's fail.

use std::{
  any::{type_name, Any},
  fmt,
  panic::{self, panic_any, AssertUnwindSafe},
  sync::{Arc, Mutex, Weak},
  time::Duration,
};

use fraktor_actor::adaptor::{ManualRuntimeSetup, StdRuntimeSetup, TokioRuntimeSetup};
use fraktor_actor_kernel::kernel::{
  actor::actor_ref::ActorRef as ClassicActorRef,
  actor::logging::{Error, LogEvent},
  actor::setup::ActorSystemSetup,
  actor::supervision::FailureDescriptions,
  event::EventClass,
  message::Message,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, ManualTime, TestError, TestKitSettings,
};

use tokio::runtime::Builder;

use std::any;
use std::mem;
use std::thread;
const SHORT: Duration = Duration::from_millis(50);

fn panic_message(action: impl FnOnce()) -> String {
  let payload = panic::catch_unwind(AssertUnwindSafe(action)).expect_err("the check passes");
  match (payload.downcast_ref::<String>(), payload.downcast_ref::<&str>()) {
    | (Some(text), _) => text.clone(),
    | (None, Some(text)) => (*text).to_owned(),
    | (None, None) => String::from("<non-text panic>"),
  }
}

fn echo(probe: ActorRef<String>) -> Behavior<String> {
  Behaviors::receive_message(move |message: String| {
    probe.tell(message);
    Behaviors::same()
  })
}

#[test]
fn a_spawned_behavior_receives_what_its_reference_is_sent() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(echo(probe.actor_ref().clone()));
  actor.tell(String::from("hello"));
  probe.expect_message(String::from("hello"));
}

#[test]
fn post_stop_goes_to_the_behavior_that_returned_stopped() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  let reply = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::receive_with_signal(
    |_, _: String| Behaviors::stopped(),
    move |_, signal| {
      if *signal == Signal::PostStop {
        reply.tell(String::from("post-stop"));
      }
      Behaviors::same()
    },
  ));
  actor.tell(String::from("stop"));
  probe.expect_message(String::from("post-stop"));
  probe.expect_terminated(&actor);
}

#[test]
fn a_deferred_behavior_that_never_started_is_not_sent_post_stop() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  let actor: ActorRef<String> = kit.spawn(Behaviors::setup(|_| Behaviors::stopped::<String>()));
  probe.expect_terminated(&actor);
  probe.expect_no_message();
}

#[test]
fn the_test_kit_names_and_stops_the_actors_it_spawns() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn_named(echo(probe.actor_ref().clone()), "echo");
  assert_eq!(actor.path().to_string_without_address(), "/user/echo");
  kit.stop(&actor);
  probe.expect_terminated(&actor);
}

#[test]
fn a_spawn_the_guardian_refuses_answers_with_a_stopped_actor() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  kit.spawn_named(Behaviors::ignore::<String>(), "taken");
  let refused = kit.spawn_named(Behaviors::ignore::<String>(), "taken");
  assert!(refused.path().name().starts_with('$'), "{refused:?}");
  probe.expect_terminated(&refused);
}

#[test]
fn expecting_another_message_fails() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  probe.actor_ref().tell(String::from("a"));
  let message = panic_message(|| {
    probe.expect_message(String::from("b"));
  });
  assert_eq!(message, "expected \"b\", found \"a\"");
}

#[test]
fn expecting_a_message_that_never_arrives_times_out() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  let message = panic_message(|| {
    probe.expect_message_within(SHORT, String::from("b"));
  });
  let max = TestKitSettings::new().dilated(SHORT);
  assert_eq!(message, format!("timeout ({max:?}) during expectMessage while waiting for \"b\""));
}

#[test]
fn expecting_no_message_fails_when_one_arrives() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  probe.actor_ref().tell(String::from("a"));
  let message = panic_message(|| probe.expect_no_message());
  assert_eq!(message, "Received unexpected message \"a\"");
}

#[test]
fn expecting_the_termination_of_a_running_actor_times_out() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn_named(Behaviors::ignore::<String>(), "running");
  let message = panic_message(|| probe.expect_terminated_within(&actor, SHORT));
  let max = TestKitSettings::new().dilated(SHORT);
  assert_eq!(
    message,
    format!(
      "timeout ({max:?}) during expectTerminated waiting for actor [fraktor://ActorTestKitTest/user/running] to stop"
    )
  );
}

#[test]
fn expecting_the_termination_of_one_actor_fails_when_another_stops() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  let first = kit.spawn_named(Behaviors::ignore::<String>(), "first");
  let second = kit.spawn_named(Behaviors::ignore::<String>(), "second");
  panic_message(|| probe.expect_terminated_within(&first, SHORT));
  kit.stop(&first);
  let message = panic_message(|| probe.expect_terminated(&second));
  assert_eq!(
    message,
    "expected [fraktor://ActorTestKitTest/user/second] to stop, but saw [fraktor://ActorTestKitTest/user/first] stop"
  );
}

#[test]
fn shutting_down_drops_the_behaviors_of_the_actors() {
  let held = Arc::new(());
  let weak: Weak<()> = Arc::downgrade(&held);
  {
    let mut kit = ActorTestKit::new("ActorTestKitTest");
    let probe = kit.create_test_probe::<String>();
    let actor = kit.spawn(Behaviors::receive_message(move |_: String| {
      let _held = &held;
      Behaviors::same()
    }));
    actor.tell(String::from("touch"));
    probe.expect_no_message();
    kit.shutdown_test_kit();
  }
  assert!(weak.upgrade().is_none(), "a behavior outlived its system");
}

#[test]
fn a_default_expectation_dilates_its_timeout_once() {
  let kit = ActorTestKit::with_settings("ActorTestKitTest", TestKitSettings::with_time_factor(0.03125));
  let probe = kit.create_test_probe::<String>();
  let message = panic_message(|| {
    probe.expect_message(String::from("b"));
  });
  assert_eq!(message, "timeout (93.75ms) during expectMessage while waiting for \"b\"");
}

#[test]
fn a_behavior_that_returns_a_deferred_stopped_behavior_stops_its_actor() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(Behaviors::receive_message(|_: String| {
    Behaviors::setup(|_: &mut dyn ActorContext<String>| Behaviors::stopped())
  }));
  actor.tell(String::from("stop"));
  probe.expect_terminated(&actor);
}

#[test]
fn a_restarted_actor_is_sent_pre_restart_instead_of_post_stop() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let probe = kit.create_test_probe::<String>();
  let on_message = probe.actor_ref().clone();
  let on_signal = probe.actor_ref().clone();
  let behavior = Behaviors::receive_with_signal(
    move |_, message: String| {
      assert!(message != "fail", "failing on purpose");
      on_message.tell(String::from("pong"));
      Behaviors::same()
    },
    move |_, signal| {
      match signal {
        | Signal::PreRestart => on_signal.tell(String::from("pre-restart")),
        | Signal::PostStop => on_signal.tell(String::from("post-stop")),
        | _ => {},
      }
      Behaviors::same()
    },
  );
  let actor = kit.spawn(Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::restart()));
  actor.tell(String::from("fail"));
  probe.expect_message(String::from("pre-restart"));
  actor.tell(String::from("ping"));
  probe.expect_message(String::from("pong"));
  probe.expect_no_message();
}

/// The message and the cause name of an `Error` the kit's system published.
#[derive(Debug, PartialEq, Eq)]
struct LoggedFailure {
  message: Option<String>,
  cause_name: Option<String>,
}

/// Spawns an actor on `kit` that panics with what `payload` returns when it
/// gets a message, sends it one, and returns the errors the system published.
fn failures_of<P: any::Any + Send + 'static>(
  kit: &ActorTestKit,
  payload: impl Fn() -> P + Send + Sync + 'static,
) -> Vec<LoggedFailure> {
  let logged = Arc::new(Mutex::new(Vec::new()));
  let record = Arc::clone(&logged);
  let system = kit.system().classic().downgrade();
  let listener = system.function_ref("failures", move |_: Option<&ClassicActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      record.lock().expect("lock logged").push(LoggedFailure {
        message: error.message().map(str::to_owned),
        cause_name: error.cause_name().map(str::to_owned),
      });
    }
  });
  assert!(kit.system().classic().event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
  let actor = kit.spawn(Behaviors::receive_message(move |(): ()| -> Behavior<()> { panic_any(payload()) }));
  actor.tell(());
  system.run_until_idle();
  let logged = mem::take(&mut *logged.lock().expect("lock logged"));
  logged
}

// Pekko logs a failure with the `getMessage` of the exception, and names its
// class (`actor/FaultHandling.scala:404-412`, `actor/dungeon/FaultHandling.scala:256`).
// Every test kit's system describes a `TestError` panic so (#1796).
#[test]
fn a_test_exception_failure_is_logged_with_its_message_and_type() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let failures = failures_of(&kit, || TestError::new("boom"));
  assert_eq!(
    failures,
    vec![LoggedFailure { message: Some(String::from("boom")), cause_name: Some(type_name::<TestError>().to_owned()) }]
  );
}

#[test]
fn a_text_failure_is_logged_as_before() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let from_str = failures_of(&kit, || "boom");
  let from_string = failures_of(&kit, || String::from("boom"));
  assert_eq!(from_str.len(), 1, "{from_str:?}");
  assert_eq!(from_str[0].message.as_deref(), Some("boom"));
  assert_eq!(from_string.len(), 1, "{from_string:?}");
  assert_eq!(from_string[0].message.as_deref(), Some("boom"));
}

#[derive(Debug)]
struct Overheated(u32);

impl fmt::Display for Overheated {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "overheated at {}", self.0)
  }
}

// `ActorTestKit(name, customConfig)`: the kit keeps the descriptions of the
// setup it is given, and adds `TestError` to them.
#[test]
fn a_kit_with_a_setup_keeps_its_descriptions_and_adds_test_exception() {
  let setup = ActorSystemSetup::empty().with_setup(FailureDescriptions::empty().with::<Overheated>());
  let kit = ActorTestKit::with_setup("ActorTestKitTest", setup);
  assert_eq!(
    failures_of(&kit, || Overheated(90)),
    vec![LoggedFailure {
      message: Some(String::from("overheated at 90")),
      cause_name: Some(type_name::<Overheated>().to_owned()),
    }]
  );
  assert_eq!(failures_of(&kit, || TestError::new("boom"))[0].message.as_deref(), Some("boom"));
}

// A type no setup lists keeps no text and carries the erased box type name, as before.
#[test]
fn an_unlisted_failure_keeps_no_text() {
  let kit = ActorTestKit::new("ActorTestKitTest");
  let failures = failures_of(&kit, || Overheated(90));
  assert_eq!(
    failures,
    vec![LoggedFailure { message: None, cause_name: Some(type_name::<Box<dyn Any + Send>>().to_owned()) }]
  );
}

/// Answers with the name of the thread it runs on.
fn thread_of(reply_to: ActorRef<String>) -> Behavior<()> {
  Behaviors::receive_message(move |()| {
    reply_to.tell(thread::current().name().unwrap_or_default().to_owned());
    Behaviors::same()
  })
}

/// Takes a kit through a spawn, an expectation, a named stop and the end, and returns the
/// thread that ran its actor.
fn use_kit<T: Send + 'static>(mut kit: ActorTestKit<T>) -> String {
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(thread_of(probe.actor_ref().clone()));
  actor.tell(());
  let thread = probe.receive_message();
  probe.expect_no_message_within(SHORT);
  kit.stop(&actor);
  probe.expect_terminated(&actor);
  kit.shutdown_test_kit();
  assert!(kit.system().when_terminated().is_completed());
  thread
}

#[test]
fn a_kit_runs_its_system_on_the_runtime_of_its_setup() {
  let own = thread::current().name().unwrap_or_default().to_owned();
  assert_eq!(use_kit(ActorTestKit::new("KitDefault")), own, "the kit drives its system by default");
  assert_eq!(use_kit(ActorTestKit::with_setup("KitManual", ManualRuntimeSetup::new())), own);
  let last = ActorSystemSetup::from(StdRuntimeSetup).and(ManualRuntimeSetup::new());
  assert_eq!(use_kit(ActorTestKit::with_setup("KitReplaced", last)), own);

  let thread = use_kit(ActorTestKit::with_setup("KitStd", StdRuntimeSetup));
  assert!(thread.starts_with("KitStd-pekko.actor.default-dispatcher-"), "the system runs itself: {thread}");
}

#[test]
fn a_kit_takes_a_system_that_runs_itself() {
  let system =
    ActorSystem::create_with_setup(Behaviors::ignore::<u8>(), "KitFromStd", StdRuntimeSetup).expect("a system");
  let thread = use_kit(ActorTestKit::from_system(system));
  assert!(thread.starts_with("KitFromStd-pekko.actor.default-dispatcher-"), "{thread}");
}

#[test]
fn the_other_kits_wait_for_a_system_that_runs_itself() {
  let kit = ActorTestKit::with_setup("KitTimeStd", ManualTime::config().and(StdRuntimeSetup));
  let probe = kit.create_test_probe::<&str>();
  let reply_to = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::setup(move |context: &mut dyn ActorContext<&str>| {
    let itself = context.self_ref();
    context.schedule_once(Duration::from_secs(60), &itself, "time");
    let reply_to = reply_to.clone();
    Behaviors::receive(move |context, message: &str| {
      context.log().info(message);
      reply_to.tell(message);
      Behaviors::same()
    })
  }));
  LoggingTestKit::info("message").expect(kit.system(), || actor.tell("message"));
  probe.expect_message("message");

  let time = ManualTime::from_system(kit.system());
  time.expect_no_message_for(Duration::from_secs(59), &probe);
  time.time_passes(Duration::from_secs(1));
  probe.expect_message("time");
}

#[test]
fn a_kit_waits_for_a_system_that_runs_on_tokio() {
  let threads = |workers| Builder::new_multi_thread().worker_threads(workers).enable_time().build();
  for runtime in [Builder::new_current_thread().enable_time().build(), threads(1), threads(4)] {
    let runtime = runtime.expect("a runtime");
    let setup = TokioRuntimeSetup::new(runtime.handle().clone());
    let mut kit = ActorTestKit::with_setup("KitTokio", setup);
    let probe = kit.create_test_probe();
    let reply_to = probe.actor_ref().clone();
    let actor = kit.spawn(Behaviors::receive_message(move |()| {
      reply_to.tell((thread::current().id(), TokioRuntimeSetup::try_current().is_ok()));
      Behaviors::same()
    }));
    actor.tell(());
    let (thread, in_runtime) = probe.receive_message();
    assert!(thread != thread::current().id() && in_runtime, "a thread of the runtime runs the actor");
    kit.stop(&actor);
    kit.shutdown_test_kit();
    assert!(kit.system().when_terminated().is_completed());
  }
}
