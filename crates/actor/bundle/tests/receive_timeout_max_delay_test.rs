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

use core::any::type_name;
use core::time::Duration;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::fsm::FSM_TIMER_MAX_DELAY;
use fraktor_actor_kernel::kernel::actor::logging::{Error as LogError, LogEvent};
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::{supervision::FailureCatcher, Clock};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SYSTEM_NAME: &str = "ReceiveTimeoutMaxDelayTest";
const OVER: Duration = FSM_TIMER_MAX_DELAY.checked_add(Duration::from_nanos(1)).unwrap();
const EXPECTED_OVER_MSG: &str =
  "Task scheduled with [21474836] seconds delay, which is too far in future, maximum delay is [21474835] seconds";

#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64)))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(u64::try_from(by.as_nanos()).expect("clock stays in u64 nanos"), Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

type ErrorLog = Arc<Mutex<Vec<(Option<String>, String)>>>;
type Events = Arc<Mutex<Vec<String>>>;

struct World {
  system: ActorSystem,
  clock: ManualClock,
  errors: ErrorLog,
  events: Events,
  tester: ActorRef,
}

struct CatcherlessBoundary(ChannelBoundary);

impl ShardBoundary for CatcherlessBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    None
  }
}

impl World {
  fn new(catcher: bool) -> Self {
    let clock = ManualClock::new();
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(clock.clone())));
    let mut system = if catcher {
      ActorSystem::with_setup_and_failure_catcher(
        SYSTEM_NAME,
        Arc::new(ChannelBoundary::new()),
        setup,
        Arc::new(UnwindCatcher),
      )
    } else {
      ActorSystem::with_setup(SYSTEM_NAME, Arc::new(CatcherlessBoundary(ChannelBoundary::new())), setup)
    };
    let errors: ErrorLog = Arc::new(Mutex::new(Vec::new()));
    let captured = errors.clone();
    let listener = system.function_ref("error-listener", move |_: Option<&ActorRef>, message: Message| {
      if let Some(error) = message.downcast_ref::<LogError>() {
        captured.lock().unwrap().push((
          error.cause_name().map(str::to_string),
          error.message().expect("the event carries a message").to_string(),
        ));
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<LogError>());
    let events: Events = Arc::new(Mutex::new(Vec::new()));
    let replies = events.clone();
    let tester = system.function_ref("tester", move |_: Option<&ActorRef>, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        replies.lock().unwrap().push(format!("reply:{text}"));
      }
    });
    Self { system, clock, errors, events, tester }
  }

  fn spawn_without_running(&mut self, props: Props) -> ActorRef {
    let path = ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("root path").with_child("user");
    let parent = self.system.resolve_actor_ref(&path);
    self
      .system
      .downgrade()
      .try_spawn_child(&parent, props, None, SupervisorStrategy::default_strategy())
      .expect("spawn child")
  }

  fn spawn(&mut self, props: Props) -> ActorRef {
    let actor = self.spawn_without_running(props);
    self.system.run_until_idle();
    actor
  }

  fn send(&mut self, actor: &ActorRef, msg: &'static str) {
    actor.tell(msg, self.tester.clone());
    self.system.run_until_idle();
  }

  fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.system.run_until_idle();
  }

  fn panic_text(&mut self, action: impl FnOnce(&mut ActorSystem)) -> String {
    let payload = catch_unwind(AssertUnwindSafe(|| action(&mut self.system))).expect_err("expected panic");
    if let Some(text) = payload.downcast_ref::<String>() {
      return text.clone();
    }
    payload.downcast_ref::<&str>().map(|text| (*text).to_string()).expect("panic carries text")
  }

  fn errors(&self) -> Vec<(Option<String>, String)> {
    self.errors.lock().unwrap().clone()
  }

  fn events(&self) -> Vec<String> {
    self.events.lock().unwrap().clone()
  }
}

struct PingActor;

impl Actor for PingActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      context.sender().tell("pong", context.self_ref());
    };
    Ok(())
  }
}

struct PreStartOverActor;

impl Actor for PreStartOverActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(OVER));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct PostRestartOverActor;

impl Actor for PostRestartOverActor {
  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(OVER));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message.downcast_ref::<&'static str>() != Some(&"crash"), "trigger restart");
    Ok(())
  }
}

struct ReceiveActor {
  events: Events,
}

impl Actor for ReceiveActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(timeout) = message.downcast_ref::<ReceiveTimeout>() {
      self.events.lock().unwrap().push(format!("timeout:{}", timeout.timeout().as_millis()));
      return Ok(());
    }
    match message.downcast_ref::<&'static str>().copied() {
      | Some("exact") => context.set_receive_timeout(ReceiveTimeoutSetting::Finite(FSM_TIMER_MAX_DELAY)),
      | Some("short") => context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_millis(100))),
      | Some("over") => context.set_receive_timeout(ReceiveTimeoutSetting::Finite(OVER)),
      | Some("over-then-off") => {
        context.set_receive_timeout(ReceiveTimeoutSetting::Finite(OVER));
        context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      },
      | Some("ping") => context.sender().tell("pong", context.self_ref()),
      | _ => {},
    };
    Ok(())
  }
}

#[test]
fn receive_timeout_at_exact_max_delay_fires() {
  let mut world = World::new(true);
  let events = world.events.clone();
  let actor = world.spawn(Props::new(move || ReceiveActor { events: events.clone() }));

  world.send(&actor, "exact");
  world.advance(FSM_TIMER_MAX_DELAY - Duration::from_millis(10));
  assert!(world.events().is_empty());

  world.advance(Duration::from_millis(10));
  assert_eq!(world.events(), [format!("timeout:{}", FSM_TIMER_MAX_DELAY.as_millis())]);
  assert!(world.errors().is_empty());
}

#[test]
fn receive_timeout_over_limit_in_pre_start_fails_with_actor_initialization_exception() {
  let mut world = World::new(true);
  let actor = world.spawn(Props::new(|| PreStartOverActor));

  assert!(world.system.is_actor_terminated(&actor));
  let errors = world.errors();
  assert!(
    errors
      .iter()
      .any(|(cause, message)| cause.as_deref() == Some("ActorInitializationException") && message == EXPECTED_OVER_MSG),
    "expected ActorInitializationError with checkMaxDelay message, got {errors:?}"
  );

  let healthy = world.spawn(Props::new(|| PingActor));
  world.send(&healthy, "ping");
  assert_eq!(world.events(), ["reply:pong"]);
}

#[test]
fn receive_timeout_over_limit_in_pre_start_without_catcher_panics() {
  let mut world = World::new(false);
  let _actor = world.spawn_without_running(Props::new(|| PreStartOverActor));

  let text = world.panic_text(|system| system.run_until_idle());
  assert_eq!(text, EXPECTED_OVER_MSG);
}

#[test]
fn receive_timeout_over_limit_in_post_restart_fails_with_post_restart_exception() {
  let mut world = World::new(true);
  let actor = world.spawn(Props::new(|| PostRestartOverActor));
  assert!(!world.system.is_actor_terminated(&actor));

  world.send(&actor, "crash");
  assert!(world.system.is_actor_terminated(&actor));
  let errors = world.errors();
  assert!(
    errors
      .iter()
      .any(|(cause, message)| cause.as_deref() == Some("PostRestartException") && message == EXPECTED_OVER_MSG),
    "expected PostRestartException with checkMaxDelay message, got {errors:?}"
  );

  let healthy = world.spawn(Props::new(|| PingActor));
  world.send(&healthy, "ping");
  assert_eq!(world.events(), ["reply:pong"]);
}

#[test]
fn receive_timeout_over_limit_in_receive_publishes_error_and_keeps_actor_and_system_alive() {
  let mut world = World::new(true);
  let events = world.events.clone();
  let actor = world.spawn(Props::new(move || ReceiveActor { events: events.clone() }));

  world.send(&actor, "short");
  world.send(&actor, "over");

  let errors = world.errors();
  assert!(
    errors
      .iter()
      .any(|(cause, message)| cause.as_deref() == Some(type_name::<ScheduleError>()) && message == EXPECTED_OVER_MSG),
    "expected EventStream Error with checkMaxDelay message, got {errors:?}"
  );

  world.advance(Duration::from_millis(100));
  assert!(world.events().is_empty(), "old receive timeout must be cancelled: {:?}", world.events());
  assert!(!world.system.is_actor_terminated(&actor));

  world.send(&actor, "ping");
  assert_eq!(world.events(), ["reply:pong"]);
}

#[test]
fn receive_timeout_over_limit_in_receive_without_catcher_panics() {
  let mut world = World::new(false);
  let events = world.events.clone();
  let actor = world.spawn(Props::new(move || ReceiveActor { events: events.clone() }));

  actor.tell("over", world.tester.clone());
  let text = world.panic_text(|system| system.run_until_idle());
  assert_eq!(text, EXPECTED_OVER_MSG);
}

#[test]
fn receive_timeout_over_limit_cancelled_in_same_turn_does_not_fail() {
  let mut world = World::new(true);
  let events = world.events.clone();
  let actor = world.spawn(Props::new(move || ReceiveActor { events: events.clone() }));

  world.send(&actor, "over-then-off");
  assert!(world.errors().is_empty());
  assert!(!world.system.is_actor_terminated(&actor));

  world.send(&actor, "ping");
  assert_eq!(world.events(), ["reply:pong"]);
}
