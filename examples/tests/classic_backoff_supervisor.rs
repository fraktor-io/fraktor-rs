// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Verifies all four `BackoffSupervisor` configurations in `classic_backoff_supervisor`.

use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::Directive;
use fraktor_actor_kernel::kernel::actor::supervision::FailureKind;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::backoff::BackoffSupervisor;
use fraktor_actor_kernel::kernel::pattern::backoff::CurrentChild;
use fraktor_actor_kernel::kernel::pattern::backoff::RestartCount;
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_examples::classic_backoff_supervisor::{
  backoff_custom_fail_props, backoff_custom_stop_props, backoff_fail_props, backoff_stop_props, MyException,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const TICK_STEP: Duration = Duration::from_millis(10);
const BEFORE_MIN_BACKOFF: Duration = Duration::from_millis(2_900);
const REMAINDER_PAST_FIRST_JITTER: Duration = Duration::from_millis(800);
const PAST_FIRST_JITTER: Duration = Duration::from_millis(3_700);
const BEFORE_AUTO_RESET: Duration = Duration::from_secs(9);
const PAST_AUTO_RESET_REMAINDER: Duration = Duration::from_millis(1_500);
const PAST_AUTO_RESET: Duration = Duration::from_millis(10_100);

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new() -> Self {
    Self { nanos: AtomicU64::new(0) }
  }

  fn advance(&self, delta: Duration) {
    self.nanos.fetch_add(delta.as_nanos() as u64, Ordering::AcqRel);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

struct BackoffWorld {
  system: ActorSystem,
  clock: Arc<ManualClock>,
}

impl BackoffWorld {
  fn new(name: &str) -> Self {
    let clock = Arc::new(ManualClock::new());
    let setup = ActorSystemSetup::empty()
      .with_setup(SchedulerSettings::new(TICK_STEP).with_ticks_per_wheel(64))
      .with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>))
      .and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    Self { system, clock }
  }

  fn spawn(&mut self, props: Props, name: &str) -> ActorRef {
    let actor = self.system.actor_of_named(props, name).expect("actor starts");
    self.system.run_until_idle();
    actor
  }

  fn drive_for(&mut self, total: Duration) {
    let mut remaining = total;
    self.system.run_until_idle();
    while !remaining.is_zero() {
      let delta = remaining.min(TICK_STEP);
      self.clock.advance(delta);
      remaining -= delta;
      for _ in 0..1_000 {
        if !matches!(self.system.advance_scheduler_tick(), TickOutcome::Advanced) {
          break;
        }
      }
      self.system.run_until_idle();
    }
  }

  fn drive_until(&mut self, max_steps: usize, condition: impl Fn(&mut Self) -> bool) -> bool {
    for _ in 0..max_steps {
      if condition(self) {
        return true;
      }
      self.drive_for(TICK_STEP);
    }
    condition(self)
  }

  fn current_child(&mut self, supervisor: &ActorRef) -> Option<ActorRef> {
    let future = supervisor.ask(BackoffSupervisor::get_current_child());
    self.system.run_until_idle();
    let reply = future.try_await_result(Duration::ZERO).expect("GetCurrentChild replies");
    reply.downcast_ref::<CurrentChild>().expect("reply is CurrentChild").actor_ref().cloned()
  }

  fn restart_count(&mut self, supervisor: &ActorRef) -> u32 {
    let future = supervisor.ask(BackoffSupervisor::get_restart_count());
    self.system.run_until_idle();
    let reply = future.try_await_result(Duration::ZERO).expect("GetRestartCount replies");
    reply.downcast_ref::<RestartCount>().expect("reply is RestartCount").count()
  }

  fn echo(&mut self, supervisor: &ActorRef, text: &'static str) -> &'static str {
    let future = supervisor.ask(text);
    self.system.run_until_idle();
    let reply = future.try_await_result(Duration::ZERO).expect("echo replies");
    reply.downcast_ref::<&'static str>().copied().expect("reply is &'static str")
  }

  fn terminate(mut self) {
    let terminated = self.system.terminate();
    self.system.run_until_idle();
    let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    terminated.await_result(timeout);
  }
}

struct GetSupervisor;

struct EscalationObserver {
  supervisor_props: Props,
  supervisor: Option<ActorRef>,
  escalated: Arc<Mutex<Vec<FailureKind>>>,
}

impl Actor for EscalationObserver {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let supervisor = ctx
      .actor_of(self.supervisor_props.clone(), "supervisor")
      .map_err(|err| ActorError::message(format!("supervisor creation failed: {err:?}")))?;
    self.supervisor = Some(supervisor);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let escalated = Arc::clone(&self.escalated);
    SupervisorStrategy::one_for_one(1).with_decider(move |_, cause| {
      if let Ok(mut recorded) = escalated.lock() {
        recorded.push(cause.kind());
      }
      Directive::Stop
    })
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<GetSupervisor>() {
      if let Some(supervisor) = self.supervisor.clone() {
        let sender = ctx.sender();
        ctx.tell(&sender, supervisor);
      }
    }
    Ok(())
  }
}

fn spawn_under_observer(
  world: &mut BackoffWorld,
  name: &str,
  supervisor_props: Props,
) -> (ActorRef, Arc<Mutex<Vec<FailureKind>>>) {
  let escalated: Arc<Mutex<Vec<FailureKind>>> = Arc::default();
  let observer_escalated = Arc::clone(&escalated);
  let observer = world.spawn(
    Props::new(move || EscalationObserver {
      supervisor_props: supervisor_props.clone(),
      supervisor: None,
      escalated: Arc::clone(&observer_escalated),
    }),
    name,
  );
  let future = observer.ask(GetSupervisor);
  world.system.run_until_idle();
  let reply = future.try_await_result(Duration::ZERO).expect("observer returns supervisor");
  let supervisor = reply.downcast_ref::<ActorRef>().expect("reply is ActorRef").clone();
  (supervisor, escalated)
}

#[test]
fn on_stop_forwards_and_recreates_stopped_child_after_backoff() {
  let mut world = BackoffWorld::new("backoff-stop-test");
  let supervisor = world.spawn(backoff_stop_props().expect("valid backoff options"), "echoSupervisorStop");

  assert_eq!(world.echo(&supervisor, "hello"), "hello");
  let initial = world.current_child(&supervisor).expect("initial child exists");

  initial.tell(PoisonPill, world.system.dead_letters());
  assert!(
    world.drive_until(50, |w| w.current_child(&supervisor).is_none()),
    "stopped child clears CurrentChild without relying on wall-clock deadlines"
  );

  world.drive_for(BEFORE_MIN_BACKOFF);
  assert!(world.current_child(&supervisor).is_none(), "child must not restart before 3s min backoff");

  world.drive_for(REMAINDER_PAST_FIRST_JITTER);
  let restarted = world.current_child(&supervisor).expect("new child must start by 3.6s");
  assert_ne!(restarted, initial, "restarted child must be a new actor incarnation");
  assert_eq!(world.echo(&supervisor, "after stop"), "after stop");

  world.terminate();
}

#[test]
fn on_failure_recreates_failed_child_after_backoff() {
  let mut world = BackoffWorld::new("backoff-fail-test");
  let supervisor = world.spawn(backoff_fail_props().expect("valid backoff options"), "echoSupervisorFail");
  let initial = world.current_child(&supervisor).expect("initial child exists");

  supervisor.tell(MyException, world.system.dead_letters());
  assert!(
    world.drive_until(50, |w| w.current_child(&supervisor).is_none()),
    "failed child clears CurrentChild while waiting for backoff"
  );

  world.drive_for(BEFORE_MIN_BACKOFF);
  assert!(world.current_child(&supervisor).is_none(), "child must not restart before 3s min backoff");

  world.drive_for(REMAINDER_PAST_FIRST_JITTER);
  let restarted = world.current_child(&supervisor).expect("new child must start by 3.6s");
  assert_ne!(restarted, initial, "restarted child must be a new actor incarnation");
  assert_eq!(world.echo(&supervisor, "after failure"), "after failure");

  world.terminate();
}

#[test]
fn custom_stop_holds_restart_count_until_manual_reset() {
  let mut world = BackoffWorld::new("backoff-custom-stop-test");
  let supervisor = world.spawn(backoff_custom_stop_props().expect("valid backoff options"), "echoSupervisorCustomStop");

  supervisor.tell(MyException, world.system.dead_letters());
  world.drive_for(PAST_FIRST_JITTER);
  assert!(world.current_child(&supervisor).is_some(), "stopping strategy triggers on_stop recreation");
  assert_eq!(world.restart_count(&supervisor), 1);

  world.drive_for(PAST_AUTO_RESET);
  assert_eq!(world.restart_count(&supervisor), 1, "manual reset must not clear restart count automatically");

  supervisor.tell(BackoffSupervisor::reset(), world.system.dead_letters());
  world.system.run_until_idle();
  assert_eq!(world.restart_count(&supervisor), 0, "Reset must clear restart count");

  world.terminate();
}

#[test]
fn custom_fail_auto_resets_after_ten_seconds() {
  let mut world = BackoffWorld::new("backoff-custom-fail-reset-test");
  let supervisor = world.spawn(backoff_custom_fail_props().expect("valid backoff options"), "echoSupervisorCustomFail");

  supervisor.tell(MyException, world.system.dead_letters());
  world.drive_for(PAST_FIRST_JITTER);
  assert!(world.current_child(&supervisor).is_some(), "MyException triggers delayed restart");
  assert_eq!(world.restart_count(&supervisor), 1);

  world.drive_for(BEFORE_AUTO_RESET);
  assert_eq!(world.restart_count(&supervisor), 1, "restart count stays 1 before 10s auto-reset elapses");

  world.drive_for(PAST_AUTO_RESET_REMAINDER);
  assert_eq!(world.restart_count(&supervisor), 0, "restart count resets to 0 after 10s auto-reset");

  world.terminate();
}

#[test]
fn custom_fail_escalates_kill_while_default_fail_stops_without_escalating() {
  let mut world = BackoffWorld::new("backoff-escalation-test");

  let (custom_supervisor, custom_escalated) =
    spawn_under_observer(&mut world, "custom-observer", backoff_custom_fail_props().expect("valid backoff options"));
  let custom_child = world.current_child(&custom_supervisor).expect("custom-fail child exists");
  custom_child.tell(Kill, world.system.dead_letters());
  assert!(
    world.drive_until(50, |_| !custom_escalated.lock().unwrap().is_empty()),
    "Kill must escalate to the parent under #backoff-custom-fail"
  );
  assert_eq!(*custom_escalated.lock().unwrap(), vec![FailureKind::Killed]);

  let (default_supervisor, default_escalated) =
    spawn_under_observer(&mut world, "default-observer", backoff_fail_props().expect("valid backoff options"));
  let default_child = world.current_child(&default_supervisor).expect("default-fail child exists");
  default_child.tell(Kill, world.system.dead_letters());
  assert!(
    world.drive_until(50, |w| w.system.is_actor_terminated(&default_supervisor)),
    "default #backoff-fail stops without escalating Kill"
  );
  assert!(default_escalated.lock().unwrap().is_empty(), "default #backoff-fail must not escalate Kill to the parent");

  world.terminate();
}
