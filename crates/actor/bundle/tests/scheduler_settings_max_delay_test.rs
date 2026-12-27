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

use core::time::Duration;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FSM_TIMER_MAX_DELAY;
use fraktor_actor_kernel::kernel::actor::logging::{Error as LogError, LogEvent};
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::{Clock, WakeSignal};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SYSTEM_NAME: &str = "SchedulerSettingsMaxDelayTest";
const TICK_20MS: Duration = Duration::from_millis(20);
const MAX_20MS: Duration = Duration::from_millis(42_949_672_940);
const OVER_20MS: Duration = Duration::from_nanos(42_949_672_940_000_001);
const EXPECTED_OVER_20MS: &str =
  "Task scheduled with [42949672] seconds delay, which is too far in future, maximum delay is [42949671] seconds";

#[cfg(not(windows))]
const TICK_1MS: Duration = Duration::from_millis(1);
#[cfg(not(windows))]
const MAX_1MS: Duration = Duration::from_millis(2_147_483_647);
#[cfg(not(windows))]
const OVER_1MS: Duration = Duration::from_nanos(2_147_483_647_000_001);
#[cfg(not(windows))]
const EXPECTED_OVER_1MS: &str =
  "Task scheduled with [2147483] seconds delay, which is too far in future, maximum delay is [2147482] seconds";

struct NoCatcherBoundary(ChannelBoundary);

impl ShardBoundary for NoCatcherBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }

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

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.0.wake_signal()
  }

  fn close(&self) {
    self.0.close();
  }
}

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

fn panic_text(call: impl FnOnce()) -> String {
  let payload = catch_unwind(AssertUnwindSafe(call)).expect_err("expected panic");
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  payload.downcast_ref::<&str>().map(|text| (*text).to_string()).expect("panic carries text")
}

type Log = Arc<Mutex<Vec<String>>>;

struct World {
  system: ActorSystem,
  clock: ManualClock,
  log: Log,
  errors: Log,
  tester: ActorRef,
}

impl World {
  fn new(tick: Duration, catcher: bool) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(tick));
    let clock = ManualClock::new();
    let setup = setup.with_setup(ClockSetup::new(Arc::new(clock.clone())));
    let mut system = if catcher {
      ActorSystem::with_setup_and_failure_catcher(
        SYSTEM_NAME,
        Arc::new(ChannelBoundary::new()),
        setup,
        Arc::new(UnwindCatcher),
      )
    } else {
      ActorSystem::with_setup(SYSTEM_NAME, Arc::new(NoCatcherBoundary(ChannelBoundary::new())), setup)
    };
    let errors: Log = Arc::new(Mutex::new(Vec::new()));
    let captured = errors.clone();
    let listener = system.function_ref("error-listener", move |_: Option<&ActorRef>, message: Message| {
      if let Some(error) = message.downcast_ref::<LogError>() {
        captured.lock().unwrap().push(error.message().expect("the event carries a message").to_string());
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<LogError>());
    let log: Log = Arc::new(Mutex::new(Vec::new()));
    let replies = log.clone();
    let tester = system.function_ref("tester", move |_: Option<&ActorRef>, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        replies.lock().unwrap().push(format!("reply:{text}"));
      }
    });
    Self { system, clock, log, errors, tester }
  }

  fn spawn(&mut self, props: Props) -> ActorRef {
    let path = ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("root path").with_child("user");
    let parent = self.system.resolve_actor_ref(&path);
    let actor = self
      .system
      .downgrade()
      .try_spawn_child(&parent, props, None, SupervisorStrategy::default_strategy())
      .expect("spawn child");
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

  fn log(&self) -> Vec<String> {
    self.log.lock().unwrap().clone()
  }

  fn errors(&self) -> Vec<String> {
    self.errors.lock().unwrap().clone()
  }
}

fn tick_fsm(context: &mut ActorContext<'_>, log: Log, exact: Duration, over: Duration) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, ());
  let hlog = log.clone();
  fsm.when(1, move |_ctx: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &()| {
    let text = event.downcast_ref::<&'static str>().copied().unwrap_or("");
    match text {
      | "named-exact" => view.start_single_timer("t", Message::new("fired"), exact)?,
      | "named-over" => view.start_single_timer("t", Message::new("fired"), over)?,
      | "delay-over" => view.start_timer_with_fixed_delay("t", Message::new("fired"), over)?,
      | "rate-over" => view.start_timer_at_fixed_rate("t", Message::new("fired"), over)?,
      | "state-exact" => return Ok(Some(FsmState::goto(2).for_max(FsmTimeout::After(exact)))),
      | "state-over" => return Ok(Some(FsmState::goto(2).for_max(FsmTimeout::After(over)))),
      | "fired" => hlog.lock().unwrap().push("named-fired".to_string()),
      | _ => {},
    }
    Ok(Some(FsmState::stay()))
  });
  let s2 = log;
  fsm.when(2, move |_ctx: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
    if event.is::<StateTimeout>() {
      s2.lock().unwrap().push("state-fired".to_string());
    }
    Ok(Some(FsmState::stay()))
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

struct ReceiveTimeoutActor {
  log: Log,
  exact: Duration,
  over: Duration,
}

impl Actor for ReceiveTimeoutActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      self.log.lock().unwrap().push("receive-timeout".to_string());
      return Ok(());
    }
    match message.downcast_ref::<&'static str>().copied() {
      | Some("exact") => context.set_receive_timeout(ReceiveTimeoutSetting::Finite(self.exact)),
      | Some("over") => context.set_receive_timeout(ReceiveTimeoutSetting::Finite(self.over)),
      | Some("ping") => context.sender().tell("pong", context.self_ref()),
      | _ => {},
    };
    Ok(())
  }
}

#[test]
fn scheduler_settings_defaults_and_setup_roundtrip() {
  assert_eq!(SchedulerSettings::DEFAULT_TICK_DURATION, Duration::from_millis(10));
  let defaults = SchedulerSettings::defaults();
  assert_eq!(defaults.tick_duration(), Duration::from_millis(10));
  assert_eq!(defaults.max_delay(), FSM_TIMER_MAX_DELAY);

  let custom = SchedulerSettings::new(TICK_20MS);
  assert_eq!(custom.tick_duration(), TICK_20MS);
  assert_eq!(custom.max_delay(), MAX_20MS);

  let setup = ActorSystemSetup::empty().with_setup(custom);
  assert_eq!(setup.get::<SchedulerSettings>(), Some(&custom));
}

/// Creates a system whose scheduler ticks every `tick`, as Pekko's
/// `ActorSystem` creates its `LightArrayRevolverScheduler` from
/// `pekko.scheduler.tick-duration`.
fn system_with_tick(settings: SchedulerSettings) -> ActorSystem {
  ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty().with_setup(settings))
}

#[cfg(not(windows))]
#[test]
fn scheduler_accepts_1ms_and_rejects_below_1ms_on_non_windows() {
  let settings = SchedulerSettings::new(TICK_1MS);
  assert_eq!(settings.tick_duration(), TICK_1MS);
  assert_eq!(settings.max_delay(), MAX_1MS);
  assert!((system_with_tick(settings).scheduler().max_frequency() - 1_000.0).abs() < 1e-9);

  let expected = "requirement failed: minimum supported pekko.scheduler.tick-duration is 1ms";
  for tick in [Duration::from_micros(999), Duration::ZERO] {
    assert_eq!(
      panic_text(|| {
        let _ = system_with_tick(SchedulerSettings::new(tick));
      }),
      expected
    );
  }
}

#[cfg(windows)]
#[test]
fn scheduler_rejects_below_10ms_on_windows() {
  let expected = "requirement failed: minimum supported pekko.scheduler.tick-duration on Windows is 10ms";
  for tick in [Duration::from_millis(9), Duration::ZERO] {
    assert_eq!(
      panic_text(|| {
        let _ = system_with_tick(SchedulerSettings::new(tick));
      }),
      expected
    );
  }
}

/// SchedulerSpec.scala:870 (`LightArrayRevolverSchedulerAdjustConfigSpec`):
/// with `error-on-tick-duration-verification-failed = off`, a 1 ns tick is
/// raised to 10 ms on Windows and to 1 ms elsewhere.
#[test]
fn scheduler_adjusts_a_too_short_tick_when_verification_failure_is_not_an_error() {
  let settings = SchedulerSettings::new(Duration::from_nanos(1)).with_error_on_tick_duration_verification_failed(false);
  assert!(!settings.error_on_tick_duration_verification_failed());
  let expected_frequency = if cfg!(windows) { 100.0 } else { 1_000.0 };

  let system = system_with_tick(settings);

  assert!((system.scheduler().max_frequency() - expected_frequency).abs() < 1e-9);
}

#[test]
fn verification_failure_is_an_error_by_default() {
  assert!(SchedulerSettings::defaults().error_on_tick_duration_verification_failed());
  assert!(SchedulerSettings::new(TICK_20MS).error_on_tick_duration_verification_failed());
}

#[test]
fn custom_20ms_tick_extends_fsm_and_receive_timeout_limits() {
  let mut world = World::new(TICK_20MS, true);
  let log = world.log.clone();
  let fsm = world.spawn(Props::with_context(move |context| tick_fsm(context, log.clone(), MAX_20MS, OVER_20MS)));

  world.send(&fsm, "named-exact");
  world.advance(MAX_20MS - TICK_20MS);
  assert!(world.log().is_empty());
  world.advance(TICK_20MS);
  assert_eq!(world.log(), ["named-fired"]);

  world.send(&fsm, "state-exact");
  world.advance(MAX_20MS);
  assert_eq!(world.log(), ["named-fired", "state-fired"]);

  let rlog = world.log.clone();
  let receiver =
    world.spawn(Props::new(move || ReceiveTimeoutActor { log: rlog.clone(), exact: MAX_20MS, over: OVER_20MS }));
  world.send(&receiver, "exact");
  world.advance(MAX_20MS);
  assert_eq!(world.log(), ["named-fired", "state-fired", "receive-timeout"]);

  world.send(&receiver, "over");
  assert!(world.errors().iter().any(|msg| msg == EXPECTED_OVER_20MS), "got {:?}", world.errors());
  world.send(&receiver, "ping");
  assert!(world.log().contains(&"reply:pong".to_string()));
}

#[test]
fn custom_20ms_tick_rejects_over_limit_with_prefix_free_pekko_text() {
  // The system has no catcher, so a panic would leave `send`.
  for event in ["named-over", "delay-over", "rate-over", "state-over"] {
    let mut world = World::new(TICK_20MS, false);
    let log = world.log.clone();
    let fsm = world.spawn(Props::with_context(move |context| tick_fsm(context, log.clone(), MAX_20MS, OVER_20MS)));
    world.send(&fsm, event);
    assert_eq!(world.errors(), [EXPECTED_OVER_20MS], "{event}");
  }
}

/// Starts the timers of the kernel's `TimerScheduler` with a delay the scheduler refuses.
struct RefusedTimerActor {
  log: Log,
  starts: Arc<AtomicU64>,
}

impl Actor for RefusedTimerActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.starts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let timers = context.timers();
    let started = match message.downcast_ref::<&'static str>().copied() {
      | Some("single") => timers.start_single_timer("t", Message::new("fired"), OVER_20MS),
      | Some("delay") => timers.start_timer_with_fixed_delay("t", Message::new("fired"), OVER_20MS),
      | Some("rate") => timers.start_timer_at_fixed_rate("t", Message::new("fired"), OVER_20MS),
      | Some("escalate") => return Ok(timers.start_single_timer("t", Message::new("fired"), OVER_20MS)?),
      | _ => return Ok(()),
    };
    let refusal = started.expect_err("the scheduler refuses the timer");
    assert_eq!(refusal, ScheduleError::DelayTooLong(EXPECTED_OVER_20MS.to_string()));
    let active = timers.is_timer_active("t");
    self.log.lock().unwrap().push(format!("refused, active: {active}"));
    Ok(())
  }
}

/// `TimerSchedulerImpl.scala:98-108`: a refusal leaves `startTimer` before the timer is added. The
/// host has no catcher, so a panic of the kernel would end this test.
#[test]
fn a_refused_actor_timer_is_an_error_on_a_host_without_a_catcher() {
  let mut world = World::new(TICK_20MS, false);
  let log = world.log.clone();
  let starts = Arc::new(AtomicU64::new(0));
  let counted = starts.clone();
  let actor = world.spawn(Props::new(move || RefusedTimerActor { log: log.clone(), starts: counted.clone() }));

  for start in ["single", "delay", "rate"] {
    world.send(&actor, start);
  }
  assert_eq!(world.log(), ["refused, active: false"; 3]);
  assert_eq!(starts.load(Ordering::SeqCst), 1);
  assert!(world.errors().is_empty(), "got {:?}", world.errors());

  // An actor that passes the refusal on is restarted by its supervisor.
  world.send(&actor, "escalate");
  assert_eq!(starts.load(Ordering::SeqCst), 2);
  assert_eq!(world.errors(), [EXPECTED_OVER_20MS]);
}

#[cfg(not(windows))]
#[test]
fn custom_1ms_tick_tightens_fsm_and_receive_timeout_limits() {
  let mut world = World::new(TICK_1MS, true);
  let log = world.log.clone();
  let fsm = world.spawn(Props::with_context(move |context| tick_fsm(context, log.clone(), MAX_1MS, OVER_1MS)));

  world.send(&fsm, "named-exact");
  world.advance(MAX_1MS);
  assert_eq!(world.log(), ["named-fired"]);

  let rlog = world.log.clone();
  let receiver =
    world.spawn(Props::new(move || ReceiveTimeoutActor { log: rlog.clone(), exact: MAX_1MS, over: OVER_1MS }));
  world.send(&receiver, "exact");
  world.advance(MAX_1MS);
  assert_eq!(world.log(), ["named-fired", "receive-timeout"]);

  world.send(&receiver, "over");
  assert!(world.errors().iter().any(|msg| msg == EXPECTED_OVER_1MS), "got {:?}", world.errors());
  world.send(&receiver, "ping");
  assert!(world.log().contains(&"reply:pong".to_string()));
}

#[cfg(not(windows))]
#[test]
fn custom_1ms_tick_rejects_over_limit_with_prefix_free_pekko_text() {
  // The system has no catcher, so a panic would leave `send`.
  for event in ["named-over", "delay-over", "rate-over", "state-over"] {
    let mut world = World::new(TICK_1MS, false);
    let log = world.log.clone();
    let fsm = world.spawn(Props::with_context(move |context| tick_fsm(context, log.clone(), MAX_1MS, OVER_1MS)));
    world.send(&fsm, event);
    assert_eq!(world.errors(), [EXPECTED_OVER_1MS], "{event}");
  }
}
