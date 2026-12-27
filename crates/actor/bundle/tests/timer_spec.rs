// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/TimerSpec.scala
//
// Covers all 22 cases: the general `Timers` cases of `TimerSpec` (9),
// the same nine run against `FsmTarget` by `FsmTimerSpec` (9),
// `TimersAndSupervisionSpec` (1), and `TimersAndStashSpec` (3), plus
// auxiliary regression tests. The case-by-case map is
// docs/goals/issue-199-timer-spec.md.
//
// The original's `SlowThenBump` and `SlowThenThrow` hold the actor on a
// `TestLatch` while the next tick lands in the mailbox. The port gets the
// same mailbox order on the virtual clock: it enqueues `Bump` or `Throw`,
// moves the clock past the next tick so the stale tick is queued behind
// it, and only then runs the mailbox.

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition};
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::receive_timeout::NotInfluenceReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;

use core::mem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
const TICK: Duration = Duration::from_millis(10);
const INTERVAL: Duration = Duration::from_millis(200);

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new(initial: Duration) -> Self {
    Self { nanos: AtomicU64::new(initial.as_nanos() as u64) }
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

fn system_with_clock(setup: ActorSystemSetup) -> (ActorSystem, Arc<ManualClock>) {
  let setup = setup.with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32));
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let setup = setup.with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
  let system = ActorSystem::with_setup_and_failure_catcher(
    "TimerSpec",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );
  (system, clock)
}

fn default_system() -> (ActorSystem, Arc<ManualClock>) {
  system_with_clock(ActorSystemSetup::empty())
}

fn drain_ticks_at_current_time(system: &ActorSystem) {
  for _ in 0..10_000 {
    match system.advance_scheduler_tick() {
      | TickOutcome::Advanced => {},
      | TickOutcome::Sleep(_) | TickOutcome::Stopped => break,
    }
  }
}

fn advance_scheduler_only(system: &ActorSystem, clock: &ManualClock, total: Duration, step: Duration) {
  let mut remaining = total;
  drain_ticks_at_current_time(system);
  while !remaining.is_zero() {
    let delta = remaining.min(step);
    clock.advance(delta);
    remaining -= delta;
    drain_ticks_at_current_time(system);
  }
}

fn drive_system_for(system: &mut ActorSystem, clock: &ManualClock, total: Duration, step: Duration) {
  let mut remaining = total;
  drain_ticks_at_current_time(system);
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(step);
    clock.advance(delta);
    remaining -= delta;
    drain_ticks_at_current_time(system);
    system.run_until_idle();
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Tick(i32);

#[derive(Clone, Copy, Debug)]
struct Bump;

#[derive(Clone, Copy, Debug)]
struct End;

#[derive(Clone, Copy, Debug)]
struct Throw;

#[derive(Clone, Copy, Debug)]
struct Cancel;

#[derive(Clone, Copy, Debug)]
struct AutoReceive;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
  Tock(i32),
  GotPreRestart(bool),
  GotPostStop(bool),
}

struct EventProbe {
  events: Arc<Mutex<Vec<Event>>>,
}

impl Actor for EventProbe {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(event) = message.downcast_ref::<Event>() {
      self.events.lock().unwrap().push(event.clone());
    };
    Ok(())
  }
}

fn spawn_event_probe(system: &mut ActorSystem) -> (ActorRef, Arc<Mutex<Vec<Event>>>) {
  let events = Arc::new(Mutex::new(Vec::new()));
  let probe_events = Arc::clone(&events);
  let probe = system.actor_of(Props::new(move || EventProbe { events: Arc::clone(&probe_events) }));
  system.run_until_idle();
  (probe, events)
}

fn take_events(events: &Arc<Mutex<Vec<Event>>>) -> Vec<Event> {
  mem::take(&mut *events.lock().unwrap())
}

struct Watcher {
  target: ActorRef,
  saw_terminated: Arc<AtomicBool>,
}

impl Actor for Watcher {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() {
      self.saw_terminated.store(true, Ordering::Release);
    };
    Ok(())
  }
}

fn spawn_watcher(system: &mut ActorSystem, target: &ActorRef) -> Arc<AtomicBool> {
  let saw_terminated = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&saw_terminated);
  let watched = target.clone();
  let _watcher =
    system.actor_of(Props::new(move || Watcher { target: watched.clone(), saw_terminated: Arc::clone(&flag) }));
  system.run_until_idle();
  saw_terminated
}

struct Target {
  monitor: ActorRef,
  interval: Duration,
  repeat: bool,
  bump_count: i32,
}

type Initial = Arc<dyn Fn() -> i32 + Send + Sync>;

/// Builds the actor under test, as `AbstractTimerSpec.target` does.
type TargetFactory = fn(ActorRef, Duration, bool, Initial) -> Props;

fn one() -> Initial {
  Arc::new(|| 1)
}

impl Target {
  fn props(monitor: ActorRef, interval: Duration, repeat: bool, initial: Initial) -> Props {
    Props::new(move || Self { monitor: monitor.clone(), interval, repeat, bump_count: initial() })
  }

  fn bump(&mut self, context: &mut ActorContext<'_>) {
    self.bump_count += 1;
    context
      .timers()
      .start_timer_with_fixed_delay("T", Message::new(Tick(self.bump_count)), self.interval)
      .expect("the scheduler takes the timer");
  }
}

impl Actor for Target {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.repeat {
      context.timers().start_timer_with_fixed_delay("T", Message::new(Tick(self.bump_count)), self.interval)?;
    } else {
      context.timers().start_single_timer("T", Message::new(Tick(self.bump_count)), self.interval)?;
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let active = context.timers().is_timer_active("T");
    context.tell(&self.monitor, Event::GotPreRestart(active));
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let active = context.timers().is_timer_active("T");
    context.tell(&self.monitor, Event::GotPostStop(active));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(Tick(n)) = message.downcast_ref::<Tick>() {
      context.tell(&self.monitor, Event::Tock(*n));
    } else if message.is::<Bump>() {
      self.bump(context);
    } else if message.is::<End>() {
      let self_ref = context.self_ref();
      context.stop(&self_ref);
    } else if message.is::<Cancel>() {
      context.timers().cancel("T");
    } else if message.is::<Throw>() {
      panic!("simulated exc");
    } else if message.is::<AutoReceive>() {
      context.timers().start_single_timer("A", Message::new(PoisonPill), self.interval)?;
    };
    Ok(())
  }
}

// ---------------------------------------------------------------------------
// FsmTarget: the original's `FsmTarget`, an `FSM` subclass, as an actor that
// wraps an `Fsm` and adds the `preRestart` and `postStop` overrides.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
struct TheState;

struct FsmTarget {
  fsm: Fsm<TheState, i32>,
  monitor: ActorRef,
  restarting: bool,
}

fn start_fsm_timer(
  view: &FsmView<TheState>,
  name: &str,
  message: Message,
  interval: Duration,
  repeat: bool,
) -> Result<(), ScheduleError> {
  if repeat {
    view.start_timer_with_fixed_delay(name, message, interval)
  } else {
    view.start_single_timer(name, message, interval)
  }
}

impl FsmTarget {
  fn props(monitor: ActorRef, interval: Duration, repeat: bool, initial: Initial) -> Props {
    Props::with_context(move |context| Self::new(context, monitor.clone(), interval, repeat, initial()))
  }

  fn new(context: &mut ActorContext<'_>, monitor: ActorRef, interval: Duration, repeat: bool, initial: i32) -> Self {
    let mut fsm = Fsm::new(context);
    fsm.start_with(TheState, initial);
    // The original starts "T" in its constructor, before `initialize()`.
    if repeat {
      fsm
        .start_timer_with_fixed_delay("T", Message::new(Tick(initial)), interval)
        .expect("the scheduler takes the timer");
    } else {
      fsm.start_single_timer("T", Message::new(Tick(initial)), interval).expect("the scheduler takes the timer");
    }
    let tock_monitor = monitor.clone();
    fsm.when(
      TheState,
      move |context: &mut ActorContext<'_>, view: &FsmView<TheState>, event: &Message, bump_count: &i32| {
        if let Some(Tick(n)) = event.downcast_ref::<Tick>() {
          context.tell(&tock_monitor, Event::Tock(*n));
          Ok(Some(FsmState::stay()))
        } else if event.is::<Bump>() {
          start_fsm_timer(view, "T", Message::new(Tick(bump_count + 1)), interval, repeat)?;
          Ok(Some(FsmState::stay().using(bump_count + 1)))
        } else if event.is::<End>() {
          Ok(Some(FsmState::stop()))
        } else if event.is::<Cancel>() {
          view.cancel_timer("T");
          Ok(Some(FsmState::stay()))
        } else if event.is::<Throw>() {
          panic!("simulated exc");
        } else if event.is::<AutoReceive>() {
          start_fsm_timer(view, "A", Message::new(PoisonPill), interval, repeat)?;
          Ok(Some(FsmState::stay()))
        } else {
          Ok(None)
        }
      },
    );
    fsm.initialize(context).expect("the machine enters its first state");
    Self { fsm, monitor, restarting: false }
  }
}

impl Actor for FsmTarget {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fsm.pre_start(context)
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.restarting = true;
    self.fsm.pre_restart(context, reason, message)?;
    let active = self.fsm.is_timer_active("T");
    context.tell(&self.monitor, Event::GotPreRestart(active));
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fsm.post_stop_with_context(context)?;
    if !self.restarting {
      let active = self.fsm.is_timer_active("T");
      context.tell(&self.monitor, Event::GotPostStop(active));
    };
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.fsm.receive(context, message)
  }
}

// ---------------------------------------------------------------------------
// AbstractTimerSpec (9 cases), run as `TimerSpec` against `Target` and as
// `FsmTimerSpec` against `FsmTarget`
// ---------------------------------------------------------------------------

// Pekko AbstractTimerSpec: "schedule non-repeated ticks"
fn schedule_non_repeated_ticks(target: TargetFactory) {
  let (mut system, clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let target = system.actor_of(target(probe, Duration::from_millis(10), false, one()));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  drive_system_for(&mut system, &clock, Duration::from_millis(20), TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(1)]);

  drive_system_for(&mut system, &clock, Duration::from_millis(100), TICK);
  assert!(take_events(&events).is_empty());

  target.tell(End, no_sender);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPostStop(false)]);
}

// Pekko AbstractTimerSpec: "schedule repeated ticks"
fn schedule_repeated_ticks(target: TargetFactory) {
  let (mut system, clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let target = system.actor_of(target(probe, INTERVAL, true, one()));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  drive_system_for(&mut system, &clock, INTERVAL * 3 + TICK, TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(1), Event::Tock(1), Event::Tock(1)]);

  target.tell(End, no_sender);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPostStop(false)]);
}

// Pekko AbstractTimerSpec: "replace timer"
fn replace_timer(target: TargetFactory) {
  let (mut system, clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let target = system.actor_of(target(probe, INTERVAL, true, one()));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  drive_system_for(&mut system, &clock, INTERVAL + TICK, TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(1)]);

  // Enqueue Bump first, then let the timer fire the old-generation Tick(1)
  // into the mailbox before draining it. The stale Tick(1) must be discarded.
  target.tell(Bump, no_sender.clone());
  advance_scheduler_only(&system, &clock, INTERVAL + TICK, TICK);
  system.run_until_idle();
  assert!(take_events(&events).is_empty());

  drive_system_for(&mut system, &clock, INTERVAL + TICK, TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(2)]);

  target.tell(End, no_sender);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPostStop(false)]);
}

// Pekko AbstractTimerSpec: "cancel timer"
fn cancel_timer(target: TargetFactory) {
  let (mut system, clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let target = system.actor_of(target(probe, INTERVAL, true, one()));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  drive_system_for(&mut system, &clock, INTERVAL + TICK, TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(1)]);

  target.tell(Cancel, no_sender.clone());
  system.run_until_idle();

  drive_system_for(&mut system, &clock, INTERVAL + Duration::from_millis(100), TICK);
  assert!(take_events(&events).is_empty());

  target.tell(End, no_sender);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPostStop(false)]);
}

// Pekko AbstractTimerSpec: "cancel timers when restarted"
fn cancel_timers_when_restarted(target: TargetFactory) {
  let (mut system, _clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let target = system.actor_of(target(probe, INTERVAL, true, one()));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  target.tell(Throw, no_sender.clone());
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPreRestart(false)]);

  target.tell(End, no_sender);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPostStop(false)]);
}

// Pekko AbstractTimerSpec: "discard timers from old incarnation after restart, alt 1"
fn discard_timers_from_old_incarnation_after_restart_alt_1(target: TargetFactory) {
  let (mut system, clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let start_counter = Arc::new(AtomicI32::new(0));
  let counter = Arc::clone(&start_counter);
  let target =
    system.actor_of(target(probe, INTERVAL, true, Arc::new(move || counter.fetch_add(1, Ordering::AcqRel) + 1)));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  drive_system_for(&mut system, &clock, INTERVAL + TICK, TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(1)]);

  // Enqueue Throw, then let the timer enqueue the old incarnation's next
  // Tick(1) behind it. After restart, the stale Tick(1) must be discarded.
  target.tell(Throw, no_sender.clone());
  advance_scheduler_only(&system, &clock, INTERVAL + TICK, TICK);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPreRestart(false)]);

  drive_system_for(&mut system, &clock, INTERVAL / 2, TICK);
  assert!(take_events(&events).is_empty());

  drive_system_for(&mut system, &clock, INTERVAL / 2 + TICK, TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(2)]);

  target.tell(End, no_sender);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPostStop(false)]);
}

// Pekko AbstractTimerSpec: "discard timers from old incarnation after restart, alt 2"
fn discard_timers_from_old_incarnation_after_restart_alt_2(target: TargetFactory) {
  let (mut system, clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let target = system.actor_of(target(probe, INTERVAL, true, one()));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  drive_system_for(&mut system, &clock, INTERVAL + TICK, TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(1)]);

  target.tell(Bump, no_sender.clone());
  drive_system_for(&mut system, &clock, INTERVAL + TICK, TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(2)]);

  // Enqueue Throw, then let the timer enqueue the old incarnation's next
  // Tick(2) behind it. After restart, the stale Tick(2) must be discarded and
  // the new incarnation must emit Tock(1).
  target.tell(Throw, no_sender.clone());
  advance_scheduler_only(&system, &clock, INTERVAL + TICK, TICK);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPreRestart(false)]);

  drive_system_for(&mut system, &clock, INTERVAL + TICK, TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(1)]);

  target.tell(End, no_sender);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPostStop(false)]);
}

// Pekko AbstractTimerSpec: "cancel timers when stopped"
fn cancel_timers_when_stopped(target: TargetFactory) {
  let (mut system, _clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let target = system.actor_of(target(probe, INTERVAL, true, one()));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  target.tell(End, no_sender);
  system.run_until_idle();
  assert_eq!(take_events(&events), vec![Event::GotPostStop(false)]);
}

// Pekko AbstractTimerSpec: "handle AutoReceivedMessages automatically"
fn handle_auto_received_messages_automatically(target: TargetFactory) {
  let (mut system, clock) = default_system();
  let (probe, _events) = spawn_event_probe(&mut system);
  let target = system.actor_of(target(probe, Duration::from_millis(10), false, one()));
  let no_sender = system.dead_letters();
  let saw_terminated = spawn_watcher(&mut system, &target);

  target.tell(AutoReceive, no_sender);
  drive_system_for(&mut system, &clock, Duration::from_millis(30), TICK);
  assert!(saw_terminated.load(Ordering::Acquire));
}

// TimerSpec ("Timers")

#[test]
fn timers_schedule_non_repeated_ticks() {
  schedule_non_repeated_ticks(Target::props);
}

#[test]
fn timers_schedule_repeated_ticks() {
  schedule_repeated_ticks(Target::props);
}

#[test]
fn timers_replace_timer() {
  replace_timer(Target::props);
}

#[test]
fn timers_cancel_timer() {
  cancel_timer(Target::props);
}

#[test]
fn timers_cancel_timers_when_restarted() {
  cancel_timers_when_restarted(Target::props);
}

#[test]
fn timers_discard_timers_from_old_incarnation_after_restart_alt_1() {
  discard_timers_from_old_incarnation_after_restart_alt_1(Target::props);
}

#[test]
fn timers_discard_timers_from_old_incarnation_after_restart_alt_2() {
  discard_timers_from_old_incarnation_after_restart_alt_2(Target::props);
}

#[test]
fn timers_cancel_timers_when_stopped() {
  cancel_timers_when_stopped(Target::props);
}

#[test]
fn timers_handle_auto_received_messages_automatically() {
  handle_auto_received_messages_automatically(Target::props);
}

// FsmTimerSpec ("FSM Timers")

#[test]
fn fsm_timers_schedule_non_repeated_ticks() {
  schedule_non_repeated_ticks(FsmTarget::props);
}

#[test]
fn fsm_timers_schedule_repeated_ticks() {
  schedule_repeated_ticks(FsmTarget::props);
}

#[test]
fn fsm_timers_replace_timer() {
  replace_timer(FsmTarget::props);
}

#[test]
fn fsm_timers_cancel_timer() {
  cancel_timer(FsmTarget::props);
}

#[test]
fn fsm_timers_cancel_timers_when_restarted() {
  cancel_timers_when_restarted(FsmTarget::props);
}

#[test]
fn fsm_timers_discard_timers_from_old_incarnation_after_restart_alt_1() {
  discard_timers_from_old_incarnation_after_restart_alt_1(FsmTarget::props);
}

#[test]
fn fsm_timers_discard_timers_from_old_incarnation_after_restart_alt_2() {
  discard_timers_from_old_incarnation_after_restart_alt_2(FsmTarget::props);
}

#[test]
fn fsm_timers_cancel_timers_when_stopped() {
  cancel_timers_when_stopped(FsmTarget::props);
}

#[test]
fn fsm_timers_handle_auto_received_messages_automatically() {
  handle_auto_received_messages_automatically(FsmTarget::props);
}

// Auxiliary (#1208): `Fsm::is_timer_active` reads the live table from
// outside the state functions, so it turns true and false as the timer
// starts, is cancelled, is restarted, and delivers its single message.
#[test]
fn fsm_timers_is_timer_active_follows_the_live_table_outside_state_functions() {
  struct ActiveTimerRecorder {
    target: FsmTarget,
    seen: Arc<Mutex<Vec<bool>>>,
  }

  impl ActiveTimerRecorder {
    fn record(&self) {
      self.seen.lock().unwrap().push(self.target.fsm.is_timer_active("T"));
    }
  }

  impl Actor for ActiveTimerRecorder {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      self.target.pre_start(context)?;
      self.record();
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      self.target.receive(context, message)?;
      self.record();
      Ok(())
    }
  }

  let (mut system, clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let recorder_seen = Arc::clone(&seen);
  let actor = system.actor_of(Props::with_context(move |context| ActiveTimerRecorder {
    target: FsmTarget::new(context, probe.clone(), Duration::from_millis(10), false, 1),
    seen: Arc::clone(&recorder_seen),
  }));
  let no_sender = system.dead_letters();
  system.run_until_idle();

  actor.tell(Cancel, no_sender.clone());
  system.run_until_idle();
  actor.tell(Bump, no_sender);
  system.run_until_idle();
  drive_system_for(&mut system, &clock, Duration::from_millis(20), TICK);

  assert_eq!(*seen.lock().unwrap(), vec![true, false, true, false]);
  assert_eq!(take_events(&events), vec![Event::Tock(2)]);
}

// ---------------------------------------------------------------------------
// TimersAndSupervisionSpec (1 case, T9)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct StartTimer;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Scheduled;

struct FailingTimerActor {
  observed: Arc<Mutex<Vec<Option<Scheduled>>>>,
}

impl Actor for FailingTimerActor {
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let extracted = message.and_then(|msg| msg.downcast_ref::<Scheduled>().copied());
    self.observed.lock().unwrap().push(extracted);
    self.post_stop_with_context(context)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<StartTimer>() {
      context.timers().start_single_timer("key", Message::new(Scheduled), Duration::from_millis(10))?;
    } else if message.is::<Scheduled>() {
      panic!("simulated exc");
    };
    Ok(())
  }
}

// Pekko TimersAndSupervisionSpec:
// "pass the unwrapped timer message to preRestart for non-stash actors"
#[test]
fn timers_combined_with_supervision_pass_unwrapped_timer_message_to_pre_restart() {
  let (mut system, clock) = default_system();
  let observed = Arc::new(Mutex::new(Vec::new()));
  let obs = Arc::clone(&observed);
  let actor = system.actor_of(Props::new(move || FailingTimerActor { observed: Arc::clone(&obs) }));
  let no_sender = system.dead_letters();
  let saw_terminated = spawn_watcher(&mut system, &actor);

  actor.tell(StartTimer, no_sender);
  drive_system_for(&mut system, &clock, Duration::from_millis(30), TICK);

  assert_eq!(*observed.lock().unwrap(), vec![Some(Scheduled)]);

  system.stop(&actor);
  system.run_until_idle();
  assert!(saw_terminated.load(Ordering::Acquire));
}

// ---------------------------------------------------------------------------
// TimersAndStashSpec (3 cases, T10a-T10c)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct StopStashing;

struct ActorWithTimerAndStash {
  log: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for ActorWithTimerAndStash {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.timers().start_single_timer("key", Message::new("scheduled"), Duration::from_millis(50))?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<StopStashing>() {
      let log = Arc::clone(&self.log);
      context.change_behavior(move |_ctx, msg| {
        if let Some(text) = msg.downcast_ref::<&'static str>() {
          log.lock().unwrap().push(*text);
        };
        Ok(())
      });
      context.unstash_all();
    } else if message.downcast_ref::<&'static str>() == Some(&"scheduled") {
      self.log.lock().unwrap().push("saw-scheduled");
      context.stash()?;
    };
    Ok(())
  }
}

fn run_timer_stash_case(props: Props, setup: ActorSystemSetup) {
  let (mut system, clock) = system_with_clock(setup);
  let actor = system.actor_of(props);
  let no_sender = system.dead_letters();
  system.run_until_idle();

  drive_system_for(&mut system, &clock, Duration::from_millis(60), TICK);
  actor.tell(StopStashing, no_sender);
  system.run_until_idle();
}

// Pekko TimersAndStashSpec: "work"
#[test]
fn timers_combined_with_stashing_work() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let actor_log = Arc::clone(&log);
  run_timer_stash_case(
    Props::new(move || ActorWithTimerAndStash { log: Arc::clone(&actor_log) }),
    ActorSystemSetup::empty(),
  );
  assert_eq!(*log.lock().unwrap(), vec!["saw-scheduled", "scheduled"]);
}

// Pekko TimersAndStashSpec: "work with UnboundedStash (#3258)"
#[test]
fn timers_combined_with_stashing_work_with_unbounded_stash() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let actor_log = Arc::clone(&log);
  let mut dispatch = DispatchSettings::new();
  dispatch.define_mailbox("unbounded-stash-mailbox", MailboxDefinition::new(None, None));
  run_timer_stash_case(
    Props::new(move || ActorWithTimerAndStash { log: Arc::clone(&actor_log) }).with_mailbox("unbounded-stash-mailbox"),
    ActorSystemSetup::empty().with_setup(dispatch),
  );
  assert_eq!(*log.lock().unwrap(), vec!["saw-scheduled", "scheduled"]);
}

// Pekko TimersAndStashSpec: "work with UnrestrictedStash (#3258)"
#[test]
fn timers_combined_with_stashing_work_with_unrestricted_stash() {
  let log = Arc::new(Mutex::new(Vec::new()));
  let actor_log = Arc::clone(&log);
  let mut dispatch = DispatchSettings::new();
  dispatch.define_mailbox("pekko.actor.mailbox.unbounded-deque-based", MailboxDefinition::new(None, None));
  run_timer_stash_case(
    Props::new(move || ActorWithTimerAndStash { log: Arc::clone(&actor_log) })
      .with_mailbox("pekko.actor.mailbox.unbounded-deque-based"),
    ActorSystemSetup::empty().with_setup(dispatch),
  );
  assert_eq!(*log.lock().unwrap(), vec!["saw-scheduled", "scheduled"]);
}

// ---------------------------------------------------------------------------
// Auxiliary regression test (#293 readiness)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct TransparentTimerTick;

impl NotInfluenceReceiveTimeout for TransparentTimerTick {}

struct ReceiveTimeoutTimerActor {
  saw_timeout: Arc<AtomicBool>,
  ticks: Arc<AtomicI32>,
}

impl Actor for ReceiveTimeoutTimerActor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_millis(100)));
    context.timers().start_timer_with_fixed_delay(
      "transparent",
      Message::new(TransparentTimerTick),
      Duration::from_millis(30),
    )?;
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TransparentTimerTick>() {
      self.ticks.fetch_add(1, Ordering::AcqRel);
    } else if message.is::<ReceiveTimeout>() {
      self.saw_timeout.store(true, Ordering::Release);
    };
    Ok(())
  }
}

#[test]
fn timers_not_influence_receive_timeout_message_does_not_reset_receive_timeout() {
  let (mut system, clock) = default_system();
  system.register_not_influence_receive_timeout::<TransparentTimerTick>();
  let saw_timeout = Arc::new(AtomicBool::new(false));
  let ticks = Arc::new(AtomicI32::new(0));
  let timeout_flag = Arc::clone(&saw_timeout);
  let tick_count = Arc::clone(&ticks);
  let _actor = system.actor_of(Props::new(move || ReceiveTimeoutTimerActor {
    saw_timeout: Arc::clone(&timeout_flag),
    ticks: Arc::clone(&tick_count),
  }));
  system.run_until_idle();

  drive_system_for(&mut system, &clock, Duration::from_millis(150), TICK);

  assert!(ticks.load(Ordering::Acquire) >= 3, "expected transparent timer ticks to be delivered");
  assert!(
    saw_timeout.load(Ordering::Acquire),
    "ReceiveTimeout must fire despite NotInfluenceReceiveTimeout timer ticks"
  );
}

#[test]
fn timers_discard_timers_from_failed_pre_start_after_initialization_restart() {
  struct FlakyStartChild {
    attempts: Arc<AtomicI32>,
    probe: ActorRef,
    saw_active_on_retry: Arc<AtomicBool>,
  }

  impl Actor for FlakyStartChild {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let attempt = self.attempts.fetch_add(1, Ordering::AcqRel) + 1;
      if attempt == 1 {
        context.timers().start_single_timer("stale-only", Message::new(Tick(99)), Duration::from_millis(20))?;
        context.timers().start_single_timer("T", Message::new(Tick(1)), Duration::from_millis(10))?;
        panic!("simulated pre_start failure");
      }
      if context.timers().is_timer_active("stale-only") || context.timers().is_timer_active("T") {
        self.saw_active_on_retry.store(true, Ordering::Release);
      }
      context.timers().start_single_timer("T", Message::new(Tick(2)), Duration::from_millis(50))?;
      Ok(())
    }

    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(Tick(n)) = message.downcast_ref::<Tick>() {
        context.tell(&self.probe, Event::Tock(*n));
      };
      Ok(())
    }
  }

  struct RestartingParent {
    attempts: Arc<AtomicI32>,
    probe: ActorRef,
    saw_active_on_retry: Arc<AtomicBool>,
  }

  impl Actor for RestartingParent {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let attempts = Arc::clone(&self.attempts);
      let probe = self.probe.clone();
      let saw_active_on_retry = Arc::clone(&self.saw_active_on_retry);
      let _child = context.actor_of_with_strategy(
        Props::new(move || FlakyStartChild {
          attempts: Arc::clone(&attempts),
          probe: probe.clone(),
          saw_active_on_retry: Arc::clone(&saw_active_on_retry),
        }),
        SupervisorStrategy::one_for_one_restarting_initialization_failures(3),
      );
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  let (mut system, clock) = default_system();
  let (probe, events) = spawn_event_probe(&mut system);
  let attempts = Arc::new(AtomicI32::new(0));
  let saw_active_on_retry = Arc::new(AtomicBool::new(false));
  let parent_attempts = Arc::clone(&attempts);
  let parent_flag = Arc::clone(&saw_active_on_retry);
  let _parent = system.actor_of(Props::new(move || RestartingParent {
    attempts: Arc::clone(&parent_attempts),
    probe: probe.clone(),
    saw_active_on_retry: Arc::clone(&parent_flag),
  }));
  system.run_until_idle();

  assert_eq!(attempts.load(Ordering::Acquire), 2, "child must restart after pre_start failure");
  assert!(
    !saw_active_on_retry.load(Ordering::Acquire),
    "timers started in failed pre_start must be cleared before initialization retry"
  );

  drive_system_for(&mut system, &clock, Duration::from_millis(100), TICK);
  assert_eq!(take_events(&events), vec![Event::Tock(2)]);
}
