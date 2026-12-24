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

// Regression tests for #526 (tick roundUp), #587 (wheel tick phase boundary),
// and #588 (FixedRate sub-tick drift compensation) on the paths of receive
// timeouts and FSM timers.

use core::time::Duration;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition};
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;

use fraktor_actor_kernel::kernel::actor::dispatch_settings::PushTimeout;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const TICK: Duration = Duration::from_millis(10);

#[derive(Clone)]
struct ControlledClock(Arc<AtomicU64>);

impl ControlledClock {
  fn new(start: Duration) -> Self {
    Self(Arc::new(AtomicU64::new(start.as_nanos() as u64)))
  }

  fn now(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    self.now()
  }
}

fn new_system(start: Duration) -> (ActorSystem, ControlledClock) {
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK));
  let system = ActorSystem::with_setup("TimerTickAlignmentTest", Arc::new(ChannelBoundary::new()), setup);
  let clock = ControlledClock::new(start);
  system.set_clock(Arc::new(clock.clone()));
  (system, clock)
}

struct ReceiveTimeoutRecorder {
  initial: Option<ReceiveTimeoutSetting>,
  clock: ControlledClock,
  fires: Arc<Mutex<Vec<Duration>>>,
}

impl Actor for ReceiveTimeoutRecorder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(setting) = self.initial {
      context.set_receive_timeout(setting);
    };
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&setting) = message.downcast_ref::<ReceiveTimeoutSetting>() {
      context.set_receive_timeout(setting);
    } else if message.is::<ReceiveTimeout>() {
      self.fires.lock().unwrap().push(self.clock.now());
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    };
    Ok(())
  }
}

// RED-1 (#526): ReceiveTimeout with a positive sub-tick delay (1 ns) rounds up
// to the configured tick duration (10 ms).
#[test]
fn receive_timeout_rounds_positive_sub_tick_delay_up_to_tick() {
  let (mut system, clock) = new_system(Duration::ZERO);
  let fires = Arc::new(Mutex::new(Vec::<Duration>::new()));
  let _actor = system.actor_of(Props::new({
    let clock = clock.clone();
    let fires = Arc::clone(&fires);
    move || ReceiveTimeoutRecorder {
      initial: Some(ReceiveTimeoutSetting::Finite(Duration::from_nanos(1))),
      clock: clock.clone(),
      fires: Arc::clone(&fires),
    }
  }));
  system.run_until_idle();

  clock.advance(Duration::from_nanos(1));
  system.run_until_idle();
  assert!(fires.lock().unwrap().is_empty(), "must not fire at 1 ns");

  clock.advance(Duration::from_nanos(9_999_998));
  system.run_until_idle();
  assert!(fires.lock().unwrap().is_empty(), "must not fire at 9,999,999 ns");

  clock.advance(Duration::from_nanos(1));
  system.run_until_idle();
  assert_eq!(fires.lock().unwrap().as_slice(), &[TICK]);

  system.terminate();
}

// RED-2 (#526): FSM Single, StateTimeout, and FixedDelay timers round positive
// delays up to full tick multiples.
#[test]
fn fsm_single_state_and_fixed_delay_timers_round_up_to_tick() {
  let (mut system, clock) = new_system(Duration::ZERO);
  let events = Arc::new(Mutex::new(Vec::<(&'static str, Duration)>::new()));
  let actor = system.actor_of(Props::with_context({
    let clock = clock.clone();
    let events = Arc::clone(&events);
    move |context: &mut ActorContext<'_>| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(0u8, ());
      fsm.when(0u8, {
        let clock = clock.clone();
        let events = Arc::clone(&events);
        move |_ctx: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
          if let Some(&"arm") = msg.downcast_ref::<&str>() {
            view.start_single_timer("single", Message::new("single"), Duration::from_nanos(1));
            view.start_timer_with_fixed_delay("fixed", Message::new("fixed"), Duration::from_millis(5));
            return Some(FsmState::stay());
          }
          if let Some(&"arm_state") = msg.downcast_ref::<&str>() {
            view.cancel_timer("fixed");
            return Some(FsmState::stay().for_max(FsmTimeout::After(Duration::from_nanos(1))));
          }
          if msg.is::<StateTimeout>() {
            events.lock().unwrap().push(("state", clock.now()));
            return Some(FsmState::stay().for_max(FsmTimeout::Infinite));
          }
          if let Some(&tag) = msg.downcast_ref::<&str>() {
            events.lock().unwrap().push((tag, clock.now()));
            return Some(FsmState::stay());
          }
          None
        }
      });
      fsm
    }
  }));
  system.run_until_idle();

  actor.tell("arm", system.dead_letters());
  system.run_until_idle();

  clock.advance(Duration::from_nanos(9_999_999));
  system.run_until_idle();
  assert!(events.lock().unwrap().is_empty(), "none of the sub-tick FSM timers may fire before 10 ms");

  clock.advance(Duration::from_nanos(1));
  system.run_until_idle();
  assert_eq!(events.lock().unwrap().as_slice(), &[("single", TICK), ("fixed", TICK)]);

  // FixedDelay(5 ms) rounds up to 10 ms on reschedule: silent at 15 ms, fires at 20 ms.
  clock.advance(Duration::from_millis(5));
  system.run_until_idle();
  assert_eq!(events.lock().unwrap().len(), 2, "FixedDelay(5 ms) must not fire at 15 ms");

  clock.advance(Duration::from_millis(5));
  system.run_until_idle();
  assert_eq!(events.lock().unwrap().last(), Some(&("fixed", Duration::from_millis(20))));

  // StateTimeout(1 ns) armed at 20 ms rounds up to 30 ms.
  actor.tell("arm_state", system.dead_letters());
  system.run_until_idle();
  clock.advance(Duration::from_nanos(9_999_999));
  system.run_until_idle();
  assert!(
    !events.lock().unwrap().iter().any(|(tag, _)| *tag == "state"),
    "StateTimeout(1 ns) must not fire before 30 ms"
  );
  clock.advance(Duration::from_nanos(1));
  system.run_until_idle();
  assert!(events.lock().unwrap().contains(&("state", Duration::from_millis(30))));

  system.terminate();
}

// RED-3 (#526): Zero-delay ReceiveTimeout and FSM Single/StateTimeout still
// deliver immediately without waiting for a tick.
#[test]
fn zero_delay_receive_timeout_and_fsm_timers_fire_immediately() {
  let (mut system, clock) = new_system(Duration::ZERO);
  let rt_fires = Arc::new(Mutex::new(Vec::<Duration>::new()));
  let _rt = system.actor_of(Props::new({
    let clock = clock.clone();
    let rt_fires = Arc::clone(&rt_fires);
    move || ReceiveTimeoutRecorder {
      initial: Some(ReceiveTimeoutSetting::Finite(Duration::ZERO)),
      clock: clock.clone(),
      fires: Arc::clone(&rt_fires),
    }
  }));

  let fsm_events = Arc::new(Mutex::new(Vec::<(&'static str, Duration)>::new()));
  let fsm_actor = system.actor_of(Props::with_context({
    let fsm_events = Arc::clone(&fsm_events);
    move |context: &mut ActorContext<'_>| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(0u8, ());
      fsm.when(0u8, {
        let clock = clock.clone();
        let fsm_events = Arc::clone(&fsm_events);
        move |_ctx: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
          if let Some(&"arm_single") = msg.downcast_ref::<&str>() {
            view.start_single_timer("z", Message::new("single"), Duration::ZERO);
            return Some(FsmState::stay());
          }
          if let Some(&"arm_state") = msg.downcast_ref::<&str>() {
            return Some(FsmState::stay().for_max(FsmTimeout::After(Duration::ZERO)));
          }
          if msg.is::<StateTimeout>() {
            fsm_events.lock().unwrap().push(("state", clock.now()));
            return Some(FsmState::stay().for_max(FsmTimeout::Infinite));
          }
          if let Some(&tag) = msg.downcast_ref::<&str>() {
            fsm_events.lock().unwrap().push((tag, clock.now()));
            return Some(FsmState::stay());
          }
          None
        }
      });
      fsm
    }
  }));
  system.run_until_idle();
  assert_eq!(rt_fires.lock().unwrap().as_slice(), &[Duration::ZERO]);

  fsm_actor.tell("arm_single", system.dead_letters());
  system.run_until_idle();
  fsm_actor.tell("arm_state", system.dead_letters());
  system.run_until_idle();
  assert_eq!(fsm_events.lock().unwrap().as_slice(), &[("single", Duration::ZERO), ("state", Duration::ZERO)]);

  system.terminate();
}

// RED-4 (#587): ReceiveTimeout and FSM timers snap their base time to the
// wheel's tick phase boundary (`futureTick = ceil((time - start) / tick) + ticks`).
#[test]
fn receive_timeout_and_fsm_timers_snap_to_wheel_tick_phase_boundary() {
  let (mut system, clock) = new_system(Duration::ZERO);
  let rt_fires = Arc::new(Mutex::new(Vec::<Duration>::new()));
  let rt_actor = system.actor_of(Props::new({
    let clock = clock.clone();
    let rt_fires = Arc::clone(&rt_fires);
    move || ReceiveTimeoutRecorder {
      // Establishes wheel origin at t = 0 ms, then cancelled before firing.
      initial: Some(ReceiveTimeoutSetting::Finite(Duration::from_secs(10))),
      clock: clock.clone(),
      fires: Arc::clone(&rt_fires),
    }
  }));

  let fsm_fires = Arc::new(Mutex::new(Vec::<Duration>::new()));
  let fsm_actor = system.actor_of(Props::with_context({
    let clock = clock.clone();
    let fsm_fires = Arc::clone(&fsm_fires);
    move |context: &mut ActorContext<'_>| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(0u8, ());
      fsm.when(0u8, {
        let clock = clock.clone();
        let fsm_fires = Arc::clone(&fsm_fires);
        move |_ctx: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
          if let Some(&"arm") = msg.downcast_ref::<&str>() {
            view.start_single_timer("t", Message::new("fire"), TICK);
            return Some(FsmState::stay());
          }
          if let Some(&"fire") = msg.downcast_ref::<&str>() {
            fsm_fires.lock().unwrap().push(clock.now());
            return Some(FsmState::stay());
          }
          None
        }
      });
      fsm
    }
  }));
  system.run_until_idle();

  // Advance off-phase to 3 ms, then schedule 10 ms on both ReceiveTimeout and FSM.
  // futureTick = ceil(3 / 10) + 1 = 2 -> fires at 20 ms, not 13 ms.
  clock.advance(Duration::from_millis(3));
  rt_actor.tell(ReceiveTimeoutSetting::Finite(TICK), system.dead_letters());
  fsm_actor.tell("arm", system.dead_letters());
  system.run_until_idle();

  clock.advance(Duration::from_millis(10)); // now = 13 ms
  system.run_until_idle();
  assert!(rt_fires.lock().unwrap().is_empty(), "ReceiveTimeout must not fire at 13 ms");
  assert!(fsm_fires.lock().unwrap().is_empty(), "FSM timer must not fire at 13 ms");

  clock.advance(Duration::from_nanos(6_999_999)); // now = 19,999,999 ns
  system.run_until_idle();
  assert!(rt_fires.lock().unwrap().is_empty(), "ReceiveTimeout must not fire before 20 ms");
  assert!(fsm_fires.lock().unwrap().is_empty(), "FSM timer must not fire before 20 ms");

  clock.advance(Duration::from_nanos(1)); // now = 20 ms
  system.run_until_idle();
  assert_eq!(rt_fires.lock().unwrap().as_slice(), &[Duration::from_millis(20)]);
  assert_eq!(fsm_fires.lock().unwrap().as_slice(), &[Duration::from_millis(20)]);

  system.terminate();
}

// RED-5 (#588): FSM FixedRate(15 ms) on a 10 ms tick compensates sub-tick drift
// without rounding up subsequent delays: fires at 20, 30, 40, 60 ms.
#[test]
fn fsm_fixed_rate_compensates_sub_tick_drift_for_non_multiple_period() {
  let (mut system, clock) = new_system(Duration::ZERO);
  let fires = Arc::new(Mutex::new(Vec::<Duration>::new()));
  let actor = system.actor_of(Props::with_context({
    let clock = clock.clone();
    let fires = Arc::clone(&fires);
    move |context: &mut ActorContext<'_>| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(0u8, ());
      fsm.when(0u8, {
        let clock = clock.clone();
        let fires = Arc::clone(&fires);
        move |_ctx: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
          if let Some(&"arm") = msg.downcast_ref::<&str>() {
            view.start_timer_at_fixed_rate("r", Message::new("tick"), Duration::from_millis(15));
            return Some(FsmState::stay());
          }
          if let Some(&"tick") = msg.downcast_ref::<&str>() {
            fires.lock().unwrap().push(clock.now());
            return Some(FsmState::stay());
          }
          None
        }
      });
      fsm
    }
  }));
  system.run_until_idle();

  actor.tell("arm", system.dead_letters());
  system.run_until_idle();

  // Step 1 ms at a time up to 60 ms so exact firing timestamps are recorded.
  for _ in 0..60 {
    clock.advance(Duration::from_millis(1));
    system.run_until_idle();
  }

  assert_eq!(
    fires.lock().unwrap().as_slice(),
    &[Duration::from_millis(20), Duration::from_millis(30), Duration::from_millis(40), Duration::from_millis(60),]
  );

  system.terminate();
}

// RED-6a (#588): FSM FixedRate(20 ms) when clock jumps to 35 ms (drift = 15 ms,
// next_delay = 5 ms < 10 ms tick -> ticks == 0) catches up immediately at 35 ms
// and schedules the next firing at 60 ms.
#[test]
fn fsm_fixed_rate_sub_tick_remaining_delay_catches_up_immediately() {
  let (mut system, clock) = new_system(Duration::ZERO);
  let fires = Arc::new(Mutex::new(Vec::<Duration>::new()));
  let actor = system.actor_of(Props::with_context({
    let clock = clock.clone();
    let fires = Arc::clone(&fires);
    move |context: &mut ActorContext<'_>| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(0u8, ());
      fsm.when(0u8, {
        let clock = clock.clone();
        let fires = Arc::clone(&fires);
        move |_ctx: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
          if let Some(&"arm") = msg.downcast_ref::<&str>() {
            view.start_timer_at_fixed_rate("r", Message::new("tick"), Duration::from_millis(20));
            return Some(FsmState::stay());
          }
          if let Some(&"tick") = msg.downcast_ref::<&str>() {
            fires.lock().unwrap().push(clock.now());
            return Some(FsmState::stay());
          }
          None
        }
      });
      fsm
    }
  }));
  system.run_until_idle();

  actor.tell("arm", system.dead_letters());
  system.run_until_idle();

  clock.advance(Duration::from_millis(35));
  system.run_until_idle();
  assert_eq!(
    fires.lock().unwrap().as_slice(),
    &[Duration::from_millis(35), Duration::from_millis(35)],
    "1st run at 35 ms has drift=15 ms -> next_delay=5 ms -> ticks=0 -> 2nd run catches up at 35 ms"
  );

  // Next firing: prev_expected=40 ms, drift=-5 ms, next_delay=25 ms -> ticks=2 -> ceil(35/10)+2 = 6 -> 60 ms.
  clock.advance(Duration::from_millis(24)); // now = 59 ms
  system.run_until_idle();
  assert_eq!(fires.lock().unwrap().len(), 2);

  clock.advance(Duration::from_millis(1)); // now = 60 ms
  system.run_until_idle();
  assert_eq!(
    fires.lock().unwrap().as_slice(),
    &[Duration::from_millis(35), Duration::from_millis(35), Duration::from_millis(60)]
  );

  system.terminate();
}

// RED-6b (#588): FSM FixedRate(20 ms) when clock jumps to 55 ms (drift = 35 ms
// > interval -> max(20 - 35, 1 ns) = 1 ns -> ticks == 0) catches up at 55 ms
// (3 firings) and schedules the 4th firing at 80 ms. A run with no tick left
// waits for the next look at the wheel's queue (`checkQueue`,
// `LightArrayRevolverScheduler.scala:285-305`), and a drive looks once: after
// the first run the 2nd one follows in the same drive, and the 3rd in the next.
#[test]
fn fsm_fixed_rate_large_drift_clamps_to_one_nano_and_catches_up() {
  let (mut system, clock) = new_system(Duration::ZERO);
  let fires = Arc::new(Mutex::new(Vec::<Duration>::new()));
  let actor = system.actor_of(Props::with_context({
    let clock = clock.clone();
    let fires = Arc::clone(&fires);
    move |context: &mut ActorContext<'_>| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(0u8, ());
      fsm.when(0u8, {
        let clock = clock.clone();
        let fires = Arc::clone(&fires);
        move |_ctx: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
          if let Some(&"arm") = msg.downcast_ref::<&str>() {
            view.start_timer_at_fixed_rate("r", Message::new("tick"), Duration::from_millis(20));
            return Some(FsmState::stay());
          }
          if let Some(&"tick") = msg.downcast_ref::<&str>() {
            fires.lock().unwrap().push(clock.now());
            return Some(FsmState::stay());
          }
          None
        }
      });
      fsm
    }
  }));
  system.run_until_idle();

  actor.tell("arm", system.dead_letters());
  system.run_until_idle();

  clock.advance(Duration::from_millis(55));
  system.run_until_idle();
  assert_eq!(
    fires.lock().unwrap().as_slice(),
    &[Duration::from_millis(55), Duration::from_millis(55)],
    "drift=35 ms -> 1 ns (ticks=0): the 2nd run catches up in the same drive"
  );

  system.run_until_idle();
  assert_eq!(
    fires.lock().unwrap().as_slice(),
    &[Duration::from_millis(55), Duration::from_millis(55), Duration::from_millis(55)],
    "drift=15 ms -> 5 ms (ticks=0): the 3rd run catches up in the next drive; then drift=-5 ms -> 25 ms (ticks=2 -> 80 ms)"
  );

  clock.advance(Duration::from_millis(24)); // now = 79 ms
  system.run_until_idle();
  assert_eq!(fires.lock().unwrap().len(), 3);

  clock.advance(Duration::from_millis(1)); // now = 80 ms
  system.run_until_idle();
  assert_eq!(
    fires.lock().unwrap().as_slice(),
    &[Duration::from_millis(55), Duration::from_millis(55), Duration::from_millis(55), Duration::from_millis(80),]
  );

  system.terminate();
}

fn drive_scheduler_now(system: &ActorSystem) {
  for _ in 0..16 {
    if !matches!(system.advance_scheduler_tick(), TickOutcome::Advanced) {
      return;
    }
  }
  panic!("the scheduler kept advancing at a fixed clock reading");
}

fn schedule_tick_recorder(system: &ActorSystem, clock: &ControlledClock) -> Arc<Mutex<Vec<Duration>>> {
  let deliveries = Arc::new(Mutex::new(Vec::new()));
  let task = FnSchedulerTask::new({
    let clock = clock.clone();
    let deliveries = Arc::clone(&deliveries);
    move || deliveries.lock().unwrap().push(clock.now())
  });
  system.scheduler().schedule_once(TICK, Arc::new(task), system.default_task_executor()).unwrap();
  deliveries
}

#[test]
fn first_receive_timeout_uses_the_running_schedulers_tick_phase() {
  let (mut system, clock) = new_system(Duration::ZERO);
  drive_scheduler_now(&system);
  let receive_fires = Arc::new(Mutex::new(Vec::new()));
  let actor = system.actor_of(Props::new({
    let clock = clock.clone();
    let fires = Arc::clone(&receive_fires);
    move || ReceiveTimeoutRecorder { initial: None, clock: clock.clone(), fires: Arc::clone(&fires) }
  }));
  system.run_until_idle();
  clock.advance(Duration::from_millis(3));
  let scheduler_fires = schedule_tick_recorder(&system, &clock);
  actor.tell(ReceiveTimeoutSetting::Finite(TICK), system.dead_letters());
  for delta in [Duration::ZERO, TICK, Duration::from_nanos(6_999_999), Duration::from_nanos(1)] {
    clock.advance(delta);
    drive_scheduler_now(&system);
    system.run_until_idle();
  }

  let observed = (receive_fires.lock().unwrap().clone(), scheduler_fires.lock().unwrap().clone());
  let deadline = Duration::from_millis(20);
  assert_eq!(observed, (vec![deadline], vec![deadline]));
  system.terminate();
}

#[test]
fn receive_timeout_starts_the_shared_phase_before_the_scheduler_ticks_and_the_clock_changes() {
  let (mut system, old_clock) = new_system(Duration::ZERO);
  let receive_fires = Arc::new(Mutex::new(Vec::new()));
  let new_clock = ControlledClock::new(Duration::from_millis(100));
  system.actor_of(Props::new({
    let clock = new_clock.clone();
    let fires = Arc::clone(&receive_fires);
    move || ReceiveTimeoutRecorder {
      initial: Some(ReceiveTimeoutSetting::Finite(TICK)),
      clock: clock.clone(),
      fires: Arc::clone(&fires),
    }
  }));
  system.run_until_idle();
  old_clock.advance(Duration::from_millis(3));
  system.set_clock(Arc::new(new_clock.clone()));

  let scheduler_fires = schedule_tick_recorder(&system, &new_clock);
  for delta_ms in [0, 7, 3, 7] {
    new_clock.advance(Duration::from_millis(delta_ms));
    drive_scheduler_now(&system);
    system.run_until_idle();
  }
  let observed = (receive_fires.lock().unwrap().clone(), scheduler_fires.lock().unwrap().clone());
  assert_eq!(observed, (vec![Duration::from_millis(107)], vec![Duration::from_millis(117)]));
  system.terminate();
}

fn observe_short_fixed_rate(bounded: bool, stop_on_first: bool) -> ([u64; 5], usize) {
  let mut settings = DispatchSettings::new();
  let mailbox = "pekko.actor.mailbox.bounded-deque-based";
  settings.define_mailbox(mailbox, MailboxDefinition::bounded(2, 2).with_push_timeout(PushTimeout::ZERO));
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK)).with_setup(settings);
  let mut system = ActorSystem::with_setup("ShortFixedRate", Arc::new(ChannelBoundary::new()), setup);
  let clock = ControlledClock::new(Duration::ZERO);
  system.set_clock(Arc::new(clock.clone()));
  let dead = Arc::new(Mutex::new(Vec::new()));
  let listener = system.function_ref("dead-letter-observer", {
    let dead = Arc::clone(&dead);
    move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        dead.lock().unwrap().push(letter.recipient().clone());
      }
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  let count = Arc::new(AtomicU64::new(0));
  let props = Props::with_context({
    let count = Arc::clone(&count);
    move |context: &mut ActorContext<'_>| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(0u8, ());
      fsm.when(0, {
        let count = Arc::clone(&count);
        move |_: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| match msg
          .downcast_ref::<&str>()
          .copied()
        {
          | Some("arm") => {
            view.start_timer_at_fixed_rate("repeat", Message::new("fire"), Duration::from_micros(100));
            Some(FsmState::stay())
          },
          | Some("fire") => {
            count.fetch_add(1, Ordering::Relaxed);
            if stop_on_first {
              view.cancel_timer("repeat");
              return Some(FsmState::stop());
            }
            Some(FsmState::stay())
          },
          | _ => None,
        }
      });
      fsm
    }
  });
  let actor = system.actor_of(if bounded { props.with_mailbox(mailbox) } else { props });
  system.run_until_idle();
  actor.tell("arm", system.dead_letters());
  system.run_until_idle();
  let counts = [
    Duration::from_nanos(9_999_999),
    Duration::from_nanos(1),
    Duration::ZERO,
    Duration::from_nanos(1),
    Duration::from_nanos(1),
  ]
  .map(|delta| {
    clock.advance(delta);
    system.run_until_idle();
    count.load(Ordering::Relaxed)
  });
  let rejected = dead.lock().unwrap().iter().filter(|recipient| *recipient == &actor).count();
  system.terminate();
  (counts, rejected)
}

// The first drive that reaches the tick of the timer runs it there and once more
// from the wheel's queue. Every later drive looks at the queue once, whatever the
// clock reads.
#[test]
fn sub_tick_fixed_rate_is_delivered_once_in_every_drive_after_its_first_tick() {
  let bounded = observe_short_fixed_rate(true, false);
  let unbounded = observe_short_fixed_rate(false, false);
  let expected = ([0, 2, 3, 4, 5], 0);
  assert_eq!((bounded, unbounded), (expected, expected));
}

// The second message of that drive waits in the mailbox when the machine cancels
// the timer and stops, so it is a dead letter. The timer sends no more.
#[test]
fn sub_tick_fixed_rate_cancelled_on_its_first_delivery_sends_no_more() {
  assert_eq!(observe_short_fixed_rate(false, true), ([0, 1, 1, 1, 1], 1));
}
