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

// Scaladoc contract tests for Pekko v2.0.0 classic `Timers`:
//   - `startTimerAtFixedRate(key, msg, interval)`
//     (actor/src/main/scala/org/apache/pekko/actor/Timers.scala:224-249)
//   - `startTimerAtFixedRate(key, msg, initialDelay, interval)`
//     (actor/src/main/scala/org/apache/pekko/actor/Timers.scala:251-276)
//   - `cancelAll()` (actor/src/main/scala/org/apache/pekko/actor/Timers.scala:377-380,
//     actor/src/main/scala/org/apache/pekko/actor/dungeon/TimerSchedulerImpl.scala:126-159)
//
// All tests drive time deterministically through a manual `Clock` and
// `ActorSystem::advance_scheduler_tick()` without wall-clock sleeps.

use std::{
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{scheduler::TickOutcome, Clock};

use core::mem;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const TICK: Duration = Duration::from_millis(10);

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

  fn now(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    self.now()
  }
}

fn system_with_clock() -> (ActorSystem, Arc<ManualClock>) {
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32));
  let clock = Arc::new(ManualClock::new());
  let setup = setup.with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
  let system = ActorSystem::with_setup_and_failure_catcher(
    "TimersFixedRateCancelAllTest",
    Arc::new(ChannelBoundary::new()),
    setup,
    Arc::new(UnwindCatcher),
  );
  (system, clock)
}

fn drain_ticks(system: &ActorSystem) {
  for _ in 0..10_000 {
    match system.advance_scheduler_tick() {
      | TickOutcome::Advanced => {},
      | TickOutcome::Sleep(_) | TickOutcome::Stopped => break,
    }
  }
}

fn advance_scheduler_only(system: &ActorSystem, clock: &ManualClock, total: Duration, step: Duration) {
  let mut remaining = total;
  drain_ticks(system);
  while !remaining.is_zero() {
    let delta = remaining.min(step);
    clock.advance(delta);
    remaining -= delta;
    drain_ticks(system);
  }
}

fn drive_for(system: &mut ActorSystem, clock: &ManualClock, total: Duration, step: Duration) {
  let mut remaining = total;
  drain_ticks(system);
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(step);
    clock.advance(delta);
    remaining -= delta;
    drain_ticks(system);
    system.run_until_idle();
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RecordedTick {
  id: i32,
  at: Duration,
}

#[derive(Clone, Debug)]
enum Command {
  StartFixedRate {
    key: &'static str,
    id: i32,
    interval: Duration,
  },
  StartFixedRateWithInitial {
    key: &'static str,
    id: i32,
    initial: Duration,
    interval: Duration,
  },
  StartFixedDelay {
    key: &'static str,
    id: i32,
    delay: Duration,
  },
  StartSingle {
    key: &'static str,
    id: i32,
    timeout: Duration,
  },
  CancelAll,
  CancelAllAndStartFixedRate {
    key: &'static str,
    id: i32,
    interval: Duration,
  },
  QueryActive {
    key: &'static str,
    slot: Arc<AtomicBool>,
  },
  StartFixedRateKeepingRejection {
    key: &'static str,
    id: i32,
    interval: Duration,
    rejected: Arc<AtomicBool>,
    active_after: Arc<AtomicBool>,
  },
  Crash,
  Tick(i32),
}

struct TimerProbeActor {
  clock: Arc<ManualClock>,
  ticks: Arc<Mutex<Vec<RecordedTick>>>,
  starts: Arc<AtomicU64>,
}

impl Actor for TimerProbeActor {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.starts.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(cmd) = message.downcast_ref::<Command>().cloned() else {
      return Ok(());
    };
    match cmd {
      | Command::StartFixedRate { key, id, interval } => {
        context.timers().start_timer_at_fixed_rate(key, Message::new(Command::Tick(id)), interval)?;
      },
      | Command::StartFixedRateWithInitial { key, id, initial, interval } => {
        context.timers().start_timer_at_fixed_rate_with_initial(
          key,
          Message::new(Command::Tick(id)),
          initial,
          interval,
        )?;
      },
      | Command::StartFixedDelay { key, id, delay } => {
        context.timers().start_timer_with_fixed_delay(key, Message::new(Command::Tick(id)), delay)?;
      },
      | Command::StartSingle { key, id, timeout } => {
        context.timers().start_single_timer(key, Message::new(Command::Tick(id)), timeout)?;
      },
      | Command::CancelAll => {
        context.timers().cancel_all();
      },
      | Command::CancelAllAndStartFixedRate { key, id, interval } => {
        context.timers().cancel_all();
        context.timers().start_timer_at_fixed_rate(key, Message::new(Command::Tick(id)), interval)?;
      },
      | Command::QueryActive { key, slot } => {
        slot.store(context.timers().is_timer_active(key), Ordering::Release);
      },
      | Command::StartFixedRateKeepingRejection { key, id, interval, rejected, active_after } => {
        let outcome = context.timers().start_timer_at_fixed_rate(key, Message::new(Command::Tick(id)), interval);
        rejected.store(matches!(outcome, Err(ScheduleError::InvalidPeriod(_))), Ordering::Release);
        active_after.store(context.timers().is_timer_active(key), Ordering::Release);
      },
      | Command::Crash => {
        panic!("simulated actor failure");
      },
      | Command::Tick(id) => {
        self.ticks.lock().unwrap().push(RecordedTick { id, at: self.clock.now() });
      },
    };
    Ok(())
  }
}

fn spawn_probe_actor(
  system: &mut ActorSystem,
  clock: &Arc<ManualClock>,
) -> (ActorRef, Arc<Mutex<Vec<RecordedTick>>>, Arc<AtomicU64>) {
  let ticks = Arc::new(Mutex::new(Vec::new()));
  let starts = Arc::new(AtomicU64::new(0));
  let actor_clock = Arc::clone(clock);
  let actor_ticks = Arc::clone(&ticks);
  let actor_starts = Arc::clone(&starts);
  let actor = system.actor_of(Props::new(move || TimerProbeActor {
    clock: Arc::clone(&actor_clock),
    ticks: Arc::clone(&actor_ticks),
    starts: Arc::clone(&actor_starts),
  }));
  system.run_until_idle();
  (actor, ticks, starts)
}

fn query_active(system: &mut ActorSystem, actor: &ActorRef, key: &'static str) -> bool {
  let slot = Arc::new(AtomicBool::new(false));
  actor.tell(Command::QueryActive { key, slot: Arc::clone(&slot) }, system.dead_letters());
  system.run_until_idle();
  slot.load(Ordering::Acquire)
}

fn take_ticks(ticks: &Arc<Mutex<Vec<RecordedTick>>>) -> Vec<RecordedTick> {
  mem::take(&mut *ticks.lock().unwrap())
}

// Pekko v2.0.0 Timers.scala:224-249
// "Schedules a message to be sent repeatedly to the `self` actor with a given frequency.
//  In the long run, the frequency of messages will be exactly the reciprocal of the specified
// `interval`."
#[test]
fn start_timer_at_fixed_rate_fires_repeatedly_at_interval() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, _) = spawn_probe_actor(&mut system, &clock);

  actor.tell(Command::StartFixedRate { key: "k", id: 1, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();
  assert!(query_active(&mut system, &actor, "k"));

  drive_for(&mut system, &clock, Duration::from_millis(90), TICK);
  assert!(take_ticks(&ticks).is_empty(), "must not fire before interval");

  drive_for(&mut system, &clock, Duration::from_millis(210), TICK);
  let recorded = take_ticks(&ticks);
  let times: Vec<Duration> = recorded.iter().map(|t| t.at).collect();
  assert_eq!(recorded.iter().map(|t| t.id).collect::<Vec<_>>(), vec![1, 1, 1]);
  assert_eq!(times, vec![Duration::from_millis(100), Duration::from_millis(200), Duration::from_millis(300)]);
  assert!(query_active(&mut system, &actor, "k"));
}

// Pekko v2.0.0 Timers.scala:228-230, 237-238
// "It will compensate the delay for a subsequent message if the sending of previous
//  message was delayed more than specified. In such cases, the actual message interval
//  will differ from the interval passed to the method."
#[test]
fn start_timer_at_fixed_rate_compensates_for_delay_drift() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, _) = spawn_probe_actor(&mut system, &clock);

  actor.tell(Command::StartFixedRate { key: "k", id: 1, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();
  drain_ticks(&system);

  // Simulate a 40ms pause past the first 100ms deadline in a single clock jump.
  clock.advance(Duration::from_millis(140));
  drain_ticks(&system);
  system.run_until_idle();
  let first = take_ticks(&ticks);
  assert_eq!(first, vec![RecordedTick { id: 1, at: Duration::from_millis(140) }]);

  // Next tick must be compensated to fire after 60ms (at t=200ms), not 100ms (t=240ms).
  drive_for(&mut system, &clock, Duration::from_millis(60), TICK);
  let second = take_ticks(&ticks);
  assert_eq!(second, vec![RecordedTick { id: 1, at: Duration::from_millis(200) }]);

  // Subsequent tick resumes the 100ms cadence at t=300ms.
  drive_for(&mut system, &clock, Duration::from_millis(100), TICK);
  let third = take_ticks(&ticks);
  assert_eq!(third, vec![RecordedTick { id: 1, at: Duration::from_millis(300) }]);
}

// Pekko v2.0.0 Timers.scala:232-235, 240-241
// "If the execution is delayed longer than the `interval`, the subsequent message will
//  be sent immediately after the prior one. This also has the consequence that after
//  long garbage collection pauses or other reasons when the JVM was suspended all
//  'missed' messages will be sent when the process wakes up again."
#[test]
fn start_timer_at_fixed_rate_bursts_missed_messages_after_long_pause() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, _) = spawn_probe_actor(&mut system, &clock);

  actor.tell(Command::StartFixedRate { key: "k", id: 1, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();
  drain_ticks(&system);

  // Pause across 3 missed deadlines (100ms, 200ms, 300ms) until t=350ms.
  clock.advance(Duration::from_millis(350));
  drain_ticks(&system);
  system.run_until_idle();

  // Step only 30ms (3 wheel ticks, far less than 2*interval) to observe catch-up burst.
  drive_for(&mut system, &clock, Duration::from_millis(30), TICK);
  let burst = take_ticks(&ticks);
  assert_eq!(burst.len(), 3, "all 3 missed ticks (100, 200, 300ms) must burst upon wake-up; got {burst:?}");

  // By t=400ms (20ms later), the 4th tick arrives on schedule.
  drive_for(&mut system, &clock, Duration::from_millis(20), TICK);
  let fourth = take_ticks(&ticks);
  assert_eq!(fourth, vec![RecordedTick { id: 1, at: Duration::from_millis(400) }]);
}

// Pekko v2.0.0 Timers.scala:244-247
// "Each timer has a key and if a new timer with same key is started the previous is cancelled.
//  It is guaranteed that a message from the previous timer is not received, even if it was
//  already enqueued in the mailbox when the new timer was started."
#[test]
fn start_timer_at_fixed_rate_same_key_replaces_and_discards_enqueued_tick() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, _) = spawn_probe_actor(&mut system, &clock);

  actor.tell(Command::StartFixedRate { key: "k", id: 1, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();

  // Enqueue replacement first, then advance scheduler without draining mailbox so
  // the old timer's Tick(1) lands in the mailbox behind the replacement command.
  actor.tell(Command::StartFixedRate { key: "k", id: 2, interval: Duration::from_millis(100) }, system.dead_letters());
  advance_scheduler_only(&system, &clock, Duration::from_millis(100), TICK);
  system.run_until_idle();

  assert!(take_ticks(&ticks).is_empty(), "already-enqueued tick from superseded fixed-rate timer must be discarded");

  drive_for(&mut system, &clock, Duration::from_millis(100), TICK);
  let recorded = take_ticks(&ticks);
  assert_eq!(recorded.iter().map(|t| t.id).collect::<Vec<_>>(), vec![2]);
}

// Pekko v2.0.0 Timers.scala:251-276
// "In the long run, the frequency of messages will be exactly the reciprocal of the
//  specified `interval` after `initialDelay`."
#[test]
fn start_timer_at_fixed_rate_with_initial_delay_respects_initial_delay_then_interval() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, _) = spawn_probe_actor(&mut system, &clock);

  actor.tell(
    Command::StartFixedRateWithInitial {
      key: "k",
      id: 7,
      initial: Duration::from_millis(50),
      interval: Duration::from_millis(200),
    },
    system.dead_letters(),
  );
  system.run_until_idle();

  drive_for(&mut system, &clock, Duration::from_millis(40), TICK);
  assert!(take_ticks(&ticks).is_empty(), "must not fire before initialDelay");

  drive_for(&mut system, &clock, Duration::from_millis(410), TICK);
  let recorded = take_ticks(&ticks);
  let times: Vec<Duration> = recorded.iter().map(|t| t.at).collect();
  assert_eq!(recorded.iter().map(|t| t.id).collect::<Vec<_>>(), vec![7, 7, 7]);
  assert_eq!(times, vec![Duration::from_millis(50), Duration::from_millis(250), Duration::from_millis(450)]);
}

// Pekko v2.0.0 Timers.scala:255-265, 271-274
// Drift compensation and same-key stale-message discard for `startTimerAtFixedRate`
// with explicit `initialDelay`.
#[test]
fn start_timer_at_fixed_rate_with_initial_delay_compensates_and_replaces_same_key() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, _) = spawn_probe_actor(&mut system, &clock);

  actor.tell(
    Command::StartFixedRateWithInitial {
      key: "k",
      id: 1,
      initial: Duration::from_millis(50),
      interval: Duration::from_millis(100),
    },
    system.dead_letters(),
  );
  system.run_until_idle();
  drain_ticks(&system);

  // Delay past initialDelay (50ms) by 30ms -> first tick fires at t=80ms.
  clock.advance(Duration::from_millis(80));
  drain_ticks(&system);
  system.run_until_idle();
  assert_eq!(take_ticks(&ticks), vec![RecordedTick { id: 1, at: Duration::from_millis(80) }]);

  // Next tick compensates for the 30ms drift and fires at t=150ms (70ms later).
  drive_for(&mut system, &clock, Duration::from_millis(70), TICK);
  assert_eq!(take_ticks(&ticks), vec![RecordedTick { id: 1, at: Duration::from_millis(150) }]);

  // Replace with same key while an old tick is already enqueued.
  actor.tell(
    Command::StartFixedRateWithInitial {
      key: "k",
      id: 2,
      initial: Duration::from_millis(40),
      interval: Duration::from_millis(100),
    },
    system.dead_letters(),
  );
  advance_scheduler_only(&system, &clock, Duration::from_millis(100), TICK);
  system.run_until_idle();
  assert!(take_ticks(&ticks).is_empty(), "stale tick from replaced initial-delay timer must be discarded");

  drive_for(&mut system, &clock, Duration::from_millis(40), TICK);
  assert_eq!(take_ticks(&ticks).iter().map(|t| t.id).collect::<Vec<_>>(), vec![2]);
}

// Pekko v2.0.0 Timers.scala:41-49 and TimerSchedulerImpl.scala:140-143
// Fixed-rate timers are cancelled on restart and stop, and stale ticks from
// the old incarnation are discarded.
#[test]
fn start_timer_at_fixed_rate_cancelled_on_restart_and_stop() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, starts) = spawn_probe_actor(&mut system, &clock);
  assert_eq!(starts.load(Ordering::Acquire), 1);

  actor.tell(Command::StartFixedRate { key: "k", id: 1, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();
  assert!(query_active(&mut system, &actor, "k"), "fixed-rate timer must be active before the crash");

  // Enqueue Crash, then let a fixed-rate tick enqueue behind it before processing.
  actor.tell(Command::Crash, system.dead_letters());
  advance_scheduler_only(&system, &clock, Duration::from_millis(100), TICK);
  system.run_until_idle();

  assert_eq!(starts.load(Ordering::Acquire), 2, "the crash must restart the actor");
  assert!(!query_active(&mut system, &actor, "k"), "fixed-rate timer must be cancelled across restart");
  drive_for(&mut system, &clock, Duration::from_millis(300), TICK);
  assert!(take_ticks(&ticks).is_empty(), "no ticks from pre-restart fixed-rate timer may be delivered");

  // Start again after restart, then stop the actor and verify no further ticks arrive.
  actor.tell(Command::StartFixedRate { key: "k", id: 2, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();
  assert!(query_active(&mut system, &actor, "k"), "the timer started after the restart must be active");
  actor.tell(PoisonPill, system.dead_letters());
  system.run_until_idle();

  drive_for(&mut system, &clock, Duration::from_millis(300), TICK);
  assert!(take_ticks(&ticks).is_empty(), "fixed-rate timer must stop firing after actor stops");
}

// Pekko v2.0.0 Timers.scala:377-380 and TimerSchedulerImpl.scala:126-131
// "Cancel all timers."
#[test]
fn cancel_all_cancels_single_fixed_delay_and_fixed_rate_timers() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, _) = spawn_probe_actor(&mut system, &clock);

  actor.tell(Command::StartSingle { key: "single", id: 1, timeout: Duration::from_millis(100) }, system.dead_letters());
  actor
    .tell(Command::StartFixedDelay { key: "delay", id: 2, delay: Duration::from_millis(100) }, system.dead_letters());
  actor
    .tell(Command::StartFixedRate { key: "rate", id: 3, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();

  assert!(query_active(&mut system, &actor, "single"));
  assert!(query_active(&mut system, &actor, "delay"));
  assert!(query_active(&mut system, &actor, "rate"));

  actor.tell(Command::CancelAll, system.dead_letters());
  system.run_until_idle();

  assert!(!query_active(&mut system, &actor, "single"));
  assert!(!query_active(&mut system, &actor, "delay"));
  assert!(!query_active(&mut system, &actor, "rate"));

  drive_for(&mut system, &clock, Duration::from_millis(400), TICK);
  assert!(take_ticks(&ticks).is_empty(), "no cancelled timer may fire after cancel_all");
}

// Pekko v2.0.0 Timers.scala:377-380 and TimerSchedulerImpl.scala:126-138
// Already-enqueued timer messages for all keys must be discarded after `cancelAll()`.
#[test]
fn cancel_all_discards_already_enqueued_messages_for_all_keys() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, _) = spawn_probe_actor(&mut system, &clock);

  actor.tell(Command::StartSingle { key: "a", id: 1, timeout: Duration::from_millis(100) }, system.dead_letters());
  actor.tell(Command::StartFixedRate { key: "b", id: 2, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();

  // Enqueue CancelAll first, then advance scheduler so both timer envelopes land
  // in the mailbox behind CancelAll before the mailbox is drained.
  actor.tell(Command::CancelAll, system.dead_letters());
  advance_scheduler_only(&system, &clock, Duration::from_millis(100), TICK);
  system.run_until_idle();

  assert!(take_ticks(&ticks).is_empty(), "already-enqueued ticks for all keys must be discarded by cancel_all");
  drive_for(&mut system, &clock, Duration::from_millis(300), TICK);
  assert!(take_ticks(&ticks).is_empty());
}

// Pekko v2.0.0 Timers.scala:377-380 and TimerSchedulerImpl.scala:126-158
// `cancelAll()` is idempotent when empty, and restarting the same key afterwards
// discards stale messages from before `cancelAll()` while delivering new ticks.
#[test]
fn cancel_all_is_idempotent_and_allows_restarting_same_key() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, _) = spawn_probe_actor(&mut system, &clock);

  // Calling cancel_all on an empty scheduler twice must be a no-op.
  actor.tell(Command::CancelAll, system.dead_letters());
  actor.tell(Command::CancelAll, system.dead_letters());
  system.run_until_idle();

  actor.tell(Command::StartFixedRate { key: "k", id: 1, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();

  // Enqueue CancelAll + immediate restart of key "k", then let old Tick(1) enqueue behind it.
  actor.tell(
    Command::CancelAllAndStartFixedRate { key: "k", id: 2, interval: Duration::from_millis(100) },
    system.dead_letters(),
  );
  advance_scheduler_only(&system, &clock, Duration::from_millis(100), TICK);
  system.run_until_idle();

  assert!(take_ticks(&ticks).is_empty(), "pre-cancel_all tick for reused key must be discarded by generation check");
  assert!(query_active(&mut system, &actor, "k"));

  drive_for(&mut system, &clock, Duration::from_millis(100), TICK);
  let recorded = take_ticks(&ticks);
  assert_eq!(recorded.iter().map(|t| t.id).collect::<Vec<_>>(), vec![2]);
}

// Pekko v2.0.0 Timers.scala:249, TimerSchedulerImpl.scala:86-105,
// LightArrayRevolverScheduler.scala:145 (`checkPeriod`):
// A zero interval is rejected (`IllegalArgumentException`) and the prior
// timer for the same key is cancelled before scheduling fails.
#[test]
fn start_timer_at_fixed_rate_zero_interval_rejects_and_cancels_prior() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, starts) = spawn_probe_actor(&mut system, &clock);
  assert_eq!(starts.load(Ordering::Acquire), 1);

  actor.tell(Command::StartFixedRate { key: "k", id: 1, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();
  assert!(query_active(&mut system, &actor, "k"));

  actor.tell(Command::StartFixedRate { key: "k", id: 2, interval: Duration::ZERO }, system.dead_letters());
  system.run_until_idle();

  assert_eq!(starts.load(Ordering::Acquire), 2, "zero interval must fail the actor and trigger supervisor restart");
  assert!(!query_active(&mut system, &actor, "k"));
  drive_for(&mut system, &clock, Duration::from_millis(300), TICK);
  assert!(take_ticks(&ticks).is_empty(), "prior timer must not fire after zero-interval rejection");
}

// Pekko v2.0.0 TimerSchedulerImpl.scala:86-105 and LightArrayRevolverScheduler.scala:145
// (`checkPeriod`): `startTimer` cancels the prior timer for the key before
// scheduling, so the rejection of a zero interval leaves no timer for the key
// in the same incarnation, independent of the cancellation on restart.
#[test]
fn start_timer_at_fixed_rate_zero_interval_rejection_cancels_prior_without_restart() {
  let (mut system, clock) = system_with_clock();
  let (actor, ticks, starts) = spawn_probe_actor(&mut system, &clock);

  actor.tell(Command::StartFixedRate { key: "k", id: 1, interval: Duration::from_millis(100) }, system.dead_letters());
  system.run_until_idle();
  assert!(query_active(&mut system, &actor, "k"));

  let rejected = Arc::new(AtomicBool::new(false));
  let active_after = Arc::new(AtomicBool::new(true));
  actor.tell(
    Command::StartFixedRateKeepingRejection {
      key: "k",
      id: 2,
      interval: Duration::ZERO,
      rejected: Arc::clone(&rejected),
      active_after: Arc::clone(&active_after),
    },
    system.dead_letters(),
  );
  system.run_until_idle();

  assert!(rejected.load(Ordering::Acquire), "a zero interval must be rejected");
  assert!(!active_after.load(Ordering::Acquire), "the rejection must have cancelled the prior timer for the key");
  assert_eq!(starts.load(Ordering::Acquire), 1, "a rejection that the actor handles must not restart the actor");
  drive_for(&mut system, &clock, Duration::from_millis(300), TICK);
  assert!(take_ticks(&ticks).is_empty(), "prior timer must not fire after zero-interval rejection");
}
