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

// Replays `specs/executor_timer_deadline.qnt` traces from the fixed fixture
// `executor_timer_deadline_traces.json` (written by
// scripts/executor_timer_deadline_traces.py) on a real system with a
// controlled clock and a 10 or 20 ms scheduler tick.
//
// The pair of the model is a `Scheduler::schedule_once` task and a receive
// timeout of an actor, both with the picked delay; the short timer is a
// fixed-rate timer of an `Fsm`. `poll` runs the system: it drives the
// scheduler at the current reading and runs until idle. `reservePair` runs it
// too, to arm the receive timeout in the actor's mailbox turn; the generator
// leaves out the traces that reserve while something is due. `advance` moves the
// clock, `replaceClock` installs a new clock at the picked reading, and the
// other actions call the actor or the scheduler directly, without running;
// `reservePair` also drives the scheduler at once, so that the wheel takes
// the task at the reading it was reserved at.
//
// At each `poll`, a member of the pair that has not fired yet must fire
// exactly when the model's deadline is at or before `now`, and the deliveries
// of the short timer since it was armed must equal the model's `sent`. After
// the last step the clock moves 1 ms at a time to check pending deliveries
// within the probe window. Reservations also compare scheduler admission
// and the receive timeout's rejection event. The overlapping clock switch
// pauses a scheduler tick after it samples the old clock.
//
// The system must also reject every mutant trace in the fixture.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::logging::{Error as LogError, LogEvent};
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::{Cancellable, FnSchedulerTask, ScheduleError};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::Clock;
use serde::Deserialize;

use core::any::Any;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const PROBE_MS: i64 = 200;
const CLOCK_READ_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, Deserialize)]
struct Step {
  /// The action.
  a: String,
  /// Input in milliseconds (0 when the action has no input).
  p: i64,
  /// The model's `now`.
  n: i64,
  /// The pair's scheduler and receive deadlines, -1 if absent or refused.
  s: i64,
  r: i64,
  /// The short timer's deadline and `sent`, -1 without a timer.
  d: i64,
  c: i64,
  switched_tick_fired: Option<bool>,
}

type Trace = Vec<Step>;

#[derive(Deserialize)]
struct Traces {
  spec: Vec<Trace>,
  receive_own_phase: Vec<Trace>,
  same_reading_again: Vec<Trace>,
  drifting_occurrence: Vec<Trace>,
  unrounded_receive_timeout: Vec<Trace>,
  stale_clock_reading: Vec<Trace>,
  stale_floor: Vec<Trace>,
  unbounded_receive_timeout: Vec<Trace>,
  default_tick_limit: Vec<Trace>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("executor_timer_deadline_traces.json")).expect("decode the timer deadline traces")
}

#[derive(Clone)]
struct ControlledClock(Arc<ClockState>);

struct ClockState {
  nanos: AtomicU64,
  pause: Mutex<Option<ClockReadPause>>,
}

struct ClockReadPause {
  captured: mpsc::Sender<Duration>,
  resume: mpsc::Receiver<()>,
}

impl ControlledClock {
  fn at(ms: i64) -> Self {
    Self(Arc::new(ClockState { nanos: AtomicU64::new(millis(ms).as_nanos() as u64), pause: Mutex::new(None) }))
  }

  fn advance(&self, ms: i64) {
    self.0.nanos.fetch_add(millis(ms).as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ControlledClock {
  fn monotonic(&self) -> Duration {
    let now = Duration::from_nanos(self.0.nanos.load(Ordering::SeqCst));
    let pause = self.0.pause.lock().expect("lock clock pause").take();
    if let Some(pause) = pause {
      pause.captured.send(now).expect("capture the old clock reading");
      pause
        .resume
        .recv_timeout(TestTimeFactor::from_env().dilated(CLOCK_READ_TIMEOUT))
        .expect("resume the sampled tick");
    }
    now
  }
}

fn millis(ms: i64) -> Duration {
  Duration::from_millis(u64::try_from(ms).expect("a reading at or after zero"))
}

/// Sets a receive timeout when told to, and counts the timeouts it receives.
struct ReceiveTimeoutCounter {
  fired: Arc<AtomicU64>,
}

impl Actor for ReceiveTimeoutCounter {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(&setting) = message.downcast_ref::<ReceiveTimeoutSetting>() {
      context.set_receive_timeout(setting);
    } else if message.is::<ReceiveTimeout>() {
      self.fired.fetch_add(1, Ordering::SeqCst);
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
    };
    Ok(())
  }
}

#[derive(Clone, Copy)]
struct Arm(u64);
#[derive(Clone, Copy)]
struct CancelTimer;
#[derive(Clone, Copy)]
struct Fire;

fn short_timer(delivered: Arc<AtomicU64>) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new();
  fsm.start_with(0, ());
  fsm.when(0, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, message: &Message, _: &()| {
    if let Some(&Arm(period)) = message.downcast_ref::<Arm>() {
      view.start_timer_at_fixed_rate("repeat", Message::new(Fire), Duration::from_millis(period));
    } else if message.is::<CancelTimer>() {
      view.cancel_timer("repeat");
    } else if message.is::<Fire>() {
      delivered.fetch_add(1, Ordering::SeqCst);
    } else {
      return None;
    }
    Some(FsmState::stay())
  });
  fsm
}

struct World {
  system: ActorSystem,
  clock: ControlledClock,
  now: i64,
  receiver: ActorRef,
  timer: ActorRef,
  receive_fired: Arc<AtomicU64>,
  receive_rejected: Arc<AtomicU64>,
  scheduler_fired: Arc<AtomicU64>,
  delivered: Arc<AtomicU64>,
  scheduled: Option<Arc<dyn Cancellable>>,
  /// The counts when the pair was reserved and when the timer was armed.
  pair_base: (u64, u64),
  timer_base: u64,
}

impl World {
  fn new(tick: Duration) -> Self {
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(tick));
    let mut system = ActorSystem::with_setup("ExecutorTimerDeadlineMbt", Arc::new(ChannelBoundary::new()), setup);
    let clock = ControlledClock::at(0);
    system.set_clock(Arc::new(clock.clone()));
    let receive_fired = Arc::new(AtomicU64::new(0));
    let fired = Arc::clone(&receive_fired);
    let receiver = system.actor_of(Props::new(move || ReceiveTimeoutCounter { fired: Arc::clone(&fired) }));
    let delivered = Arc::new(AtomicU64::new(0));
    let deliveries = Arc::clone(&delivered);
    let timer = system.actor_of(Props::new(move || short_timer(Arc::clone(&deliveries))));
    let receive_rejected = Arc::new(AtomicU64::new(0));
    let rejected = Arc::clone(&receive_rejected);
    let listener = system.function_ref("reservation-errors", move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<LogError>().is_some_and(|error| error.cause_name() == Some("IllegalArgumentException"))
      {
        rejected.fetch_add(1, Ordering::SeqCst);
      }
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<LogError>());
    system.run_until_idle();
    Self {
      system,
      clock,
      now: 0,
      receiver,
      timer,
      receive_fired,
      receive_rejected,
      scheduler_fired: Arc::new(AtomicU64::new(0)),
      delivered,
      scheduled: None,
      pair_base: (0, 0),
      timer_base: 0,
    }
  }

  fn direct<M: Any + Send + Sync>(&self, target: &ActorRef, message: M) {
    let _outcome = self.system.downgrade().receive_directly(target, Message::new(message), self.system.dead_letters());
  }

  fn drive_scheduler(&self) -> Result<(), String> {
    for _ in 0..16 {
      if !matches!(self.system.advance_scheduler_tick(), TickOutcome::Advanced) {
        return Ok(());
      }
    }
    Err(format!("the scheduler kept advancing at {} ms", self.now))
  }

  fn run(&mut self) -> Result<(), String> {
    self.drive_scheduler()?;
    self.system.run_until_idle();
    Ok(())
  }

  /// Whether the scheduler task and the receive timeout have fired since the
  /// pair was reserved.
  fn pair_fired(&self) -> (bool, bool) {
    (
      self.scheduler_fired.load(Ordering::SeqCst) > self.pair_base.0,
      self.receive_fired.load(Ordering::SeqCst) > self.pair_base.1,
    )
  }

  fn deliveries(&self) -> u64 {
    self.delivered.load(Ordering::SeqCst) - self.timer_base
  }

  fn reserve_pair(&mut self, step: &Step) -> Result<(), String> {
    if let Some(previous) = self.scheduled.take() {
      let _cancelled = previous.cancel();
    }
    let fired = Arc::clone(&self.scheduler_fired);
    let task = FnSchedulerTask::new(move || {
      fired.fetch_add(1, Ordering::SeqCst);
    });
    let delay = millis(step.p);
    self.scheduled =
      match self.system.scheduler().schedule_once(delay, Arc::new(task), self.system.default_task_executor()) {
        | Ok(scheduled) => Some(scheduled),
        | Err(ScheduleError::DelayTooLong(_)) => None,
        | Err(error) => panic!("unexpected scheduler rejection: {error}"),
      };
    // Driving the wheel now assigns the scheduler task to a bucket at the reservation reading.
    self.drive_scheduler()?;
    let rejections = self.receive_rejected.load(Ordering::SeqCst);
    self.receiver.tell(ReceiveTimeoutSetting::Finite(delay), self.system.dead_letters());
    self.system.run_until_idle();
    self.pair_base = (self.scheduler_fired.load(Ordering::SeqCst), self.receive_fired.load(Ordering::SeqCst));
    let scheduler = self.scheduled.is_some();
    let receive = self.receive_rejected.load(Ordering::SeqCst) == rejections;
    if scheduler != (step.s >= 0) || receive != (step.r >= 0) {
      return Err(format!(
        "reservation of {} ms: accepted (scheduler {scheduler}, receive {receive}), the model's deadlines {} and {}",
        step.p, step.s, step.r
      ));
    }
    Ok(())
  }

  fn switch_clock_during_tick(&mut self, step: &Step) -> Result<(), String> {
    let replacement = ControlledClock::at(step.p);
    let system = &self.system;
    let old_clock = &self.clock;
    thread::scope(|scope| {
      let (captured, reading) = mpsc::channel();
      let (resume, wait) = mpsc::channel();
      let tick = scope.spawn(move || {
        *old_clock.0.pause.lock().expect("arm clock pause") = Some(ClockReadPause { captured, resume: wait });
        system.advance_scheduler_tick()
      });
      assert_eq!(
        reading
          .recv_timeout(TestTimeFactor::from_env().dilated(CLOCK_READ_TIMEOUT))
          .expect("the tick must sample the old clock"),
        millis(self.now)
      );
      system.set_clock(Arc::new(replacement.clone()));
      resume.send(()).expect("release the old clock read");
      tick.join().expect("join the overlapping tick");
    });
    self.clock = replacement;
    self.now = step.p;
    let fired = self.pair_fired().0;
    let expected = step.switched_tick_fired.expect("the model records whether the overlapping tick fired");
    if fired != expected {
      return Err(format!("clock switch tick: scheduler fired={fired}, the model expected {expected}"));
    }
    Ok(())
  }

  fn apply(&mut self, step: &Step) -> Result<(), String> {
    match step.a.as_str() {
      | "init" | "initWithTick" => {},
      | "startWheel" => self.drive_scheduler()?,
      | "reservePair" => self.reserve_pair(step)?,
      | "armShort" => {
        self.timer_base = self.delivered.load(Ordering::SeqCst);
        self.direct(&self.timer, Arm(u64::try_from(step.p).map_err(|error| error.to_string())?));
      },
      | "cancel" => self.direct(&self.timer, CancelTimer),
      | "advance" => {
        self.clock.advance(step.p);
        self.now += step.p;
      },
      | "replaceClock" => {
        self.clock = ControlledClock::at(step.p);
        self.system.set_clock(Arc::new(self.clock.clone()));
        self.now = step.p;
      },
      | "switchClockDuringTick" => self.switch_clock_during_tick(step)?,
      | "poll" => self.run()?,
      | other => return Err(format!("unexpected action `{other}`")),
    }
    Ok(())
  }
}

impl Drop for World {
  fn drop(&mut self) {
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

/// Replays one trace and answers the first place the system departs from it.
fn replay(trace: &[Step]) -> Result<(), String> {
  let first = trace.first().ok_or("an empty trace")?;
  let tick = match first.a.as_str() {
    | "init" => SchedulerSettings::DEFAULT_TICK_DURATION,
    | "initWithTick" => millis(first.p),
    | other => return Err(format!("unexpected initial action `{other}`")),
  };
  let mut world = World::new(tick);
  for (k, step) in trace.iter().enumerate() {
    world.apply(step)?;
    if world.now != step.n {
      return Err(format!("step {k}: the replay is at {} ms, the model at {} ms", world.now, step.n));
    }
    if step.a != "poll" {
      continue;
    }
    if step.c >= 0 && world.deliveries() != step.c as u64 {
      return Err(format!("step {k}: {} deliveries, the model sent {}", world.deliveries(), step.c));
    }
    let (scheduler, receive) = world.pair_fired();
    if scheduler != (0..=step.n).contains(&step.s) || receive != (0..=step.n).contains(&step.r) {
      return Err(format!(
        "step {k} at {} ms: fired (scheduler {scheduler}, receive {receive}), the model's deadlines {} and {}",
        step.n, step.s, step.r
      ));
    }
  }
  probe(&mut world, trace.last().ok_or("an empty trace")?)
}

/// Moves the clock 1 ms at a time and checks when what is still pending happens.
fn probe(world: &mut World, last: &Step) -> Result<(), String> {
  let start = last.n;
  let (scheduler_done, receive_done) = world.pair_fired();
  let mut expected = Vec::new();
  if last.s >= 0 && !scheduler_done {
    expected.push(("scheduler", last.s.max(start)));
  }
  if last.r >= 0 && !receive_done {
    expected.push(("receive", last.r.max(start)));
  }
  if last.d >= 0 {
    expected.push(("delivery", last.d.max(start)));
  }
  let before = world.deliveries();
  let mut seen: Vec<(&str, i64)> = Vec::new();
  let end = start + PROBE_MS;
  for t in start..=end {
    if t > start {
      world.clock.advance(1);
      world.now = t;
    }
    world.run()?;
    let (scheduler, receive) = world.pair_fired();
    for (name, happened) in [("scheduler", scheduler), ("receive", receive), ("delivery", world.deliveries() > before)]
    {
      if happened && !seen.iter().any(|(seen_name, _)| *seen_name == name) {
        seen.push((name, t));
      }
    }
  }
  for (name, at) in expected {
    let observed = seen.iter().find(|(seen_name, _)| *seen_name == name).map(|(_, t)| *t);
    if observed != (at <= end).then_some(at) {
      return Err(format!("probe: {name} at {observed:?} ms, the model's {at} ms"));
    }
  }
  Ok(())
}

#[test]
fn executor_timer_deadline_replays_the_spec_traces() {
  for (index, trace) in traces().spec.iter().enumerate() {
    if let Err(departure) = replay(trace) {
      panic!("spec trace {index}: {departure}");
    }
  }
}

#[test]
fn executor_timer_deadline_rejects_each_mutant() {
  let traces = traces();
  for (name, set, expected) in [
    ("receive_own_phase", traces.receive_own_phase, None),
    ("same_reading_again", traces.same_reading_again, None),
    ("drifting_occurrence", traces.drifting_occurrence, None),
    ("unrounded_receive_timeout", traces.unrounded_receive_timeout, Some("probe: receive")),
    ("stale_clock_reading", traces.stale_clock_reading, Some("clock switch tick:")),
    ("stale_floor", traces.stale_floor, None),
    ("unbounded_receive_timeout", traces.unbounded_receive_timeout, Some("reservation of ")),
    ("default_tick_limit", traces.default_tick_limit, Some("reservation of ")),
  ] {
    assert!(!set.is_empty(), "{name}: the fixture holds traces of the mutant");
    for (index, trace) in set.iter().enumerate() {
      let Err(departure) = replay(trace) else { panic!("{name} trace {index}: the system follows the mutant") };
      if let Some(prefix) = expected {
        assert!(departure.starts_with(prefix), "{name} trace {index}: {departure}");
      }
    }
  }
}
