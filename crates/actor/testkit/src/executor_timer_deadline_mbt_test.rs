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

//! Replays `specs/executor_timer_deadline.qnt` of the actor crate with
//! `quint-connect` on a real system with a controlled clock and a 10 or 20 ms
//! scheduler tick (#739).
//!
//! The pair of the model is a `Scheduler::schedule_once` task and a receive
//! timeout of an actor, both with the picked delay; the repeating timer is a
//! fixed-rate timer of an `Fsm`. `drive` runs the system until idle, which is
//! one look at the wheel and at the executor's deadlines. `reservePair` runs the
//! receiver to arm the timeout in the actor's mailbox turn, without a look at
//! the wheel. `advance` moves the clock, `replaceClock` installs a new clock at
//! the picked reading, and the other actions call the actor or the scheduler
//! directly, without running.
//!
//! At each `drive`, a member of the pair that has not fired yet must fire
//! exactly when it does in the model, and the deliveries of the repeating timer
//! since it was armed must equal the model's `sent`. After the last step the
//! clock moves 1 ms at a time to check pending deliveries within the probe
//! window. Reservations also compare scheduler admission and the receive
//! timeout's rejection event. The overlapping clock switch pauses a scheduler
//! tick after it samples the old clock.
//!
//! A walk that reserves while the pair is due, or switches the clock during a
//! tick while something is due, ends there: the replay has to run the system at
//! that point, which delivers what the model still counts at a later `drive`.
//! The walk up to there is probed as a whole one is.

use core::{fmt, time::Duration};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::io;
use std::rc::Rc;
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
use quint_connect::runner::{run_test, Config as TestConfig, RunConfig};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Deserializer};

use crate::test_kit_extension::TestTimeFactor;
use crate::tests::{assert_invariant_rejects, pick, MbtMutant, Mutant};

use core::any::Any;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const PROBE_MS: i64 = 200;
const CLOCK_READ_TIMEOUT: Duration = Duration::from_secs(5);

const SPEC: &str = "../bundle/specs/executor_timer_deadline.qnt";
const SEED: &str = "0x777";
const STEPS: usize = 12;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Deadline {
  Refused,
  Accepted(i64),
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reservation {
  scheduler_at: Deadline,
  receive_at: Deadline,
  timed_out: bool,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Pair {
  NoPair,
  Reserved(Reservation),
}

/// Where the wheel holds the repeating timer.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Place {
  AtTick(i64),
  InQueue,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Timer {
  place: Place,
  sent: i64,
}

impl Timer {
  /// The first reading at or after `now` at which a look at the wheel finds it.
  fn found_at(&self, now: i64) -> i64 {
    match self.place {
      | Place::AtTick(at) => at.max(now),
      | Place::InQueue => now,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Repeat {
  Off,
  Armed(Timer),
}

/// The state of the model after a step.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Model {
  now: i64,
  tick: i64,
  pair: Pair,
  repeat: Repeat,
  switched_tick_fired: bool,
}

impl Model {
  /// The deadlines of the pair's scheduler task and receive timeout.
  fn deadlines(&self) -> [Option<i64>; 2] {
    let Pair::Reserved(pair) = self.pair else { return [None, None] };
    [pair.scheduler_at, pair.receive_at].map(|deadline| match deadline {
      | Deadline::Refused => None,
      | Deadline::Accepted(at) => Some(at),
    })
  }

  fn timer(&self) -> Option<Timer> {
    match self.repeat {
      | Repeat::Off => None,
      | Repeat::Armed(timer) => Some(timer),
    }
  }

  /// Which members of the pair have come due.
  fn due(&self) -> [bool; 2] {
    self.deadlines().map(|deadline| deadline.is_some_and(|at| at <= self.now))
  }

  /// Which members of the pair have fired, after a drive.
  fn fired(&self) -> [bool; 2] {
    let timed_out = matches!(self.pair, Pair::Reserved(pair) if pair.timed_out);
    [self.due()[0], timed_out]
  }
}

/// Where a walk of the model first leaves the system.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Departed {
  /// What was accepted when the pair was reserved.
  Reservation,
  /// What the tick that overlaps a clock switch fired.
  SwitchedTick,
  /// The deliveries of the repeating timer at a `drive`.
  Deliveries,
  /// The scheduler task or the receive timeout at a `drive`.
  Pair,
  /// When a pending one happens after the last step.
  ProbedScheduler,
  ProbedReceive,
  ProbedDelivery,
}

#[derive(Clone, Debug)]
struct Departure {
  place: Departed,
  /// The step, its action and what differed.
  detail: String,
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

fn repeating_timer(context: &mut ActorContext<'_>, delivered: Arc<AtomicU64>) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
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
  /// Whether the scheduler and the receive timeout took the last reservation.
  accepted: [bool; 2],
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
    let timer = system.actor_of(Props::with_context(move |context| repeating_timer(context, Arc::clone(&deliveries))));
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
      accepted: [false; 2],
      pair_base: (0, 0),
      timer_base: 0,
    }
  }

  fn direct<M: Any + Send + Sync>(&self, target: &ActorRef, message: M) {
    let _outcome = self.system.downgrade().receive_directly(target, Message::new(message), self.system.dead_letters());
  }

  fn drive_scheduler(&self) {
    for _ in 0..16 {
      if !matches!(self.system.advance_scheduler_tick(), TickOutcome::Advanced) {
        return;
      }
    }
    panic!("the scheduler kept advancing at {} ms", self.now);
  }

  /// Whether the scheduler task and the receive timeout have fired since the
  /// pair was reserved.
  fn pair_fired(&self) -> [bool; 2] {
    [
      self.scheduler_fired.load(Ordering::SeqCst) > self.pair_base.0,
      self.receive_fired.load(Ordering::SeqCst) > self.pair_base.1,
    ]
  }

  fn deliveries(&self) -> u64 {
    self.delivered.load(Ordering::SeqCst) - self.timer_base
  }

  fn reserve_pair(&mut self, delay_ms: i64) {
    if let Some(previous) = self.scheduled.take() {
      let _cancelled = previous.cancel();
    }
    let fired = Arc::clone(&self.scheduler_fired);
    let task = FnSchedulerTask::new(move || {
      fired.fetch_add(1, Ordering::SeqCst);
    });
    let delay = millis(delay_ms);
    self.scheduled =
      match self.system.scheduler().schedule_once(delay, Arc::new(task), self.system.default_task_executor()) {
        | Ok(scheduled) => Some(scheduled),
        | Err(ScheduleError::DelayTooLong(_)) => None,
        | Err(error) => panic!("unexpected scheduler rejection: {error}"),
      };
    let rejections = self.receive_rejected.load(Ordering::SeqCst);
    self.receiver.tell(ReceiveTimeoutSetting::Finite(delay), self.system.dead_letters());
    let system = self.system.downgrade();
    while system.try_run_one() == Some(true) {}
    self.pair_base = (self.scheduler_fired.load(Ordering::SeqCst), self.receive_fired.load(Ordering::SeqCst));
    let receive = self.receive_rejected.load(Ordering::SeqCst) == rejections;
    self.accepted = [self.scheduled.is_some(), receive];
  }

  fn switch_clock_during_tick(&mut self, at: i64) {
    let replacement = ControlledClock::at(at);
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
    self.now = at;
  }

  fn apply(&mut self, step: &Step) -> ReplayResult {
    match step.action_taken.as_str() {
      | "startWheel" => self.drive_scheduler(),
      | "reservePair" => self.reserve_pair(pick(step, "delay")?),
      | "armRepeat" => {
        self.timer_base = self.delivered.load(Ordering::SeqCst);
        self.direct(&self.timer, Arm(pick(step, "period")?));
      },
      | "cancel" => self.direct(&self.timer, CancelTimer),
      | "advance" => {
        let by = pick(step, "by")?;
        self.clock.advance(by);
        self.now += by;
      },
      | "replaceClock" => {
        self.now = pick(step, "at")?;
        self.clock = ControlledClock::at(self.now);
        self.system.set_clock(Arc::new(self.clock.clone()));
      },
      | "switchClockDuringTick" => self.switch_clock_during_tick(pick(step, "at")?),
      | "drive" => self.system.run_until_idle(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  /// Compares the system with the state `model` that `action` led to.
  fn check(&self, action: &str, model: &Model) -> Result<(), (Departed, String)> {
    assert_eq!(self.now, model.now, "the replay follows the model's clock after {action}");
    let fired = self.pair_fired();
    match action {
      | "reservePair" => {
        let expected = model.deadlines().map(|deadline| deadline.is_some());
        if self.accepted != expected {
          return Err((Departed::Reservation, format!("accepted {:?}, the model {expected:?}", self.accepted)));
        }
      },
      | "switchClockDuringTick" if fired[0] != model.switched_tick_fired => {
        return Err((Departed::SwitchedTick, format!("fired {}, the model {}", fired[0], model.switched_tick_fired)));
      },
      | "drive" => {
        if let Some(timer) = model.timer().filter(|timer| self.deliveries() != timer.sent as u64) {
          return Err((Departed::Deliveries, format!("{}, the model sent {}", self.deliveries(), timer.sent)));
        }
        if fired != model.fired() {
          let deadlines = model.deadlines();
          return Err((
            Departed::Pair,
            format!("fired {fired:?} at {} ms, the model's deadlines {deadlines:?}", self.now),
          ));
        }
      },
      | "startWheel" | "armRepeat" | "cancel" | "advance" | "replaceClock" | "switchClockDuringTick" => {},
      | other => panic!("unexpected action `{other}`"),
    }
    Ok(())
  }

  /// Moves the clock 1 ms at a time and checks when what is still pending
  /// after `last` happens.
  fn probe(mut self, last: &Model) -> Result<(), (Departed, String)> {
    let start = last.now;
    let end = start + PROBE_MS;
    let done = self.pair_fired();
    let [scheduler, receive] = last.deadlines();
    let expected = [
      (Departed::ProbedScheduler, scheduler.filter(|_| !done[0])),
      (Departed::ProbedReceive, receive.filter(|_| !done[1])),
      (Departed::ProbedDelivery, last.timer().map(|timer| timer.found_at(start))),
    ];
    let before = self.deliveries();
    let mut seen = [None; 3];
    for t in start..=end {
      if t > start {
        self.clock.advance(1);
        self.now = t;
      }
      self.system.run_until_idle();
      let [scheduler, receive] = self.pair_fired();
      for (seen, happened) in seen.iter_mut().zip([scheduler, receive, self.deliveries() > before]) {
        if happened {
          seen.get_or_insert(t);
        }
      }
    }
    for ((place, at), seen) in expected.into_iter().zip(seen) {
      let Some(at) = at.map(|at| at.max(start)) else { continue };
      if seen != (at <= end).then_some(at) {
        return Err((place, format!("at {seen:?} ms, the model's {at} ms")));
      }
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

/// The walks of one replay, each compared with a system of its own.
#[derive(Default)]
struct Walks {
  /// The system and the model's last state, until the walk ends.
  current: Option<(World, Model)>,
  step: usize,
  action: String,
  started: usize,
  /// The walks that ended early because something was due.
  cut_short: usize,
  /// The actions whose outcome was compared.
  compared: BTreeSet<String>,
  /// The first departure of each walk that has one.
  departures: Vec<Departure>,
}

impl Walks {
  fn depart(&mut self, action: &str, (place, detail): (Departed, String)) {
    self.departures.push(Departure { place, detail: format!("step {} ({action}): {detail}", self.step) });
  }

  /// Probes the walk that ends here, if it has not left the model.
  fn end(&mut self) {
    if let Some((world, last)) = self.current.take() {
      if let Err(departure) = world.probe(&last) {
        self.depart("probe", departure);
      }
    }
  }

  fn apply(&mut self, step: &Step) -> ReplayResult {
    self.action.clone_from(&step.action_taken);
    if self.action.starts_with("init") {
      self.end();
      self.started += 1;
      self.step = 0;
      return Ok(());
    }
    self.step += 1;
    let runs_what_is_due = self.current.as_ref().is_some_and(|(world, model)| {
      let pair_due = model.due().into_iter().zip(world.pair_fired()).any(|(due, fired)| due && !fired);
      let timer_due = model.timer().is_some_and(|timer| timer.found_at(model.now) == model.now);
      match self.action.as_str() {
        | "reservePair" => pair_due,
        | "switchClockDuringTick" => pair_due || timer_due,
        | _ => false,
      }
    });
    if runs_what_is_due {
      self.cut_short += 1;
      self.end();
    }
    match &mut self.current {
      | Some((world, _)) => world.apply(step),
      | None => Ok(()),
    }
  }

  fn compare(&mut self, model: &Model) {
    if self.action.starts_with("init") {
      self.current = Some((World::new(millis(model.tick)), *model));
      return;
    }
    let Some((world, last)) = &mut self.current else { return };
    *last = *model;
    let outcome = world.check(&self.action, model);
    self.compared.insert(self.action.clone());
    if let Err(departure) = outcome {
      self.current = None;
      let action = self.action.clone();
      self.depart(&action, departure);
    }
  }
}

struct DeadlineDriver(Rc<RefCell<Walks>>);

/// The model's state, or the walks that compare themselves with it.
enum Compared {
  Model(Model),
  Walks(Rc<RefCell<Walks>>),
}

impl fmt::Debug for Compared {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Model(model) => model.fmt(f),
      | Self::Walks(walks) => walks.borrow().departures.fmt(f),
    }
  }
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    #[derive(Deserialize)]
    struct Vars {
      s: Model,
    }
    Vars::deserialize(deserializer).map(|vars| Self::Model(vars.s))
  }
}

impl PartialEq for Compared {
  /// Notes a departure and lets the replay go on with the next walk.
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      | (Self::Model(model), Self::Walks(walks)) | (Self::Walks(walks), Self::Model(model)) => {
        walks.borrow_mut().compare(model);
        true
      },
      | _ => false,
    }
  }
}

impl State<DeadlineDriver> for Compared {
  fn from_driver(driver: &DeadlineDriver) -> ReplayResult<Self> {
    Ok(Self::Walks(Rc::clone(&driver.0)))
  }
}

impl Driver for DeadlineDriver {
  type State = Compared;

  fn step(&mut self, step: &Step) -> ReplayResult {
    self.0.borrow_mut().apply(step)
  }

  fn config() -> Config {
    Config::default()
  }
}

/// Replays `samples` walks of `spec` from `init` with `step`.
fn replay(name: &str, spec: &str, (init, step): (&str, &str), samples: usize) -> Walks {
  let walks = Rc::new(RefCell::new(Walks::default()));
  let config = TestConfig {
    test_name: name.to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: None,
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(STEPS),
      seed: SEED.to_owned(),
    },
  };
  run_test(DeadlineDriver(Rc::clone(&walks)), config)
    .unwrap_or_else(|error| panic!("{name} stopped the replay: {error:#}"));
  walks.borrow_mut().end();
  let walks = walks.take();
  assert_eq!(walks.started, samples, "{name}: every walk is replayed");
  walks
}

/// The walks of the whole model.
const ANY: (&str, &str) = ("init", "step");
/// The walks of the repeating timer alone.
const REPEATS: (&str, &str) = ("init", "repeatStep");
/// The walks that only reserve at the longest delay of a 20 ms tick, and past it.
const LIMITS: (&str, &str) = ("initSlowTick", "limitStep");
/// The walks that switch the clock while the pair is pending.
const SWITCHES: (&str, &str) = ("init", "switchStep");

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn executor_timer_deadline_matches_quint_spec() {
  let mut compared = BTreeSet::new();
  for (walk, samples, whole) in [(ANY, 120, 40), (REPEATS, 40, 40), (LIMITS, 10, 10), (SWITCHES, 20, 5)] {
    let walks = replay(walk.1, SPEC, walk, samples);
    assert!(walks.departures.is_empty(), "the system left the model of {}: {:#?}", walk.1, walks.departures);
    let left = walks.started - walks.cut_short;
    assert!(left >= whole, "{}: only {left} walks ran to their end", walk.1);
    compared.extend(walks.compared);
  }
  let actions =
    ["advance", "armRepeat", "cancel", "drive", "replaceClock", "reservePair", "startWheel", "switchClockDuringTick"];
  assert_eq!(compared.into_iter().collect::<Vec<_>>(), actions);
}

struct Broken {
  name: &'static str,
  from: &'static str,
  to: &'static str,
  walk: (&'static str, &'static str),
  samples: usize,
  /// Where its walks may first leave the system.
  places: &'static [Departed],
}

const BROKEN: &[Broken] = &[
  // The receive timeout takes its own phase instead of the wheel's.
  Broken {
    name: "receive_own_phase",
    from: "reservePairWith(delay, NoDefect)",
    to: "reservePairWith(delay, ReceiveHasItsOwnPhase)",
    walk: ANY,
    samples: 240,
    places: &[Departed::Pair, Departed::ProbedReceive],
  },
  // A timer with less than a tick left waits for the next tick, instead of the
  // next look at the wheel.
  Broken {
    name: "rest_rounded_up",
    from: "driveWith(NoDefect)",
    to: "driveWith(RoundsTheRestUp)",
    walk: REPEATS,
    samples: 40,
    places: &[Departed::Deliveries, Departed::ProbedDelivery],
  },
  // The next occurrence drifts with the reading instead of the nominal grid.
  Broken {
    name: "drifting_occurrence",
    from: "driveWith(NoDefect)",
    to: "driveWith(DriftsWithTheClock)",
    walk: REPEATS,
    samples: 40,
    places: &[Departed::Deliveries, Departed::ProbedDelivery],
  },
  // The receive timeout is not rounded up to the tick.
  Broken {
    name: "unrounded_receive_timeout",
    from: "val receiveAt = wheelDeadline(receiveOrigin, s.now, delay, s.tick)",
    to: "val receiveAt = s.now + delay",
    walk: ANY,
    samples: 240,
    places: &[Departed::Pair, Departed::ProbedReceive],
  },
  // The overlapping tick judges the moved deadline by the old clock.
  Broken {
    name: "stale_clock_reading",
    from: "switchClockDuringTickWith(at, NoDefect)",
    to: "switchClockDuringTickWith(at, ReadsTheOldClock)",
    walk: SWITCHES,
    samples: 40,
    places: &[Departed::SwitchedTick],
  },
  // A reservation leaves the floor of the deadlines where it was, so the
  // executor's look at the deadline finds nothing (#2322).
  Broken {
    name: "stale_floor",
    from: "reservePairWith(delay, NoDefect)",
    to: "reservePairWith(delay, KeepsTheFloor)",
    walk: ANY,
    samples: 240,
    places: &[Departed::Pair],
  },
  // The receive timeout takes a delay that the wheel refuses.
  Broken {
    name: "unbounded_receive_timeout",
    from: "val receive = if (fitsOnWheel(delay, s.tick)) Accepted(receiveAt) else Refused",
    to: "val receive = Accepted(receiveAt)",
    walk: LIMITS,
    samples: 10,
    places: &[Departed::Reservation],
  },
  // The longest delay ignores the configured tick.
  Broken {
    name: "default_tick_limit",
    from: "pure def fitsOnWheel(delay: int, tick: int): bool = rounded(delay, tick) <= MaxTicks * tick",
    to: "pure def fitsOnWheel(delay: int, tick: int): bool = rounded(delay, DefaultTick) <= MaxTicks * DefaultTick",
    walk: LIMITS,
    samples: 10,
    places: &[Departed::Reservation],
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn executor_timer_deadline_rejects_each_mutant() {
  for &Broken { name, from, to, walk, samples, places } in BROKEN {
    let mutant = Mutant::new(name, SPEC, from, to);
    let walks = replay(name, mutant.spec(), walk, samples);
    assert!(!walks.departures.is_empty(), "{name}: the system follows the mutant");
    for Departure { place, detail } in &walks.departures {
      assert!(places.contains(place), "{name} left the system in another place, {place:?}: {detail}");
    }
  }
}

/// The mutants of rules that the invariant of the specification states.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn the_invariant_rejects_the_broken_rules() {
  for (name, at) in [
    ("receive_own_phase", "reservePair"),
    ("rest_rounded_up", "drive"),
    ("drifting_occurrence", "drive"),
    ("stale_floor", "reservePair"),
  ] {
    let &Broken { name, from, to, .. } =
      BROKEN.iter().find(|broken| broken.name == name).expect("the broken rule is listed");
    let mutant = MbtMutant::<()> { name, from, to, at, differs: |(), ()| false };
    assert_invariant_rejects(SPEC, SEED, STEPS, &mutant);
  }
}
