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

use fraktor_actor_kernel::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use crate::support::SplitMix64;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;

#[derive(Clone, Default)]
struct ManualClock(Arc<AtomicU64>);
impl ManualClock {
  fn now(&self) -> u64 {
    self.0.load(Ordering::SeqCst)
  }

  fn advance(&self, ms: u64) {
    self.0.fetch_add(ms, Ordering::SeqCst);
  }
}
impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.now())
  }
}

type Trace = Arc<Mutex<Vec<(u64, u32)>>>;
struct World {
  system: ActorSystem,
  clock: ManualClock,
  actor: ActorRef,
  trace: Trace,
  dead: Arc<AtomicU64>,
}
impl World {
  fn new(factory: impl Fn(&mut ActorContext<'_>, ManualClock, Trace) -> Fsm<u8, ()> + Send + Sync + 'static) -> Self {
    let clock = ManualClock::default();
    let trace = Trace::default();
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(Arc::new(clock.clone())))
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      "Timing",
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let (c, t) = (clock.clone(), trace.clone());
    let actor = system.actor_of(Props::with_context(move |context| factory(context, c.clone(), t.clone())));
    let dead = Arc::<AtomicU64>::default();
    let count = dead.clone();
    let sink = system.function_ref("sink", move |_: Option<&ActorRef>, msg: Message| {
      if msg.is::<DeadLetter>() {
        count.fetch_add(1, Ordering::SeqCst);
      }
    });
    system.event_stream().subscribe(Some(sink), EventClass::of::<DeadLetter>());
    system.run_until_idle();
    Self { system, actor, clock, trace, dead }
  }

  fn queue(&self, cmd: impl Send + Sync + 'static) {
    self.actor.tell(cmd, self.system.dead_letters());
  }

  fn advance(&mut self, ms: u64) {
    self.clock.advance(ms);
    self.system.run_until_idle();
  }
}

const NAMES: [&str; 4] = ["*", "", "時計", "regular"];
#[derive(Clone, Copy, Debug, PartialEq)]
enum Mode {
  Single,
  Delay,
  Rate,
}
#[derive(Clone, Copy, Debug)]
enum TimerOp {
  Start(usize, Mode, u64, u32),
  Cancel(usize),
  Crash,
  Ping,
}

fn timers(context: &mut ActorContext<'_>, clock: ManualClock, trace: Trace) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, ());
  fsm.when(0, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
    if let Some(&op) = msg.downcast_ref::<TimerOp>() {
      match op {
        | TimerOp::Start(slot, mode, delay, id) => {
          let payload = Message::new(id);
          let delay = Duration::from_millis(delay);
          match mode {
            | Mode::Single => view.start_single_timer(NAMES[slot], payload, delay)?,
            | Mode::Delay => view.start_timer_with_fixed_delay(NAMES[slot], payload, delay)?,
            | Mode::Rate => view.start_timer_at_fixed_rate(NAMES[slot], payload, delay)?,
          }
          if !view.is_timer_active(NAMES[slot]) {
            trace.lock().unwrap().push((clock.now(), u32::MAX));
          }
        },
        | TimerOp::Cancel(slot) => {
          view.cancel_timer(NAMES[slot]);
          if view.is_timer_active(NAMES[slot]) {
            trace.lock().unwrap().push((clock.now(), u32::MAX));
          }
        },
        | TimerOp::Crash => panic!("restart"),
        | TimerOp::Ping => {},
      }
    } else if let Some(&id) = msg.downcast_ref::<u32>() {
      trace.lock().unwrap().push((clock.now(), id));
    }
    Ok(Some(FsmState::stay()))
  });
  fsm
}

const DEFAULT_TICK_MS: u64 = 10;

fn wheel_deadline_ms(origin: &mut Option<u64>, at: u64, delay: u64) -> u64 {
  let start = *origin.get_or_insert(at);
  if delay == 0 {
    return at;
  }
  let ticks = delay.div_ceil(DEFAULT_TICK_MS);
  let elapsed = at - start;
  let base_tick = elapsed.div_ceil(DEFAULT_TICK_MS);
  start + (base_tick + ticks) * DEFAULT_TICK_MS
}

/// When the wheel runs a timer next. With less than a tick left it waits for the
/// next look at the wheel's queue, which comes after the ticks of a drive
/// (`nextTick` 331-369 and `checkQueue` 285-305 of
/// `LightArrayRevolverScheduler.scala`).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Next {
  Tick(u64),
  Look,
}

#[derive(Clone, Copy)]
struct Reservation {
  next: Next,
  expected_run: u64,
  seq: usize,
  period: u64,
  mode: Mode,
  id: u32,
}

/// The timers of the machine as tasks of the wheel, one for each name.
#[derive(Default)]
struct Wheel {
  rows: [Option<Reservation>; 4],
  origin: Option<u64>,
  seq: usize,
}

impl Wheel {
  fn tick_after(&mut self, now: u64, delay: u64) -> Next {
    Next::Tick(wheel_deadline_ms(&mut self.origin, now, delay))
  }

  fn start(&mut self, slot: usize, mode: Mode, now: u64, period: u64, id: u32) {
    self.seq += 1;
    let next = self.tick_after(now, period);
    self.rows[slot] = Some(Reservation { next, expected_run: now + period, seq: self.seq, period, mode, id });
  }

  fn first(&self, waits: impl Fn(&Reservation) -> bool) -> Option<(usize, Reservation)> {
    let rows = self.rows.iter().enumerate().filter_map(|(slot, row)| row.map(|row| (slot, row)));
    rows.filter(|(_, row)| waits(row)).min_by_key(|(_, row)| (row.next, row.seq))
  }

  /// Runs a timer at `now`. A fixed rate cuts the time that is left down to whole
  /// ticks (`LightArrayRevolverScheduler.scala:143-170, 223-240`).
  fn run(&mut self, slot: usize, row: Reservation, now: u64) -> (usize, u32) {
    self.seq += 1;
    let expected_run = row.expected_run + row.period;
    let ticks_left = expected_run.saturating_sub(now) / DEFAULT_TICK_MS;
    let next = match row.mode {
      | Mode::Single => None,
      | Mode::Delay => Some(self.tick_after(now, row.period)),
      | Mode::Rate if ticks_left == 0 => Some(Next::Look),
      | Mode::Rate => Some(self.tick_after(now, ticks_left * DEFAULT_TICK_MS)),
    };
    self.rows[slot] = next.map(|next| Reservation { next, expected_run, seq: self.seq, ..row });
    (slot, row.id)
  }

  /// Returns the timers whose message a drive at `now` sends, in that order.
  fn drive(&mut self, now: u64) -> Vec<(usize, u32)> {
    let mut sent = Vec::new();
    while let Some((slot, row)) = self.first(|row| matches!(row.next, Next::Tick(due) if due <= now)) {
      sent.push(self.run(slot, row, now));
    }
    let looked = self.seq;
    while let Some((slot, row)) = self.first(|row| row.next == Next::Look && row.seq <= looked) {
      sent.push(self.run(slot, row, now));
    }
    sent
  }
}

#[test]
fn named_timer_deliveries_follow_due_time_then_reservation_order() {
  for seed in 1..=16 {
    let mut rng = SplitMix64::new(seed);
    let mut world = World::new(timers);
    let mut wheel = Wheel::default();
    let mut expected = Vec::new();
    for step in 0..128 {
      let slot = rng.below(4) as usize;
      let delay = [1, 3, 10, 100, 10000][rng.below(5) as usize];
      let op = match rng.below(10) {
        | 0 => TimerOp::Crash,
        | 1..=2 => TimerOp::Cancel(slot),
        | 3..=4 => TimerOp::Ping,
        | n => TimerOp::Start(slot, [Mode::Single, Mode::Delay, Mode::Rate][n as usize % 3], delay, step),
      };
      let now = world.clock.now();
      world.queue(op);
      world.advance(0);
      // The drive sends its messages behind `op`, so those of a timer that `op`
      // ends do not count any more.
      let sent = wheel.drive(now);
      match op {
        | TimerOp::Crash => wheel.rows.fill(None),
        | TimerOp::Cancel(slot) => wheel.rows[slot] = None,
        | TimerOp::Start(slot, mode, period, id) => wheel.start(slot, mode, now, period, id),
        | TimerOp::Ping => {},
      }
      let active = |&(slot, id): &(usize, u32)| wheel.rows[slot].is_some_and(|row| row.id == id);
      expected.extend(sent.into_iter().filter(active).map(|(_, id)| (now, id)));

      let by = rng.below(12);
      expected.extend(wheel.drive(now + by).into_iter().map(|(_, id)| (now + by, id)));
      world.advance(by);
      assert_eq!(*world.trace.lock().unwrap(), expected, "seed {seed} step {step} {op:?}");
    }
    // Drive the final due tick at `now` before stopping the machine via `/user`.
    let now = world.clock.now();
    expected.extend(wheel.drive(now).into_iter().map(|(_, id)| (now, id)));
    world.advance(0);
    world.system.stop(&world.actor);
    world.system.run_until_idle();
    let before = world.dead.load(Ordering::SeqCst);
    world.advance(10001);
    assert_eq!(*world.trace.lock().unwrap(), expected);
    assert_eq!(world.dead.load(Ordering::SeqCst), before);
  }
}

#[test]
fn queued_marks_do_not_survive_cancel_replace_or_restart() {
  for (cancel, restart) in [(true, false), (false, false), (false, true)] {
    let mut w = World::new(timers);
    w.queue(TimerOp::Start(0, Mode::Single, 10, 1));
    w.advance(0);
    if restart {
      w.queue(TimerOp::Crash);
    }
    if cancel {
      w.queue(TimerOp::Cancel(0));
    } else {
      w.queue(TimerOp::Start(0, Mode::Single, 20, 2));
    }
    w.advance(10);
    assert!(w.trace.lock().unwrap().is_empty());
    w.advance(20);
    let expected = if cancel { vec![] } else { vec![(30, 2)] };
    assert_eq!(*w.trace.lock().unwrap(), expected);
  }
}

// LightArrayRevolverScheduler rounds up to a tick, then checks that the
// number of ticks fits an Int. The default tick in reference.conf is 10 ms.
// The over-limit supervision cases are in fsm_timer_max_delay_test.
#[test]
fn all_timer_modes_fire_at_the_default_scheduler_limit() {
  let limit_ms = 10 * i32::MAX as u64;
  let mut w = World::new(timers);
  w.advance(1000);
  for (slot, mode) in [Mode::Single, Mode::Delay, Mode::Rate].into_iter().enumerate() {
    w.queue(TimerOp::Start(slot, mode, limit_ms, slot as u32));
  }
  w.advance(0);
  w.advance(limit_ms - 1);
  assert!(w.trace.lock().unwrap().is_empty());
  w.advance(1);
  let first = 1000 + limit_ms;
  assert_eq!(*w.trace.lock().unwrap(), [(first, 0), (first, 1), (first, 2)]);
  w.advance(limit_ms);
  let second = first + limit_ms;
  assert_eq!(*w.trace.lock().unwrap(), [(first, 0), (first, 1), (first, 2), (second, 1), (second, 2)]);
}

// Pekko sends the message at the call (`FSM.scala:603-604`), so it is ahead of
// what the handler sends later.
#[test]
fn zero_delay_appends_one_mark_and_cancel_invalidates_it() {
  for cancel in [false, true] {
    let mut w = World::new(move |context: &mut ActorContext<'_>, clock, trace| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(0, ());
      fsm.when(0, move |ctx: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
        let Some(&id) = msg.downcast_ref::<u32>() else {
          return Ok(None);
        };
        trace.lock().unwrap().push((clock.now(), id));
        if id == 0 {
          view.start_single_timer("zero", Message::new(2u32), Duration::ZERO)?;
          ctx.tell(&ctx.self_ref(), 3u32);
          if cancel {
            view.cancel_timer("zero");
          }
        }
        Ok(Some(FsmState::stay()))
      });
      fsm
    });
    w.queue(0u32);
    w.queue(1u32);
    w.advance(0);
    w.advance(1);
    let ids: &[u32] = if cancel { &[0, 1, 3] } else { &[0, 1, 2, 3] };
    let expected: Vec<_> = ids.iter().map(|&id| (0, id)).collect();
    assert_eq!(*w.trace.lock().unwrap(), expected);
  }
}

#[test]
// Same-name replacement at period zero has a separate regression in #376.
fn zero_repeat_period_fails_before_the_handler_continues_and_restarts() {
  for mode in [Mode::Delay, Mode::Rate] {
    let mut w = World::new(move |context: &mut ActorContext<'_>, clock, trace| {
      trace.lock().unwrap().push((clock.now(), 0));
      let mut fsm = Fsm::new(context);
      fsm.start_with(0, ());
      fsm.when(0, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, _: &Message, _: &()| {
        if mode == Mode::Delay {
          view.start_timer_with_fixed_delay("zero", Message::new(1u32), Duration::ZERO)?;
        } else {
          view.start_timer_at_fixed_rate("zero", Message::new(1u32), Duration::ZERO)?;
        }
        trace.lock().unwrap().push((clock.now(), 1));
        Ok(Some(FsmState::stay()))
      });
      fsm
    });
    w.queue("start");
    w.advance(0);
    assert_eq!(*w.trace.lock().unwrap(), [(0, 0), (0, 0)]);
  }
}

#[test]
fn named_and_receive_timeouts_share_deadline_order() {
  for seed in 1..=16 {
    let mut rng = SplitMix64::new(seed);
    let mut w = World::new(|context: &mut ActorContext<'_>, clock, trace| {
      let mut fsm = Fsm::new(context);
      fsm.start_with(0, ());
      fsm.when(0, move |ctx: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
        if let Some(&(named, receive)) = msg.downcast_ref::<(u64, u64)>() {
          view.start_single_timer("named", Message::new("tick"), Duration::from_millis(named))?;
          ctx.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_millis(receive)));
        } else {
          let id = if msg.is::<ReceiveTimeout>() { 2 } else { 1 };
          trace.lock().unwrap().push((clock.now(), id));
          ctx.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
        }
        Ok(Some(FsmState::stay()))
      });
      fsm
    });
    for step in 0..32 {
      let named = (1 + rng.below(3)) * DEFAULT_TICK_MS;
      let receive = (1 + rng.below(3)) * DEFAULT_TICK_MS;
      w.queue((named, receive));
      w.advance(0);
      w.advance(3 * DEFAULT_TICK_MS);
      let now = w.clock.now();
      // Both marks are queued before dispatch. The receive timeout is
      // reserved after the invoking message's state handler has completed.
      let ids = if named <= receive { [1, 2] } else { [2, 1] };
      assert_eq!(*w.trace.lock().unwrap(), ids.map(|id| (now, id)), "seed {seed} step {step}");
      w.trace.lock().unwrap().clear();
    }
  }
}

#[derive(Debug, Clone, Copy)]
enum Transition {
  Stay,
  Goto(u8),
  Unhandled,
  Stop,
}
#[derive(Debug, Clone, Copy)]
enum Timeout {
  Default,
  After(u64),
  Infinite,
}
#[derive(Debug, Clone, Copy)]
struct Move {
  transition: Transition,
  timeout: Timeout,
  // Start a single timer whose handler moves to B. Equal deadlines reproduce
  // FSMTimingSpec case 8: the named mark precedes the old state mark.
  named: Option<u64>,
  stop: bool,
}

const B: u8 = 2;
const MISSING: u8 = 3;
fn states(context: &mut ActorContext<'_>, clock: ManualClock, trace: Trace) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, ());
  for state in 0..=B {
    let (clock, trace) = (clock.clone(), trace.clone());
    let timeout = [None, Some(100), Some(900)][state as usize].map(Duration::from_millis);
    fsm.when_with_state_timeout(
      state,
      timeout,
      move |ctx: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
        if msg.is::<StateTimeout>() {
          trace.lock().unwrap().push((clock.now(), u32::from(state)));
          return Ok(Some(FsmState::goto(0)));
        }
        if msg == "named" {
          trace.lock().unwrap().push((clock.now(), 10 + u32::from(state)));
          return Ok(Some(FsmState::goto(B)));
        }
        let Some(cmd) = msg.downcast_ref::<Move>() else {
          return Ok(None);
        };
        if let Some(delay) = cmd.named {
          view.start_single_timer("named", Message::new("named"), Duration::from_millis(delay))?;
        }
        if cmd.stop {
          ctx.stop(&ctx.self_ref());
        }
        let next = match cmd.transition {
          | Transition::Stay => FsmState::stay(),
          | Transition::Goto(target) => FsmState::goto(target),
          | Transition::Unhandled => return Ok(None),
          | Transition::Stop => FsmState::stop(),
        };
        Ok(Some(match cmd.timeout {
          | Timeout::Default => next,
          | Timeout::Infinite => next.for_max(FsmTimeout::Infinite),
          | Timeout::After(delay) => next.for_max(FsmTimeout::After(Duration::from_millis(delay))),
        }))
      },
    );
  }
  // Last finite registration wins, and a subsequent None preserves it.
  fsm.when_with_state_timeout(B, Some(Duration::from_millis(300)), |_, _, _, _| Ok(None));
  fsm.when_with_state_timeout(B, None, |_, _, _, _| Ok(None));
  fsm
}

#[derive(Default)]
struct StateModel {
  current: u8,
  reason: bool,
  origin: Option<u64>,
  named: Option<u64>,
  timeout: Option<u64>,
  expected: Vec<(u64, u32)>,
}
impl StateModel {
  fn apply(&mut self, cmd: Move, now: u64) {
    self.timeout = None;
    if let Some(delay) = cmd.named {
      self.named = Some(wheel_deadline_ms(&mut self.origin, now, delay));
    }
    if matches!(cmd.transition, Transition::Stop) {
      if !self.reason {
        self.named = None;
      }
      self.reason = true;
      return;
    }
    if let Transition::Goto(target) = cmd.transition {
      if target == MISSING {
        if !self.reason {
          self.named = None;
        }
        self.reason = true;
        return;
      }
      self.current = target;
    }
    self.reason = false;
    let selection = if matches!(cmd.transition, Transition::Unhandled) { Timeout::Default } else { cmd.timeout };
    let delay = match selection {
      | Timeout::Default => [None, Some(100), Some(300)][self.current as usize],
      | Timeout::After(ms) => Some(ms),
      | Timeout::Infinite => None,
    };
    self.timeout = delay.map(|ms| wheel_deadline_ms(&mut self.origin, now, ms));
  }

  // Stop immediately before each expected deadline so early, missing, and
  // duplicate deliveries are distinguished even on large clock advances.
  fn advance(&mut self, w: &mut World, by: u64, seed: u64, step: u32) {
    let end = w.clock.now() + by;
    while let Some(t) = self.named.into_iter().chain(self.timeout).min().filter(|t| *t <= end) {
      w.advance(t - w.clock.now() - 1);
      assert_eq!(*w.trace.lock().unwrap(), self.expected, "early at seed {seed} step {step}");
      if self.named == Some(t) {
        self.expected.push((t, 10 + u32::from(self.current)));
        self.named = None;
        self.current = B;
        self.timeout = Some(wheel_deadline_ms(&mut self.origin, t, 300));
      } else {
        self.expected.push((t, u32::from(self.current)));
        self.current = 0;
        self.timeout = None;
      }
      self.reason = false;
      w.advance(1);
      assert_eq!(*w.trace.lock().unwrap(), self.expected, "at deadline {t}, seed {seed} step {step}");
    }
    w.advance(end - w.clock.now());
    assert_eq!(*w.trace.lock().unwrap(), self.expected, "seed {seed} step {step}");
  }
}

#[test]
fn selected_state_timeouts_and_stop_reason_follow_transitions() {
  for seed in 1..=32 {
    let mut rng = SplitMix64::new(seed);
    let mut w = World::new(states);
    let mut model = StateModel::default();
    for step in 0..96 {
      let transition = match rng.below(6) {
        | 0 => Transition::Unhandled,
        | 1 => Transition::Stay,
        | n => Transition::Goto((n - 2) as u8),
      };
      let delay = [1, 10, 100, 300, 10000][rng.below(5) as usize];
      let timeout = match rng.below(3) {
        | 0 => Timeout::Default,
        | 1 => Timeout::After(delay),
        | _ => Timeout::Infinite,
      };
      let named = (rng.below(3) == 0).then_some(delay);
      let mut cmd = Move { transition, timeout, named, stop: false };
      let mut by = [0, 1, 50, 100, 301, 10001][rng.below(6) as usize];
      if step == 0 {
        cmd = Move { transition: Transition::Goto(1), timeout: Timeout::Default, named: Some(100), stop: false };
        by = 700;
      }
      w.queue(cmd);
      w.advance(0);
      model.apply(cmd, w.clock.now());
      model.advance(&mut w, by, seed, step);
    }
    // Both histories can reach the same final stop. A recorded reason skips
    // cleanup, leaving exactly one scheduled delivery to the dead actor.
    let prep = Move {
      transition: if seed % 2 == 0 { Transition::Goto(MISSING) } else { Transition::Stay },
      timeout: Timeout::Infinite,
      named: None,
      stop: false,
    };
    w.queue(prep);
    w.advance(0);
    model.apply(prep, w.clock.now());
    let stop = Move { transition: Transition::Goto(MISSING), named: Some(10), stop: true, ..prep };
    w.queue(stop);
    w.advance(0);
    model.apply(stop, w.clock.now());
    let before = w.dead.load(Ordering::SeqCst);
    let wait = model.named.map_or(DEFAULT_TICK_MS, |t| t - w.clock.now());
    w.advance(wait - 1);
    assert_eq!(w.dead.load(Ordering::SeqCst), before);
    w.advance(1);
    assert_eq!(w.dead.load(Ordering::SeqCst), before + u64::from(model.named.is_some()), "seed {seed}");
    w.advance(10001);
    assert_eq!(w.dead.load(Ordering::SeqCst), before + u64::from(model.named.is_some()));
    assert_eq!(*w.trace.lock().unwrap(), model.expected);
  }
}

#[test]
fn issue368_r10_fsm_state_stop_ending_follows_recorded_stop_reason() {
  for seed in 1..=32 {
    let mut rng = SplitMix64::new(seed);
    let mut w = World::new(states);
    let mut model = StateModel::default();
    for step in 0..96 {
      let transition = match rng.below(6) {
        | 0 => Transition::Unhandled,
        | 1 => Transition::Stay,
        | n => Transition::Goto((n - 2) as u8),
      };
      let delay = [1, 10, 100, 300, 10000][rng.below(5) as usize];
      let timeout = match rng.below(3) {
        | 0 => Timeout::Default,
        | 1 => Timeout::After(delay),
        | _ => Timeout::Infinite,
      };
      let named = (rng.below(3) == 0).then_some(delay);
      let cmd = Move { transition, timeout, named, stop: false };
      let by = [0, 1, 50, 100, 301, 10001][rng.below(6) as usize];
      w.queue(cmd);
      w.advance(0);
      model.apply(cmd, w.clock.now());
      model.advance(&mut w, by, seed, step);
    }
    let prep = Move {
      transition: if seed % 2 == 0 { Transition::Goto(MISSING) } else { Transition::Stay },
      timeout: Timeout::Infinite,
      named: None,
      stop: false,
    };
    w.queue(prep);
    w.advance(0);
    model.apply(prep, w.clock.now());
    let stop = Move { transition: Transition::Stop, timeout: Timeout::After(5), named: Some(10), stop: false };
    w.queue(stop);
    w.advance(0);
    model.apply(stop, w.clock.now());
    assert!(w.system.is_actor_terminated(&w.actor), "seed {seed}");
    let before = w.dead.load(Ordering::SeqCst);
    let wait = model.named.map_or(DEFAULT_TICK_MS, |t| t - w.clock.now());
    w.advance(wait - 1);
    assert_eq!(w.dead.load(Ordering::SeqCst), before, "seed {seed}");
    w.advance(1);
    assert_eq!(w.dead.load(Ordering::SeqCst), before + u64::from(model.named.is_some()), "seed {seed}");
    w.advance(10001);
    assert_eq!(w.dead.load(Ordering::SeqCst), before + u64::from(model.named.is_some()), "seed {seed}");
    assert_eq!(*w.trace.lock().unwrap(), model.expected, "seed {seed}");
  }
}

// FSMTimingSpec case 7 ("correctly cancel a named timer") on a manual clock,
// beside its port in fsm_timing_spec.rs: arms a named timer, queues its mark in
// the mailbox before cancelling without immediate replacement so cancellation
// itself must drop the queued mark, then re-arms the same name with a longer
// delay and verifies only the re-armed timer fires.
#[test]
fn named_timer_cancel_discards_queued_mark_and_resubmits() {
  let mut w = World::new(move |context: &mut ActorContext<'_>, clock, trace| {
    let mut fsm = Fsm::new(context);
    fsm.start_with(0, ());
    fsm.when(0, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
      if msg.downcast_ref::<u32>() == Some(&10) {
        view.start_single_timer("hallo", Message::new(200u32), Duration::from_millis(10))?;
        assert!(view.is_timer_active("hallo"));
        return Ok(Some(FsmState::goto(1)));
      }
      Ok(Some(FsmState::stay()))
    });
    fsm.when(1, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
      let Some(&received) = msg.downcast_ref::<u32>() else {
        return Ok(None);
      };
      match received {
        | 11 => {
          assert!(view.is_timer_active("hallo"));
          view.cancel_timer("hallo");
          assert!(!view.is_timer_active("hallo"));
          trace.lock().unwrap().push((clock.now(), 100));
          Ok(Some(FsmState::stay()))
        },
        | 13 => {
          assert!(!view.is_timer_active("hallo"));
          view.start_single_timer("hallo", Message::new(200u32), Duration::from_millis(500))?;
          assert!(view.is_timer_active("hallo"));
          Ok(Some(FsmState::stay()))
        },
        | 200 => {
          trace.lock().unwrap().push((clock.now(), 200));
          Ok(Some(FsmState::stay()))
        },
        | 12 => {
          view.cancel_timer("hallo");
          assert!(!view.is_timer_active("hallo"));
          trace.lock().unwrap().push((clock.now(), 300));
          Ok(Some(FsmState::goto(0)))
        },
        | _ => Ok(Some(FsmState::stay())),
      }
    });
    fsm
  });
  w.queue(10u32);
  w.advance(0);
  w.queue(11u32);
  w.clock.advance(10);
  assert!(w.system.run_one());
  assert_eq!(*w.trace.lock().unwrap(), [(10, 100)]);
  assert!(w.system.run_one());
  assert!(!w.system.run_one());
  assert_eq!(*w.trace.lock().unwrap(), [(10, 100)]);
  w.queue(13u32);
  w.advance(0);
  w.advance(490);
  assert_eq!(*w.trace.lock().unwrap(), [(10, 100)]);
  w.advance(10);
  assert_eq!(*w.trace.lock().unwrap(), [(10, 100), (510, 200)]);
  w.queue(12u32);
  w.advance(0);
  assert_eq!(*w.trace.lock().unwrap(), [(10, 100), (510, 200), (510, 300)]);
}

fn named_and_state_timeout_fsm(
  context: &mut ActorContext<'_>,
  arm_named: bool,
  clock: ManualClock,
  trace: Trace,
) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, ());
  fsm.when(0, move |_: &mut ActorContext<'_>, _: &FsmView<u8>, msg: &Message, _: &()| {
    if msg.downcast_ref::<u32>() == Some(&10) {
      return Ok(Some(FsmState::goto(1)));
    }
    Ok(Some(FsmState::stay()))
  });
  let (c1, t1) = (clock.clone(), trace.clone());
  fsm.when(1, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, msg: &Message, _: &()| {
    if msg.is::<StateTimeout>() {
      t1.lock().unwrap().push((c1.now(), 199));
      return Ok(Some(FsmState::goto(0)));
    }
    let Some(&received) = msg.downcast_ref::<u32>() else {
      return Ok(None);
    };
    match received {
      | 11 => {
        if arm_named {
          view.start_single_timer("named", Message::new(200u32), Duration::from_millis(10))?;
        }
        t1.lock().unwrap().push((c1.now(), 100));
        Ok(Some(FsmState::stay().for_max(FsmTimeout::After(Duration::from_millis(20)))))
      },
      | 200 => {
        t1.lock().unwrap().push((c1.now(), 200));
        Ok(Some(FsmState::goto(2)))
      },
      | _ => Ok(Some(FsmState::stay())),
    }
  });
  fsm.when(2, move |_: &mut ActorContext<'_>, _: &FsmView<u8>, msg: &Message, _: &()| {
    if msg.is::<StateTimeout>() {
      trace.lock().unwrap().push((clock.now(), 999));
      return Ok(Some(FsmState::goto(0)));
    }
    if msg.downcast_ref::<u32>() == Some(&12) {
      trace.lock().unwrap().push((clock.now(), 300));
      return Ok(Some(FsmState::goto(0)));
    }
    Ok(Some(FsmState::stay()))
  });
  fsm
}

// FSMTimingSpec case 8 ("not get confused between named and state timers") on a
// manual clock, beside its port in fsm_timing_spec.rs: verifies
// `.for_max(20ms)` fires `StateTimeout` on its own, then queues both the named
// timer mark and the state timeout mark before processing, steps one message at
// a time via `run_one()` to prove both marks were queued and the stale
// `StateTimeout` mark is dropped after transitioning to state 2, and confirms
// state 2 still receives `12`.
#[test]
fn named_timer_cancels_queued_state_timeout_without_confusion() {
  let mut control =
    World::new(|context: &mut ActorContext<'_>, c, t| named_and_state_timeout_fsm(context, false, c, t));
  control.queue(10u32);
  control.queue(11u32);
  control.advance(0);
  control.advance(19);
  assert_eq!(*control.trace.lock().unwrap(), [(0, 100)]);
  control.advance(1);
  assert_eq!(*control.trace.lock().unwrap(), [(0, 100), (20, 199)]);

  let mut w = World::new(|context: &mut ActorContext<'_>, c, t| named_and_state_timeout_fsm(context, true, c, t));
  w.queue(10u32);
  w.queue(11u32);
  w.advance(0);
  w.clock.advance(20);
  assert!(w.system.run_one());
  assert_eq!(*w.trace.lock().unwrap(), [(0, 100), (20, 200)]);
  assert!(w.system.run_one());
  assert!(!w.system.run_one());
  assert_eq!(*w.trace.lock().unwrap(), [(0, 100), (20, 200)]);
  w.queue(12u32);
  w.advance(0);
  assert_eq!(*w.trace.lock().unwrap(), [(0, 100), (20, 200), (20, 300)]);
}
