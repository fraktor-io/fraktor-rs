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

//! #2301: two `set_clock` calls that overlap. A switch reads the installed
//! clock and its own before it takes the executor's lock. The clocks here hold
//! a thread after each read, so the tests force the order of two switches
//! without waiting on real time.
//!
//! #2486: a `set_clock` that comes between the clock read of a machine that
//! starts its timer and the reservation of the timer.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;
use alloc::format;
use alloc::vec;
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::time::Duration;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::thread_local;

use fraktor_actor_port::{Clock, ThreadFactory};
use portable_atomic::{AtomicU32, Ordering};
use spin::Mutex;

use super::{death_watch_executor, ActorKey, Executor};
use crate::kernel::actor::fsm::{Fsm, FsmState, FsmView};
use crate::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use crate::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::dilated;

const TICK: Duration = Duration::from_millis(10);
const GIVE_UP: Duration = Duration::from_secs(10);

/// The kinds of reservation that a clock switch moves.
pub(super) const KINDS: [&str; 4] = ["fsm", "gather", "receive", "wheel"];

/// Where a held thread stands after it was let go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stop {
  /// It read a clock and has not used the time yet.
  Read,
  /// Its work is done.
  Ended,
}

struct Gate {
  stops: mpsc::Sender<Stop>,
  resume: mpsc::Receiver<()>,
}

thread_local! {
  static GATE: RefCell<Option<Gate>> = const { RefCell::new(None) };
}

/// A clock that shows the shared time plus an offset of its own, and holds a
/// [`HeldThread`] after it took the time.
struct OffsetClock {
  elapsed: Arc<AtomicU32>,
  offset: u32,
}

impl Clock for OffsetClock {
  fn monotonic(&self) -> Duration {
    let now = TICK * (self.elapsed.load(Ordering::SeqCst) + self.offset);
    GATE.with_borrow(|gate| {
      if let Some(gate) = gate {
        gate.stops.send(Stop::Read).expect("the test waits for the read");
        gate.resume.recv_timeout(dilated(GIVE_UP)).expect("the test lets the thread go on");
      }
    });
    now
  }
}

/// A thread that is held after each clock read.
pub(super) struct HeldThread {
  stops: mpsc::Receiver<Stop>,
  resume: mpsc::Sender<()>,
  thread: JoinHandle<()>,
  stop: Cell<Stop>,
}

impl HeldThread {
  /// Starts `work` and returns once it has read a clock.
  fn start(work: impl FnOnce() + Send + 'static) -> Self {
    let (stops, stopped) = mpsc::channel();
    let (resume, resumed) = mpsc::channel();
    let thread = thread::spawn(move || {
      GATE.set(Some(Gate { stops: stops.clone(), resume: resumed }));
      work();
      GATE.set(None);
      stops.send(Stop::Ended).expect("the test waits for the end");
    });
    let held = Self { stops: stopped, resume, thread, stop: Cell::new(Stop::Read) };
    assert_eq!(held.wait_for_a_stop(), Stop::Read);
    held
  }

  fn wait_for_a_stop(&self) -> Stop {
    self.stop.set(self.stops.recv_timeout(dilated(GIVE_UP)).expect("the thread reads a clock or ends"));
    self.stop.get()
  }

  /// Lets the thread go on until its next clock read or its end.
  pub(super) fn go_on(&self) -> Stop {
    self.resume.send(()).expect("the thread is held in a clock read");
    self.wait_for_a_stop()
  }

  /// Lets the thread go on over `reads` more clock reads, and returns whether
  /// it is still held in one.
  fn go_on_over(&self, reads: usize) -> bool {
    (0..reads).all(|_| self.stop.get() == Stop::Read && self.go_on() == Stop::Read)
  }

  pub(super) fn finish(self) {
    while self.stop.get() != Stop::Ended {
      self.go_on();
    }
    self.thread.join().expect("the thread ends");
  }
}

/// Sets the receive timeout that a message carries.
struct SetsReceiveTimeout;

impl Actor for SetsReceiveTimeout {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(timeout) = message.downcast_ref::<Duration>() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(*timeout));
    };
    Ok(())
  }
}

type Fired = BTreeMap<&'static str, u32>;

/// A system with one reservation of each kind, all with the same delay.
pub(super) struct ClockSwitchWorld {
  executor: Executor,
  elapsed: Arc<AtomicU32>,
  armed: Option<ActorKey>,
  fired: Arc<Mutex<Fired>>,
}

impl ClockSwitchWorld {
  /// A system whose installed clock shows the shared time plus `offset`.
  pub(super) fn new(offset: u32) -> Self {
    let world = Self::without_clock();
    world.executor.set_clock(world.clock(offset));
    world
  }

  fn without_clock() -> Self {
    Self {
      executor: death_watch_executor(),
      elapsed: Arc::new(AtomicU32::new(0)),
      armed: None,
      fired: Arc::new(Mutex::new(BTreeMap::new())),
    }
  }

  fn clock(&self, offset: u32) -> Arc<dyn Clock> {
    Arc::new(OffsetClock { elapsed: Arc::clone(&self.elapsed), offset })
  }

  /// Returns what records the time at which the reservation `kind` fires.
  fn recorder(&self, kind: &'static str) -> impl Fn() + Send + Sync + 'static {
    let fired = Arc::clone(&self.fired);
    let elapsed = Arc::clone(&self.elapsed);
    move || {
      fired.lock().entry(kind).or_insert(elapsed.load(Ordering::SeqCst));
    }
  }

  /// Reserves one timer of each kind that is due after `ticks`.
  pub(super) fn arm(&mut self, ticks: u32) {
    let delay = TICK * ticks;
    let executor = &self.executor;
    let target = executor.try_spawn_user(Props::new(|| SetsReceiveTimeout), None).expect("spawn the target");
    target.tell(delay, executor.dead_letters());
    executor.run_until_idle();
    let key = target.key();
    executor.schedule_fsm_state_timer(key, 1, delay).expect("reserve the state timer");
    executor.arm_scatter_gather_timeout(delay, Box::new(self.recorder("gather"))).expect("reserve the gather timeout");
    self.schedule(delay);
    self.armed = Some(key);
    self.drive();
  }

  fn schedule(&self, delay: Duration) {
    self
      .executor
      .revolver_scheduler()
      .schedule_once(delay, Arc::new(FnSchedulerTask::new(self.recorder("wheel"))), Arc::new(InlineTaskExecutor::new()))
      .expect("schedule a task");
  }

  /// Starts to install a clock that shows the shared time plus `offset` and
  /// returns once the thread has read the installed clock.
  pub(super) fn start_switch(&self, offset: u32) -> HeldThread {
    let (executor, clock) = (self.executor.shared_arc(), self.clock(offset));
    HeldThread::start(move || executor.set_clock(clock))
  }

  pub(super) fn advance(&self, ticks: u32) {
    for _ in 0..ticks {
      self.elapsed.fetch_add(1, Ordering::SeqCst);
      self.drive();
    }
  }

  /// Fires every reservation that is due by the installed clock.
  pub(super) fn drive(&self) {
    self.executor.fire_due_tasks_around(|| self.executor.fire_due_timers());
    let Some(key) = self.armed else {
      return;
    };
    let (receive, fsm) = self.executor.inner.with(|state| {
      let receive = state.receive_timeouts.get(&key).is_some_and(|timeout| timeout.scheduled().is_some());
      (receive, !state.fsm_timers.is_empty())
    });
    for (kind, pending) in [("receive", receive), ("fsm", fsm)] {
      if !pending {
        self.recorder(kind)();
      }
    }
  }

  /// Returns the time at which each reservation fired.
  pub(super) fn fired(&self) -> Fired {
    self.fired.lock().clone()
  }

  /// Returns the offset of the installed clock.
  pub(super) fn installed_offset(&self) -> u32 {
    let reading = self.executor.now_opt().expect("an installed clock").as_nanos() / TICK.as_nanos();
    u32::try_from(reading).expect("a short test") - self.elapsed.load(Ordering::SeqCst)
  }
}

#[test]
fn overlapping_clock_switches_keep_the_delay_that_is_left() {
  // The offsets of the first clock and of the clocks the two switches install.
  for (first, a, b) in [(100, 0, 0), (0, 100, 100), (100, 0, 200)] {
    let mut world = ClockSwitchWorld::new(first);
    world.arm(50);
    let switch_a = world.start_switch(a);
    let switch_b = world.start_switch(b);
    assert_eq!((switch_a.go_on(), switch_b.go_on()), (Stop::Read, Stop::Read), "both read the first clock");

    switch_a.finish();
    world.drive();
    switch_b.finish();
    world.drive();
    assert_eq!(world.fired(), Fired::new(), "no clock has moved ({first}, {a}, {b})");
    assert_eq!(world.installed_offset(), b, "the later switch installs its clock");

    world.advance(200);
    assert_eq!(world.fired(), KINDS.map(|kind| (kind, 50)).into(), "for the offsets ({first}, {a}, {b})");
  }
}

type StartsTimer = fn(&FsmView<'_, u8>, Duration);

/// The three ways to start a named timer.
const STARTS: [StartsTimer; 3] = [
  |view, delay| view.start_single_timer("timer", Message::new("timer"), delay),
  |view, delay| view.start_timer_with_fixed_delay("timer", Message::new("timer"), delay),
  |view, delay| view.start_timer_at_fixed_rate("timer", Message::new("timer"), delay),
];

/// Starts its timer when it is told a delay, and calls `arrived` for the
/// message of the timer.
fn timed_machine(start: StartsTimer, arrived: Arc<impl Fn() + Send + Sync + 'static>) -> Fsm<u8, ()> {
  let mut machine = Fsm::new();
  machine.start_with(0, ());
  machine.when(0, move |_: &mut ActorContext<'_>, view: &FsmView<u8>, message: &Message, _: &()| {
    match message.downcast_ref::<Duration>() {
      | Some(delay) => start(view, *delay),
      | None => arrived(),
    }
    Some(FsmState::stay())
  });
  machine.initialize();
  machine
}

/// Returns when the message of a machine's timer of 50 ticks arrives if another
/// thread installs a clock while the drive that starts the timer is held after
/// `reads` more clock reads. The drive goes on when the switch has made
/// `switch_reads` more reads or has ended. `None` means that the drive reads the
/// clock less often.
fn arrives_after_a_switch(
  [first, second]: [u32; 2],
  start: StartsTimer,
  [reads, switch_reads]: [usize; 2],
) -> Option<Fired> {
  let world = ClockSwitchWorld::new(first);
  let arrived = Arc::new(world.recorder("named"));
  let props = Props::new(move || timed_machine(start, Arc::clone(&arrived)));
  let machine = world.executor.try_spawn_user(props, None).expect("spawn the machine");
  world.executor.run_until_idle();
  machine.tell(TICK * 50, world.executor.dead_letters());
  let executor = world.executor.shared_arc();
  let drive = HeldThread::start(move || executor.run_until_idle());
  if !drive.go_on_over(reads) {
    return None;
  }
  let switch = world.start_switch(second);
  switch.go_on_over(switch_reads);
  drive.finish();
  switch.finish();
  for _ in 0..200 {
    world.advance(1);
    world.executor.run_until_idle();
  }
  Some(world.fired())
}

/// The delay counts from the start of the timer, whichever clock read of the
/// drive the switch follows, that of the reservation too, and however far the
/// switch has come when the drive goes on. A switch reads the installed clock,
/// its own, and its own again when it has installed it and a task still waits
/// to be filed.
#[test]
fn a_clock_switch_while_a_machine_starts_its_timer_keeps_the_delay() {
  for clocks in [[100, 0], [0, 100]] {
    for (way, start) in STARTS.into_iter().enumerate() {
      for switch_reads in 0..4 {
        let arrived: Vec<Fired> =
          (0..).map_while(|reads| arrives_after_a_switch(clocks, start, [reads, switch_reads])).collect();
        let case = format!("for the offsets {clocks:?}, way {way}, a switch held after {switch_reads} more reads");
        assert_eq!(arrived, vec![[("named", 50)].into(); arrived.len()], "{case}");
      }
    }
  }
}

/// A thread that has not come to its first look at the wheel.
struct NotRunYet;

impl ThreadFactory for NotRunYet {
  fn spawn(&self, _body: Box<dyn FnOnce() + Send>) {}
}

/// A clock ends the thread that moves the wheel by the platform's clock. The
/// delay of a task that waits for the thread starts when the switch ends. It
/// starts neither at the time the switch read earlier nor at the next drive.
#[test]
fn a_task_that_waits_for_the_thread_is_filed_when_a_clock_ends_the_thread() {
  for offset in [0, 1_000] {
    let world = ClockSwitchWorld::without_clock();
    LightArrayRevolverScheduler::start_background(&world.executor.revolver_scheduler(), &NotRunYet, None);
    let switch = world.start_switch(offset);
    world.elapsed.fetch_add(5, Ordering::SeqCst);
    world.schedule(TICK * 50);
    switch.finish();
    world.advance(100);
    assert_eq!(world.fired(), [("wheel", 55)].into(), "for a clock {offset} ticks ahead");
  }
}
