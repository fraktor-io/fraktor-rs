// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! A timer whose message panics in its `Clone` and in its `Drop` (#4240).
//!
//! Pekko hands the behavior the one object that the timer keeps
//! (`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-187`), and
//! the garbage collector takes it later. Here the behavior gets a clone, and the delivery may hold the last
//! handle of the original. Two panics at once end the process, so every test runs in a process of its own.

use std::{
  env,
  process::{Command, Stdio},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_port::Clock;
use fraktor_actor_typed_kernel::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  timer::TimerScheduler,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const IN_CHILD: &str = "FRAKTOR_TIMER_MESSAGE_CLONE_CHILD";
const KEY: &str = "timer";
const DELAY: Duration = Duration::from_millis(100);

/// Runs `body` in a child process of this binary, which has to end by itself and without an abort.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let mut child = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .env("RUST_BACKTRACE", "0")
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .expect("the test binary runs again");
  let factor = TestTimeFactor::from_env();
  let deadline = Instant::now() + factor.dilated(Duration::from_secs(20));
  while child.try_wait().expect("the state of the child").is_none() {
    if Instant::now() >= deadline {
      child.kill().expect("the child that hangs is ended");
      break;
    }
    thread::sleep(factor.dilated(Duration::from_millis(5)));
  }
  let output = child.wait_with_output().expect("the output of the child");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// What the next `Clone` of a [`Brittle`] does.
static ON_CLONE: Mutex<Option<fn()>> = Mutex::new(None);
/// Whether the drop of a [`Brittle`] panics.
static ARMED: AtomicBool = AtomicBool::new(false);
/// How many drops have panicked.
static FAILED_DROPS: AtomicUsize = AtomicUsize::new(0);
/// How many messages the behavior got.
static RECEIVED: AtomicUsize = AtomicUsize::new(0);
/// The timers of the actor, for a `Clone` that uses them.
static TIMERS: Mutex<Option<TimerScheduler<Brittle>>> = Mutex::new(None);

/// A message of the user.
struct Brittle;

impl Clone for Brittle {
  fn clone(&self) -> Self {
    let on_clone = ON_CLONE.lock().unwrap().take();
    if let Some(on_clone) = on_clone {
      on_clone();
    }
    Self
  }
}

impl Drop for Brittle {
  fn drop(&mut self) {
    if ARMED.load(Ordering::SeqCst) {
      FAILED_DROPS.fetch_add(1, Ordering::SeqCst);
      panic!("the drop of a message panics (expected)");
    }
  }
}

fn arm_and_fail() {
  ARMED.store(true, Ordering::SeqCst);
  panic!("the clone panics (expected)");
}

/// The `Clone` lets the delivery have the last handle of the message of a repeating timer.
fn cancel_arm_and_fail() {
  TIMERS.lock().unwrap().as_ref().expect("the actor has timers").cancel(KEY);
  arm_and_fail();
}

#[derive(Default)]
struct ManualClock(Mutex<Duration>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

fn receive() -> Behavior<Brittle> {
  Behaviors::receive_message(|_message: Brittle| {
    // The message goes behind this, and its drop is the matter of the behavior.
    ARMED.store(false, Ordering::SeqCst);
    RECEIVED.fetch_add(1, Ordering::SeqCst);
    Behaviors::same()
  })
}

/// Lets an actor start a timer with `start`, and the timer fire once while `on_clone` waits for the clone.
fn fire(start: fn(&TimerScheduler<Brittle>), on_clone: fn()) -> ActorSystem<()> {
  fire_in(
    Behaviors::with_timers(move |timers: TimerScheduler<Brittle>| {
      start(&timers);
      *TIMERS.lock().unwrap() = Some(timers);
      receive()
    }),
    on_clone,
  )
}

fn fire_in(behavior: Behavior<Brittle>, on_clone: fn()) -> ActorSystem<()> {
  let clock = Arc::new(ManualClock::default());
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::<ManualClock>::clone(&clock)));
  let mut system =
    ActorSystem::<()>::with_setup(Behaviors::ignore(), "TimerMessage", Arc::new(ChannelBoundary::new()), setup);
  system.system_actor_of(behavior, "brittle").expect("the name is free");
  system.run_until_idle();
  *ON_CLONE.lock().unwrap() = Some(on_clone);
  *clock.0.lock().unwrap() += DELAY;
  system.run_until_idle();
  assert!(ON_CLONE.lock().unwrap().is_none(), "the timer has made its clone");
  ARMED.store(false, Ordering::SeqCst);
  system
}

/// The system and its other actors go on behind the failure of the actor.
fn assert_goes_on(mut system: ActorSystem<()>, failed_drops: usize, received: usize) {
  assert_eq!(FAILED_DROPS.load(Ordering::SeqCst), failed_drops, "the drops that panicked");
  assert_eq!(RECEIVED.load(Ordering::SeqCst), received, "the messages that the behavior got");
  let next = system.system_actor_of(receive(), "next").expect("the name is free");
  next.tell(Brittle);
  system.run_until_idle();
  assert_eq!(RECEIVED.load(Ordering::SeqCst), received + 1, "another actor still gets its message");
}

fn start_single(timers: &TimerScheduler<Brittle>) {
  timers.start_single_timer(KEY, Brittle, DELAY).expect("the timer starts");
}

fn start_fixed_delay(timers: &TimerScheduler<Brittle>) {
  timers.start_timer_with_fixed_delay(KEY, Brittle, DELAY).expect("the timer starts");
}

fn start_fixed_rate(timers: &TimerScheduler<Brittle>) {
  timers.start_timer_at_fixed_rate(KEY, Brittle, DELAY).expect("the timer starts");
}

#[test]
fn a_single_timer_survives_a_clone_and_a_drop_that_panic() {
  in_a_child_process("a_single_timer_survives_a_clone_and_a_drop_that_panic", || {
    assert_goes_on(fire(start_single, arm_and_fail), 1, 0);
  });
}

/// The drop of the original fails nobody, and the clone reaches the behavior.
#[test]
fn a_single_timer_delivers_its_clone_when_the_original_panics_in_its_drop() {
  in_a_child_process("a_single_timer_delivers_its_clone_when_the_original_panics_in_its_drop", || {
    assert_goes_on(fire(start_single, || ARMED.store(true, Ordering::SeqCst)), 1, 1);
  });
}

#[test]
fn a_fixed_delay_timer_that_its_clone_cancels_survives_a_drop_that_panics() {
  in_a_child_process("a_fixed_delay_timer_that_its_clone_cancels_survives_a_drop_that_panics", || {
    assert_goes_on(fire(start_fixed_delay, cancel_arm_and_fail), 1, 0);
  });
}

#[test]
fn a_fixed_rate_timer_that_its_clone_cancels_survives_a_drop_that_panics() {
  in_a_child_process("a_fixed_rate_timer_that_its_clone_cancels_survives_a_drop_that_panics", || {
    assert_goes_on(fire(start_fixed_rate, cancel_arm_and_fail), 1, 0);
  });
}

/// The actor keeps the message of a repeating timer until it ends, which drops the timer by itself.
#[test]
fn a_repeating_timer_ends_with_its_actor_behind_a_clone_that_panics() {
  in_a_child_process("a_repeating_timer_ends_with_its_actor_behind_a_clone_that_panics", || {
    assert_goes_on(fire(start_fixed_delay, arm_and_fail), 1, 0);
  });
}

#[test]
fn a_receive_timeout_survives_a_clone_and_a_drop_that_panic() {
  in_a_child_process("a_receive_timeout_survives_a_clone_and_a_drop_that_panic", || {
    let behavior = Behaviors::setup(|context: &mut dyn ActorContext<Brittle>| {
      context.set_receive_timeout(DELAY, Brittle);
      receive()
    });
    assert_goes_on(fire_in(behavior, arm_and_fail), 1, 0);
  });
}
