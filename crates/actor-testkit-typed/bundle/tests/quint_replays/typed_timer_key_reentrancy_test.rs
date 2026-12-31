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

//! Typed timers whose key uses the same timers from its own `Eq` (#3916).
//!
//! Each case runs on a thread of its own, and the test waits for it for a limited time only.

use std::{
  any::type_name,
  fmt,
  hash::{Hash, Hasher},
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    mpsc, Arc, Mutex, PoisonError,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::configuration::LoggingSettings,
  logging::LogLevel,
  setup::{ActorSystemSetup, ClockSetup},
};
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  timer::{TimerKey, TimerScheduler},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, TestError, TestKitSettings};

const DELAY: Duration = Duration::from_millis(100);
const TICK: Duration = Duration::from_millis(10);
/// Every timer comes due in this time, however the wheel rounds.
const TICKS_OF_AN_ELAPSE: usize = 20;

type Timers = TimerScheduler<Command>;
type Call = Arc<dyn Fn(&Timers, &Arc<Caller>) + Send + Sync>;

#[derive(Clone)]
enum Command {
  /// Uses the timers inside the actor.
  Use(Call, Arc<Caller>),
  Due(&'static str),
  /// The message of a timer that never comes due.
  Held(Arc<PanicsWhenDropped>),
}

struct PanicsWhenDropped;

impl Drop for PanicsWhenDropped {
  fn drop(&mut self) {
    panic_any("the drop of a message panics");
  }
}

/// What the `Eq` of a key calls. It calls it at every comparison, but not from inside that call.
#[derive(Default)]
struct Caller {
  timers: Mutex<Option<Timers>>,
  call: Mutex<Option<Call>>,
  inside: AtomicBool,
}

impl Caller {
  fn set(&self, call: Option<Call>) {
    *self.call.lock().unwrap_or_else(PoisonError::into_inner) = call;
  }
}

/// A key that is equal to a key of the same name.
#[derive(Clone)]
struct CallingKey {
  name: &'static str,
  caller: Arc<Caller>,
}

impl PartialEq for CallingKey {
  fn eq(&self, other: &Self) -> bool {
    let call = self.caller.call.lock().unwrap_or_else(PoisonError::into_inner).clone();
    if let Some(call) = call {
      if !self.caller.inside.swap(true, Ordering::SeqCst) {
        let timers = self.caller.timers.lock().unwrap_or_else(PoisonError::into_inner).clone();
        call(&timers.expect("the actor has started"), &self.caller);
        self.caller.inside.store(false, Ordering::SeqCst);
      }
    }
    self.name == other.name
  }
}

impl Eq for CallingKey {}

impl Hash for CallingKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.name.hash(state);
  }
}

impl fmt::Debug for CallingKey {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.name)
  }
}

#[derive(Default)]
struct HandClock(AtomicU64);

impl Clock for HandClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Relaxed))
  }
}

/// An actor with typed timers in a system that only the calling thread runs.
struct World {
  kit: ActorTestKit,
  clock: Arc<HandClock>,
  actor: ActorRef<Command>,
  caller: Arc<Caller>,
  heard: Arc<Mutex<Vec<&'static str>>>,
}

impl World {
  fn new() -> Self {
    let clock = Arc::new(HandClock::default());
    let setup = ActorSystemSetup::empty()
      .with_setup(ClockSetup::new(clock.clone()))
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off));
    let kit = ActorTestKit::with_setup("TypedTimerKeyReentrancy", setup);
    let (caller, heard) = (Arc::new(Caller::default()), Arc::new(Mutex::new(Vec::new())));
    let actor = kit.spawn(Self::behavior(caller.clone(), heard.clone()));
    kit.system().classic().downgrade().run_until_idle();
    Self { kit, clock, actor, caller, heard }
  }

  fn behavior(caller: Arc<Caller>, heard: Arc<Mutex<Vec<&'static str>>>) -> Behavior<Command> {
    Behaviors::with_timers(move |timers: Timers| {
      *caller.timers.lock().expect("no panic holds the timers") = Some(timers.clone());
      let heard = heard.clone();
      Behaviors::receive_message(move |command: Command| {
        match command {
          | Command::Use(call, caller) => call(&timers, &caller),
          | Command::Due(message) => heard.lock().expect("no panic holds the record").push(message),
          | Command::Held(message) => drop(message),
        }
        Behaviors::same()
      })
    })
  }

  fn tell(&self, call: Call) {
    self.actor.tell(Command::Use(call, self.caller.clone()));
  }

  fn run(&self) {
    self.kit.system().classic().downgrade().run_until_idle();
  }

  /// Makes every timer due. Its message waits in the mailbox.
  fn elapse(&self) {
    for _ in 0..TICKS_OF_AN_ELAPSE {
      self.clock.0.fetch_add(u64::try_from(TICK.as_nanos()).expect("a tick is short"), Ordering::Relaxed);
      while let TickOutcome::Advanced = self.kit.system().classic().advance_scheduler_tick() {}
    }
  }

  fn is_active(&self, name: &'static str) -> bool {
    self.caller.set(None);
    let timers = self.caller.timers.lock().expect("no panic holds the timers").clone().expect("the actor has started");
    timers.is_timer_active(key(name, &self.caller))
  }

  /// The messages of the timers that come due from here on.
  fn heard_after_an_elapse(&self) -> Vec<&'static str> {
    self.caller.set(None);
    self.elapse();
    self.run();
    self.heard.lock().expect("no panic holds the record").clone()
  }
}

impl Drop for World {
  /// The timers hold the keys, and the keys the timers.
  fn drop(&mut self) {
    drop(self.caller.timers.lock().unwrap_or_else(PoisonError::into_inner).take());
  }
}

fn key(name: &'static str, caller: &Arc<Caller>) -> TimerKey {
  TimerKey::new(CallingKey { name, caller: caller.clone() })
}

fn start(name: &'static str, message: &'static str) -> Call {
  Arc::new(move |timers, caller| {
    timers.start_single_timer(key(name, caller), Command::Due(message), DELAY).expect("the scheduler takes the timer");
  })
}

fn cancel(name: &'static str) -> Call {
  Arc::new(move |timers, caller| timers.cancel(key(name, caller)))
}

/// Makes `call` at the `n`th comparison only.
fn at_comparison(n: usize, call: Call) -> Call {
  let comparisons = AtomicUsize::new(0);
  Arc::new(move |timers, caller| {
    if comparisons.fetch_add(1, Ordering::SeqCst) + 1 == n {
      call(timers, caller);
    }
  })
}

fn ask(name: &'static str) -> Call {
  Arc::new(move |timers, caller| {
    timers.is_timer_active(key(name, caller));
  })
}

/// Runs `case` on a thread, and returns what it returns, or `None` when it does not return in time.
fn in_time<R: Send + 'static>(case: impl FnOnce() -> R + Send + 'static) -> Option<R> {
  let (sender, receiver) = mpsc::channel();
  let _running = thread::spawn(move || sender.send(case()));
  receiver.recv_timeout(TestKitSettings::new().dilated(Duration::from_secs(5))).ok()
}

/// Runs `outer` while the `Eq` of its key makes each reentrant call, and names those that never end.
fn stuck_calls(outer: fn(&World)) -> Vec<&'static str> {
  let calls = [
    ("is_timer_active", ask("key")),
    ("cancel", cancel("key")),
    ("start_single_timer", start("key", "inner")),
    ("start_single_timer of another key", start("other", "other")),
  ];
  let stuck = calls.into_iter().filter(|(_, call)| {
    let call = call.clone();
    in_time(move || {
      let world = World::new();
      world.tell(start("key", "old"));
      world.run();
      world.caller.set(Some(call));
      outer(&world);
    })
    .is_none()
  });
  stuck.map(|(name, _)| name).collect()
}

#[test]
fn a_start_ends_when_the_eq_of_its_key_uses_the_timers() {
  let stuck = stuck_calls(|world| {
    world.tell(start("key", "new"));
    world.run();
  });
  assert!(stuck.is_empty(), "`start_single_timer` never returns when `Eq` calls {stuck:?}");
}

#[test]
fn a_cancel_ends_when_the_eq_of_its_key_uses_the_timers() {
  let stuck = stuck_calls(|world| {
    world.tell(cancel("key"));
    world.run();
  });
  assert!(stuck.is_empty(), "`cancel` never returns when `Eq` calls {stuck:?}");
}

#[test]
fn a_question_ends_when_the_eq_of_its_key_uses_the_timers() {
  let stuck = stuck_calls(|world| {
    world.tell(ask("key"));
    world.run();
  });
  assert!(stuck.is_empty(), "`is_timer_active` never returns when `Eq` calls {stuck:?}");
}

/// The message of a replaced timer is still in the mailbox when the key starts again.
#[test]
fn an_old_timer_message_is_discarded_when_the_eq_of_its_key_uses_the_timers() {
  let stuck = stuck_calls(|world| {
    let call = world.caller.call.lock().expect("no panic holds the call").take();
    world.tell(start("key", "new"));
    world.tell(Arc::new(move |_, caller| caller.set(call.clone())));
    world.elapse();
    world.run();
    assert_eq!(*world.heard.lock().expect("no panic holds the record"), [""; 0], "the old message is discarded");
  });
  assert!(stuck.is_empty(), "the old message is never discarded when `Eq` calls {stuck:?}");
}

#[test]
fn the_message_of_an_active_timer_arrives_when_the_eq_of_its_key_uses_the_timers() {
  let stuck = stuck_calls(|world| {
    world.elapse();
    world.run();
    assert_eq!(*world.heard.lock().expect("no panic holds the record"), ["old"]);
  });
  assert!(stuck.is_empty(), "the message never arrives when `Eq` calls {stuck:?}");
}

/// `timers -= timer.key` takes away what the first lookup let in, and `updated` puts the timer of the
/// outer start there (`TimerSchedulerImpl.scala:112-137,150-153`).
#[test]
fn a_start_replaces_the_timer_that_the_eq_of_its_key_starts() {
  let seen = in_time(|| {
    let world = World::new();
    world.tell(start("key", "old"));
    world.run();
    world.caller.set(Some(start("key", "inner")));
    world.tell(start("key", "outer"));
    world.run();
    (world.is_active("key"), world.heard_after_an_elapse(), world.is_active("key"))
  });
  assert_eq!(seen, Some((true, vec!["outer"], false)), "the key names the timer of the outer start only");
}

/// `timers -= timer.key` removes whatever the key names by then (`TimerSchedulerImpl.scala:150-153`).
#[test]
fn a_cancel_ends_the_timer_that_the_eq_of_its_key_starts() {
  let seen = in_time(|| {
    let world = World::new();
    world.tell(start("key", "old"));
    world.run();
    world.caller.set(Some(start("key", "inner")));
    world.tell(cancel("key"));
    world.run();
    (world.is_active("key"), world.heard_after_an_elapse())
  });
  assert_eq!(seen, Some((false, vec![])), "nothing of the key is left");
}

/// `timers.get` finds nothing, and `cancel` leaves the rest alone (`TimerSchedulerImpl.scala:145-146`).
#[test]
fn a_cancel_that_finds_no_timer_leaves_the_one_that_the_eq_starts() {
  let seen = in_time(|| {
    let world = World::new();
    world.tell(start("other", "other"));
    world.run();
    world.caller.set(Some(start("key", "inner")));
    world.tell(cancel("key"));
    world.run();
    (world.is_active("key"), world.heard_after_an_elapse())
  });
  assert_eq!(seen, Some((true, vec!["other", "inner"])), "both timers send their messages");
}

/// The first lookup writes nothing back, so the second one sees what `Eq` has started.
#[test]
fn a_start_keeps_the_timer_that_the_eq_starts_in_the_first_lookup() {
  let seen = in_time(|| {
    let world = World::new();
    world.tell(start("key", "old"));
    world.run();
    world.caller.set(Some(at_comparison(1, start("other", "other"))));
    world.tell(start("key", "new"));
    world.run();
    (world.is_active("other"), world.heard_after_an_elapse())
  });
  assert_eq!(seen, Some((true, vec!["other", "new"])), "each key has its own timer");
}

/// `updated` works on the map that it was called on, and `timers = ...` writes the result back. So the
/// timer that `Eq` starts there is lost, and its message is of a generation that no key names
/// (`TimerSchedulerImpl.scala:136-137`).
#[test]
fn a_start_loses_the_timer_that_the_eq_starts_in_updated() {
  let seen = in_time(|| {
    let world = World::new();
    world.tell(start("other", "other"));
    world.run();
    let started = Arc::new(AtomicBool::new(false));
    let noted = started.clone();
    world.caller.set(Some(at_comparison(
      2,
      Arc::new(move |timers, caller| {
        start("third", "third")(timers, caller);
        noted.store(timers.is_timer_active(key("third", caller)), Ordering::SeqCst);
      }),
    )));
    world.tell(start("key", "new"));
    world.run();
    let started = started.load(Ordering::SeqCst);
    (started, world.is_active("key"), world.is_active("third"), world.heard_after_an_elapse())
  });
  assert_eq!(seen, Some((true, true, false, vec!["other", "new"])), "the map of the start is written back");
}

/// The map that `updated` writes back still has the timer that `Eq` cancelled, but its reservation is
/// gone (`TimerSchedulerImpl.scala:136-137`).
#[test]
fn a_start_brings_the_timer_back_that_the_eq_cancels_in_updated() {
  let seen = in_time(|| {
    let world = World::new();
    world.tell(start("other", "other"));
    world.run();
    world.caller.set(Some(at_comparison(2, cancel("other"))));
    world.tell(start("key", "new"));
    world.run();
    (world.heard_after_an_elapse(), world.is_active("other"))
  });
  assert_eq!(seen, Some((vec!["new"], true)), "the key names a timer that never comes due");
}

/// `cancel` finds the timer with two comparisons, and `timers -= timer.key` begins with the third one
/// (`TimerSchedulerImpl.scala:143-153`).
#[test]
fn a_cancel_overwrites_what_the_eq_changes_in_its_second_lookup() {
  let seen = in_time(|| {
    let world = World::new();
    world.tell(start("other", "other"));
    world.tell(start("key", "old"));
    world.run();
    world.caller.set(Some(at_comparison(
      3,
      Arc::new(|timers, caller| {
        cancel("other")(timers, caller);
        start("third", "third")(timers, caller);
      }),
    )));
    world.tell(cancel("key"));
    world.run();
    (world.is_active("key"), world.is_active("third"), world.heard_after_an_elapse(), world.is_active("other"))
  });
  assert_eq!(seen, Some((false, false, vec![], true)), "the map of the cancel is written back");
}

/// The key of a message that a timer has sent is the key of that timer, so only the other key is
/// compared: once in `timers.get`, and once in `timers -= t.key` (`TimerSchedulerImpl.scala:162-177`).
#[test]
fn a_timer_message_overwrites_what_the_eq_changes_in_its_second_lookup() {
  let seen = in_time(|| {
    let world = World::new();
    world.tell(Arc::new(|timers, caller| {
      let late = DELAY * 4;
      timers.start_single_timer(key("other", caller), Command::Due("other"), late).expect("the scheduler takes it");
    }));
    world.tell(start("key", "message"));
    world.run();
    world.caller.set(Some(at_comparison(2, cancel("other"))));
    world.elapse();
    world.run();
    let first = world.heard_after_an_elapse();
    (first, world.heard_after_an_elapse(), world.is_active("other"))
  });
  assert_eq!(seen, Some((vec!["message"], vec!["message"], true)), "the other timer is active and never comes due");
}

/// The answer is that of the timers when the question was asked, as with `timers.contains`.
#[test]
fn an_answer_is_of_the_timers_before_the_eq_changed_them() {
  let seen = in_time(|| {
    let world = World::new();
    let answer = Arc::new(Mutex::new(None));
    world.tell(start("other", "other"));
    world.tell(start("key", "old"));
    world.run();
    world.caller.set(Some(cancel("key")));
    let asked = answer.clone();
    world.tell(Arc::new(move |timers, caller| {
      *asked.lock().expect("no panic holds the answer") = Some(timers.is_timer_active(key("key", caller)));
    }));
    world.run();
    let answer = answer.lock().expect("no panic holds the answer").take();
    (answer, world.is_active("key"))
  });
  assert_eq!(seen, Some((Some(true), false)), "the timer was active, and `Eq` cancelled it");
}

/// A start whose `Eq` panics changes nothing, and does not reach into a later start.
#[test]
fn a_start_whose_eq_panics_leaves_the_timers_as_they_were() {
  let seen = in_time(|| {
    let world = World::new();
    world.tell(start("key", "old"));
    world.run();
    let failed = Arc::new(AtomicBool::new(false));
    let noted = failed.clone();
    world.caller.set(Some(Arc::new(|_, _| panic_any(TestError::new("the keys cannot be compared")))));
    world.tell(Arc::new(move |timers, caller| {
      let outcome = catch_unwind(AssertUnwindSafe(|| start("key", "new")(timers, caller)));
      noted.store(outcome.is_err_and(|panic| panic.is::<TestError>()), Ordering::SeqCst);
      caller.set(None);
      caller.inside.store(false, Ordering::SeqCst);
      start("other", "other")(timers, caller);
    }));
    world.run();
    (failed.load(Ordering::SeqCst), world.is_active("key"), world.heard_after_an_elapse())
  });
  assert_eq!(
    seen,
    Some((true, true, vec!["old", "other"])),
    "{} is what the start fails with",
    type_name::<TestError>()
  );
}

/// The lookup reads the last map that holds the cancelled timers. Pekko leaves them to the garbage
/// collector, which fails nobody.
#[test]
fn an_actor_goes_on_when_the_eq_of_a_key_cancels_timers_whose_messages_panic_when_dropped() {
  let heard = in_time(|| {
    let world = World::new();
    world.tell(start("key", "old"));
    world.tell(Arc::new(|timers, caller| {
      let held = Command::Held(Arc::new(PanicsWhenDropped));
      timers.start_single_timer(key("held", caller), held, DELAY).expect("the scheduler takes the timer");
    }));
    world.run();
    world.caller.set(Some(Arc::new(|timers, _| timers.cancel_all())));
    world.tell(ask("key"));
    world.run();
    world.caller.set(None);
    world.tell(start("key", "new"));
    world.run();
    world.heard_after_an_elapse()
  });
  assert_eq!(heard, Some(vec!["new"]), "the actor goes on after the timers are cancelled");
}
