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

// Regression cases for the longest delay an FSM timer takes (#362).
//
// These are not ported from a Pekko test file and are not counted in the
// ledger. Pekko's scheduler rejects a delay whose 10 ms ticks do not fit in
// an `Int` (`LightArrayRevolverScheduler.checkMaxDelay`, after `roundUp`), so
// `FSM.startTimer` and the state timeout of `makeTransition` throw when they
// arm such a timer, inside the state function, and the supervisor decides.
// The port fixes the limit at Pekko's default tick as `FSM_TIMER_MAX_DELAY`
// (docs/design/issue-198-fsm-timing-actor-ref.md, sections 11.5 and 11.8):
// exactly the limit is taken, one nanosecond more panics. A restart of
// `startTimer` cancels the old timer before it throws (`FSM.scala:599-603`),
// and `forMax` of `Long.MaxValue` nanoseconds arms nothing
// (`SomeMaxFiniteDuration`, `FSM.scala:907`). Every case runs on a manual
// clock in a system with `UnwindCatcher`; the cases that read the panic text
// run in a system built by `without_failure_catcher`, where the panic leaves
// `run_until_idle`.

use core::time::Duration;

use std::panic::catch_unwind;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error as LogError, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{
  fsm::{Fsm, FsmState, FsmTimeout, FsmView, StateTimeout, FSM_TIMER_MAX_DELAY},
  ActorContext, PoisonPill, Props,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::{supervision::FailureCatcher, Clock};

const SPEC_SYSTEM_NAME: &str = "FsmTimerMaxDelayTest";

/// One nanosecond over the limit: rounded up to the tick, `2^31` ticks.
const OVER: Duration = FSM_TIMER_MAX_DELAY.checked_add(Duration::from_nanos(1)).unwrap();

/// `Long.MaxValue` nanoseconds, Pekko's `SomeMaxFiniteDuration`.
const I64_MAX_NANOS: Duration = Duration::from_nanos(i64::MAX as u64);

/// The Pekko text of `checkMaxDelay` for a delay that rounds up to `seconds`.
fn too_far(seconds: u128) -> String {
  format!(
    "Task scheduled with [{seconds}] seconds delay, which is too far in future, maximum delay is [21474835] seconds"
  )
}

#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64)))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(u64::try_from(by.as_nanos()).expect("the clock stays in u64 nanoseconds"), Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

type Log = Arc<Mutex<Vec<String>>>;

struct World {
  system: ActorSystem,
  clock: ManualClock,
  log: Log,
  tester: ActorRef,
}

struct CatcherlessBoundary(ChannelBoundary);

impl ShardBoundary for CatcherlessBoundary {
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

  fn close(&self) {
    self.0.close();
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    None
  }
}

impl World {
  /// With `catcher`, a panicking state function fails the actor and the
  /// parent's strategy decides; without it, the system is built with a
  /// catcher-less boundary, because `ChannelBoundary` supplies a catcher by
  /// default and only a catcher-less system lets the panic, with its full
  /// text, leave `run_until_idle`.
  fn new(catcher: bool) -> Self {
    let clock = ManualClock::new();
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(clock.clone())));
    let mut system = if catcher {
      ActorSystem::with_setup_and_failure_catcher(
        SPEC_SYSTEM_NAME,
        Arc::new(ChannelBoundary::new()),
        setup,
        Arc::new(UnwindCatcher),
      )
    } else {
      ActorSystem::with_setup(SPEC_SYSTEM_NAME, Arc::new(CatcherlessBoundary(ChannelBoundary::new())), setup)
    };
    let log: Log = Log::default();
    let replies = log.clone();
    let tester = system.function_ref("tester", move |_: Option<&ActorRef>, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        replies.lock().unwrap().push(format!("tester {text}"));
      }
    });
    Self { system, clock, log, tester }
  }

  fn spawn(&mut self) -> ActorRef {
    let log = self.log.clone();
    let props = Props::with_context(move |context| limit_machine(context, log.clone()));
    let path = ActorPath::from_string(&format!("fraktor://{SPEC_SYSTEM_NAME}"))
      .expect("the root path parses")
      .with_child("user");
    let parent = self.system.resolve_actor_ref(&path);
    let actor = self
      .system
      .downgrade()
      .try_spawn_child(&parent, props, None, SupervisorStrategy::default_strategy())
      .expect("the child spawns");
    self.system.run_until_idle();
    actor
  }

  fn send(&mut self, actor: &ActorRef, event: &'static str) {
    actor.tell(event, self.tester.clone());
    self.system.run_until_idle();
  }

  /// Sends `event` to a machine in a system without a catcher and returns
  /// the text of the panic that leaves `run_until_idle`.
  fn panic_text_of(&mut self, actor: &ActorRef, event: &'static str) -> String {
    actor.tell(event, self.tester.clone());
    let payload =
      catch_unwind(AssertUnwindSafe(|| self.system.run_until_idle())).expect_err("the state function did not panic");
    if let Some(text) = payload.downcast_ref::<String>() {
      return text.clone();
    }
    payload.downcast_ref::<&str>().map(|text| (*text).to_string()).expect("the panic carries a text")
  }

  fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.system.run_until_idle();
  }

  fn lines(&self, prefix: &str) -> Vec<String> {
    self.log.lock().unwrap().iter().filter(|line| line.starts_with(prefix)).cloned().collect()
  }

  fn received(&self, event: &str) -> usize {
    let wanted = format!("recv {event}");
    self.log.lock().unwrap().iter().filter(|line| **line == wanted).count()
  }
}

const RESTARTED: [&str; 2] = ["T 1->1", "T 1->1"];

/// State 1 answers the events below; state 2 records its state timeout;
/// state 3's own timeout is `Long.MaxValue` nanoseconds and state 4's is
/// over the limit. Every event in state 1 is recorded as `recv <event>`,
/// a handler that goes on after starting a timer records `after <event>`,
/// and every reported transition is recorded as `T <from>-><to>`.
fn limit_machine(context: &mut ActorContext<'_>, log: Log) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, 0);
  let handler_log = log.clone();
  fsm.when(1, move |_context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    let text = event.downcast_ref::<&'static str>().copied().unwrap_or("?");
    handler_log.lock().unwrap().push(format!("recv {text}"));
    let after = || handler_log.lock().unwrap().push(format!("after {text}"));
    match text {
      | "far-exact" => view.start_single_timer("far", Message::new("far"), FSM_TIMER_MAX_DELAY),
      | "far-over" => view.start_single_timer("far", Message::new("far"), OVER),
      | "far-over-delay" => view.start_timer_with_fixed_delay("far", Message::new("far"), OVER),
      | "far-over-rate" => view.start_timer_at_fixed_rate("far", Message::new("far"), OVER),
      | "far-rounded" => view.start_single_timer("far", Message::new("far"), Duration::from_millis(21_474_836_995)),
      | "far-max" => view.start_single_timer("far", Message::new("far"), Duration::MAX),
      | "miss" => return Some(FsmState::goto(9)),
      | "arm-p-pp" => view.start_single_timer("p", Message::new(PoisonPill), Duration::from_secs(1)),
      | "arm-p-pp-miss" => {
        view.start_single_timer("p", Message::new(PoisonPill), Duration::from_secs(1));
        return Some(FsmState::goto(9));
      },
      | "over-rearm-p" => view.start_single_timer("p", Message::new("tick-p"), OVER),
      | "zero-delay-rearm-p" => view.start_timer_with_fixed_delay("p", Message::new("tick-p"), Duration::ZERO),
      | "zero-rate-rearm-p" => view.start_timer_at_fixed_rate("p", Message::new("tick-p"), Duration::ZERO),
      | "for-max-over" => return Some(FsmState::goto(2).for_max(FsmTimeout::After(OVER)).replying("replied")),
      | "for-max-i64" => return Some(FsmState::goto(2).for_max(FsmTimeout::After(I64_MAX_NANOS))),
      | "goto-3" => return Some(FsmState::goto(3)),
      | "goto-4" => return Some(FsmState::goto(4)),
      | _ => return Some(FsmState::stay()),
    }
    after();
    Some(FsmState::stay())
  });
  let in_two = log.clone();
  fsm.when(2, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.is::<StateTimeout>() {
      in_two.lock().unwrap().push("timed-out 2".to_string());
    }
    Some(FsmState::stay())
  });
  fsm.when_with_state_timeout(
    3,
    Some(I64_MAX_NANOS),
    |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| Some(FsmState::stay()),
  );
  fsm.when_with_state_timeout(
    4,
    Some(OVER),
    |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| Some(FsmState::stay()),
  );
  fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
    log.lock().unwrap().push(format!("T {from}->{to}"));
  });
  fsm.initialize(context);
  fsm
}

#[test]
fn the_limit_is_pekkos_default_tick_times_int_max_value() {
  assert_eq!(FSM_TIMER_MAX_DELAY, Duration::from_millis(10) * i32::MAX as u32);
  assert_eq!(FSM_TIMER_MAX_DELAY, Duration::from_millis(21_474_836_470));
}

#[test]
fn a_timer_of_exactly_the_limit_fires_at_its_deadline() {
  let mut world = World::new(true);
  let actor = world.spawn();
  world.send(&actor, "far-exact");
  assert_eq!(world.lines("after"), ["after far-exact"]);

  world.advance(FSM_TIMER_MAX_DELAY - Duration::from_millis(10));
  assert_eq!(world.received("far"), 0);
  world.advance(Duration::from_millis(10));
  assert_eq!(world.received("far"), 1);
  assert_eq!(world.lines("T "), ["T 1->1"], "the machine restarted");
}

/// Starts a timer over the limit with `event` and checks that the handler
/// stopped there, the supervisor restarted the machine, and the restarted
/// machine answers the next event.
fn assert_restarts_on(event: &'static str) {
  let mut world = World::new(true);
  let actor = world.spawn();
  world.send(&actor, event);
  assert!(world.lines("after").is_empty(), "the handler went on after {event}: {:?}", world.lines("after"));
  assert_eq!(world.lines("T "), RESTARTED, "{event} did not restart the machine");

  world.send(&actor, "ping");
  assert_eq!(world.received("ping"), 1);
  assert!(!world.system.is_actor_terminated(&actor));
}

#[test]
fn a_single_timer_one_nanosecond_over_the_limit_fails_the_state_function() {
  assert_restarts_on("far-over");
}

#[test]
fn a_fixed_delay_timer_one_nanosecond_over_the_limit_fails_the_state_function() {
  assert_restarts_on("far-over-delay");
}

#[test]
fn a_fixed_rate_timer_one_nanosecond_over_the_limit_fails_the_state_function() {
  assert_restarts_on("far-over-rate");
}

#[test]
fn the_panic_text_of_a_named_timer_is_pekkos() {
  let mut world = World::new(false);
  let actor = world.spawn();
  assert_eq!(world.panic_text_of(&actor, "far-over"), too_far(21_474_836));
}

// i1: the seconds are those of the delay rounded up to the 10 ms tick, as
// Pekko's `roundUp` runs before the text is made.
#[test]
fn the_panic_text_rounds_the_delay_up_to_the_tick() {
  let mut world = World::new(false);
  let actor = world.spawn();
  assert_eq!(world.panic_text_of(&actor, "far-rounded"), too_far(21_474_837));
}

#[test]
fn the_panic_text_of_the_largest_duration_does_not_overflow() {
  let mut world = World::new(false);
  let actor = world.spawn();
  assert_eq!(world.panic_text_of(&actor, "far-max"), too_far(18_446_744_073_709_551_616));
}

#[test]
fn the_failure_text_of_a_state_timeout_is_pekkos() {
  // The refusal is an `Err` of the machine's `receive`, so nothing unwinds
  // although the system has no catcher.
  let mut world = World::new(false);
  let errors: Log = Log::default();
  let captured = errors.clone();
  let listener = world.system.function_ref("error-listener", move |_: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<LogError>() {
      captured.lock().unwrap().push(error.message().expect("the event carries a message").to_string());
    }
  });
  world.system.event_stream().subscribe(Some(listener), EventClass::of::<LogError>());
  let actor = world.spawn();
  world.send(&actor, "for-max-over");
  assert_eq!(*errors.lock().unwrap(), [too_far(21_474_836)]);
}

// e1: with the stop reason recorded, a restart of `p` over the limit
// cancels the old `PoisonPill` timer before it panics, so the restarted
// instance is not stopped by it.
#[test]
fn a_restart_over_the_limit_cancels_the_old_timer_with_the_reason_recorded() {
  let mut world = World::new(true);
  let actor = world.spawn();
  world.send(&actor, "miss");
  world.send(&actor, "arm-p-pp-miss");
  world.send(&actor, "over-rearm-p");
  assert_eq!(world.lines("T "), RESTARTED, "the restart of p over the limit did not fail the machine");

  world.advance(Duration::from_secs(1));
  assert!(!world.system.is_actor_terminated(&actor), "the old PoisonPill timer survived the restart of p");
}

// e2 (control): without the reason, the restart's `terminate` cancels it
// as well.
#[test]
fn a_restart_over_the_limit_cancels_the_old_timer() {
  let mut world = World::new(true);
  let actor = world.spawn();
  world.send(&actor, "arm-p-pp");
  world.send(&actor, "over-rearm-p");
  assert_eq!(world.lines("T "), RESTARTED, "the restart of p over the limit did not fail the machine");

  world.advance(Duration::from_secs(1));
  assert!(!world.system.is_actor_terminated(&actor), "the old PoisonPill timer survived the restart of p");
}

// e3: the state timeout is armed after the replies and the transition
// notice, so both are out before the panic restarts the machine.
#[test]
fn a_state_timeout_over_the_limit_fails_after_the_reply_and_the_notice() {
  let mut world = World::new(true);
  let actor = world.spawn();
  world.send(&actor, "for-max-over");
  assert_eq!(world.lines("tester"), ["tester replied"]);
  assert_eq!(world.lines("T "), ["T 1->1", "T 1->2", "T 1->1"]);
  assert!(!world.system.is_actor_terminated(&actor));
}

// A state registered with a timeout over the limit is accepted when it is
// registered (the machine starts) and fails when a transition enters it.
#[test]
fn a_registered_state_timeout_over_the_limit_fails_when_the_state_is_entered() {
  let mut world = World::new(true);
  let actor = world.spawn();
  assert_eq!(world.lines("T "), ["T 1->1"]);
  world.send(&actor, "goto-4");
  assert_eq!(world.lines("T "), ["T 1->1", "T 1->4", "T 1->1"]);
}

// e4: `for_max` of `Long.MaxValue` nanoseconds arms nothing and does not
// panic.
#[test]
fn for_max_of_i64_max_nanoseconds_arms_nothing() {
  let mut world = World::new(true);
  let actor = world.spawn();
  world.send(&actor, "for-max-i64");
  assert_eq!(world.lines("T "), ["T 1->1", "T 1->2"]);

  world.advance(I64_MAX_NANOS);
  assert!(world.lines("timed-out").is_empty(), "the state timer was armed: {:?}", world.lines("timed-out"));
  assert!(!world.system.is_actor_terminated(&actor));
}

// e5: the same length registered as a state's own timeout is armed, and
// panics, as Pekko only skips it when `forMax` carries it.
#[test]
fn a_registered_state_timeout_of_i64_max_nanoseconds_fails_when_the_state_is_entered() {
  let mut world = World::new(true);
  let actor = world.spawn();
  world.send(&actor, "goto-3");
  assert_eq!(world.lines("T "), ["T 1->1", "T 1->3", "T 1->1"]);
}

// #376 (e1, FixedDelay): with the stop reason recorded, rearming `p` with a
// zero fixed delay cancels the old `PoisonPill` timer before panicking, so
// the restarted instance is not stopped by it.
#[test]
fn a_fixed_delay_zero_period_rearm_cancels_the_old_timer_with_the_reason_recorded() {
  let mut world = World::new(true);
  let actor = world.spawn();
  world.send(&actor, "miss");
  world.send(&actor, "arm-p-pp-miss");
  world.send(&actor, "zero-delay-rearm-p");
  assert_eq!(world.lines("T "), RESTARTED, "the zero-delay rearm of p did not fail the machine");

  world.advance(Duration::from_secs(1));
  assert!(!world.system.is_actor_terminated(&actor), "the old PoisonPill timer survived the zero-delay rearm of p");
}

// #376 (e1, FixedRate): same as above for `start_timer_at_fixed_rate`.
#[test]
fn a_fixed_rate_zero_period_rearm_cancels_the_old_timer_with_the_reason_recorded() {
  let mut world = World::new(true);
  let actor = world.spawn();
  world.send(&actor, "miss");
  world.send(&actor, "arm-p-pp-miss");
  world.send(&actor, "zero-rate-rearm-p");
  assert_eq!(world.lines("T "), RESTARTED, "the zero-rate rearm of p did not fail the machine");

  world.advance(Duration::from_secs(1));
  assert!(!world.system.is_actor_terminated(&actor), "the old PoisonPill timer survived the zero-rate rearm of p");
}
