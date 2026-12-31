// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala`
//! (#1967): the typed timers on the actor system.
//!
//! Pekko's timers without an explicit key use the message as the key.

use std::{
  collections::BTreeSet,
  panic::panic_any,
  sync::atomic::{AtomicI32, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  logging::ActorLogger,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestError,
};

use crate::support::{SchedulerClock, SCHEDULER_TICK};

const INTERVAL: Duration = Duration::from_millis(100);

/// Sends `command` and runs the actors, so that the answer has arrived.
fn send(kit: &ActorTestKit, actor: &ActorRef<Command>, command: Command) {
  actor.tell(command);
  SchedulerClock::run_until_idle(kit);
}

/// Moves the clock by `interval` and asserts that `probe` receives `expected`
/// at the end of it and nothing before.
fn expect_after(
  clock: &SchedulerClock,
  kit: &ActorTestKit,
  probe: &TestProbe<Event>,
  interval: Duration,
  expected: Event,
) {
  clock.elapse_and_run(kit, interval - SCHEDULER_TICK);
  probe.expect_no_message_within(Duration::ZERO);
  clock.elapse_and_run(kit, SCHEDULER_TICK);
  probe.expect_message(expected);
  probe.expect_no_message_within(Duration::ZERO);
}

#[derive(Clone)]
enum Command {
  Tick(i32),
  Bump,
  End,
  Throw,
  Cancel,
}

#[derive(Clone, Debug, PartialEq)]
enum Event {
  Tock(i32),
  GotPreRestart(bool),
  GotPostStop(bool),
  Cancelled,
}

fn target(
  monitor: ActorRef<Event>,
  timer: TimerScheduler<Command>,
  bump_count: i32,
  interval: Duration,
) -> Behavior<Command> {
  let on_signal_monitor = monitor.clone();
  let on_signal_timer = timer.clone();
  Behaviors::receive_with_signal(
    move |_context: &mut dyn ActorContext<Command>, command| match command {
      | Command::Tick(n) => {
        monitor.tell(Event::Tock(n));
        Behaviors::same()
      },
      | Command::Bump => bump(&monitor, &timer, bump_count, interval),
      | Command::End => Behaviors::stopped(),
      | Command::Cancel => {
        timer.cancel("T");
        monitor.tell(Event::Cancelled);
        Behaviors::same()
      },
      | Command::Throw => panic_any(TestError::new("simulated exc")),
    },
    move |_context, signal| {
      match signal {
        | Signal::PreRestart => on_signal_monitor.tell(Event::GotPreRestart(on_signal_timer.is_timer_active("T"))),
        | Signal::PostStop => on_signal_monitor.tell(Event::GotPostStop(on_signal_timer.is_timer_active("T"))),
        | _ => {},
      }
      Behaviors::same()
    },
  )
}

fn bump(
  monitor: &ActorRef<Event>,
  timer: &TimerScheduler<Command>,
  bump_count: i32,
  interval: Duration,
) -> Behavior<Command> {
  let next_count = bump_count + 1;
  timer.start_timer_with_fixed_delay("T", Command::Tick(next_count), interval).expect("the scheduler takes the timer");
  target(monitor.clone(), timer.clone(), next_count, interval)
}

// "A timer" must "schedule non-repeated ticks" (TimerSpec.scala:98-111).
#[test]
fn a_timer_must_schedule_non_repeated_ticks() {
  let (kit, clock) = SchedulerClock::kit("TimerSpecNonRepeated");
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_single_timer("Tick(1)", Command::Tick(1), INTERVAL).expect("the scheduler takes the timer");
    target(monitor.clone(), timer, 1, INTERVAL)
  }));
  SchedulerClock::run_until_idle(&kit);

  expect_after(&clock, &kit, &probe, INTERVAL, Event::Tock(1));
  clock.elapse_and_run(&kit, INTERVAL * 5);
  probe.expect_no_message_within(Duration::ZERO);

  send(&kit, &actor, Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// "A timer" must "schedule repeated ticks" (TimerSpec.scala:113-129).
#[test]
fn a_timer_must_schedule_repeated_ticks() {
  let (kit, clock) = SchedulerClock::kit("TimerSpecRepeated");
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), INTERVAL).expect("the scheduler takes the timer");
    target(monitor.clone(), timer, 1, INTERVAL)
  }));
  SchedulerClock::run_until_idle(&kit);

  // Pekko allows five intervals for three ticks. On this clock each one comes
  // exactly one interval after the last.
  for _ in 0..3 {
    expect_after(&clock, &kit, &probe, INTERVAL, Event::Tock(1));
  }

  send(&kit, &actor, Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// "A timer" must "replace timer" (TimerSpec.scala:131-149).
#[test]
fn a_timer_must_replace_timer() {
  let (kit, clock) = SchedulerClock::kit("TimerSpecReplace");
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), INTERVAL).expect("the scheduler takes the timer");
    target(monitor.clone(), timer, 1, INTERVAL)
  }));
  SchedulerClock::run_until_idle(&kit);

  expect_after(&clock, &kit, &probe, INTERVAL, Event::Tock(1));
  // The next Tock(1) falls due behind the command that replaces its timer, as
  // Pekko does with a latch, but is discarded because of the new timer.
  actor.tell(Command::Bump);
  clock.elapse_and_run(&kit, INTERVAL);
  probe.expect_no_message_within(Duration::ZERO);
  expect_after(&clock, &kit, &probe, INTERVAL, Event::Tock(2));

  send(&kit, &actor, Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// "A timer" must "cancel timer" (TimerSpec.scala:151-172).
#[test]
fn a_timer_must_cancel_timer() {
  let (kit, clock) = SchedulerClock::kit("TimerSpecCancel");
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), INTERVAL).expect("the scheduler takes the timer");
    target(monitor.clone(), timer, 1, INTERVAL)
  }));
  SchedulerClock::run_until_idle(&kit);

  expect_after(&clock, &kit, &probe, INTERVAL, Event::Tock(1));
  // The next Tock(1) falls due behind the cancellation, and is discarded.
  actor.tell(Command::Cancel);
  clock.elapse_and_run(&kit, INTERVAL);
  probe.expect_message(Event::Cancelled);
  probe.expect_no_message_within(Duration::ZERO);
  // The actor drops the tick of a cancelled timer, so the probe alone cannot
  // tell whether the timer still runs: nothing may reach the actor either.
  clock.elapse(&kit, INTERVAL * 3);
  assert!(!kit.system().classic().downgrade().run_one(), "the cancelled timer still sends its tick");

  send(&kit, &actor, Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

fn check_restart_discards_old_ticks(name: &str, start_tick: impl Fn() -> i32 + Send + Sync + 'static, bump: bool) {
  let (kit, clock) = SchedulerClock::kit(name);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let behavior = Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer
      .start_timer_with_fixed_delay("T", Command::Tick(start_tick()), INTERVAL)
      .expect("the scheduler takes the timer");
    target(monitor.clone(), timer, 1, INTERVAL)
  });
  let actor = kit.spawn(Behaviors::supervise(behavior).on_failure::<TestError>(SupervisorStrategy::restart()));
  SchedulerClock::run_until_idle(&kit);

  expect_after(&clock, &kit, &probe, INTERVAL, Event::Tock(1));
  if bump {
    send(&kit, &actor, Command::Bump);
    expect_after(&clock, &kit, &probe, INTERVAL, Event::Tock(2));
  }

  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    // Put the due tick behind the failing command, as Pekko does with a latch.
    actor.tell(Command::Throw);
    clock.elapse_and_run(&kit, INTERVAL);
    probe.expect_message(Event::GotPreRestart(false));
    probe.expect_no_message_within(Duration::ZERO);
    expect_after(&clock, &kit, &probe, INTERVAL, Event::Tock(if bump { 1 } else { 2 }));
  });

  send(&kit, &actor, Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// TimerSpec.scala:174-200.
#[test]
fn a_timer_must_discard_timers_from_old_incarnation_after_restart_alt_1() {
  let starts = AtomicI32::new(0);
  check_restart_discards_old_ticks("TimerSpecRestartAlt1", move || starts.fetch_add(1, Ordering::Relaxed) + 1, false);
}

// TimerSpec.scala:202-230.
#[test]
fn a_timer_must_discard_timers_from_old_incarnation_after_restart_alt_2() {
  check_restart_discards_old_ticks("TimerSpecRestartAlt2", || 1, true);
}

// "A timer" must "cancel timers when stopped from exception" (TimerSpec.scala:232-243).
#[test]
fn a_timer_must_cancel_timers_when_stopped_from_exception() {
  let kit = ActorTestKit::new("TimerSpecStoppedFromException");
  let interval = kit.test_kit_settings().dilated(INTERVAL);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), interval).expect("the scheduler takes the timer");
    target(monitor.clone(), timer, 1, interval)
  }));

  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    actor.tell(Command::Throw);
    probe.expect_message(Event::GotPostStop(false));
  });
}

// "A timer" must "cancel timers when stopped voluntarily" (TimerSpec.scala:245-254).
#[test]
fn a_timer_must_cancel_timers_when_stopped_voluntarily() {
  let kit = ActorTestKit::new("TimerSpecStoppedVoluntarily");
  let interval = kit.test_kit_settings().dilated(INTERVAL);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
    timer.start_timer_with_fixed_delay("T", Command::Tick(1), interval).expect("the scheduler takes the timer");
    target(monitor.clone(), timer, 1, interval)
  }));

  actor.tell(Command::End);
  probe.expect_message(Event::GotPostStop(false));
}

// "A timer" must "allow for nested timers" (TimerSpec.scala:256-281).
#[test]
fn a_timer_must_allow_for_nested_timers() {
  let (kit, clock) = SchedulerClock::kit("TimerSpecNested");
  let probe = kit.create_test_probe::<String>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::with_timers(move |outer_timer: TimerScheduler<String>| {
    outer_timer
      .start_timer_with_fixed_delay("outer-message", String::from("outer-message"), INTERVAL)
      .expect("the scheduler takes the timer");
    let monitor = monitor.clone();
    Behaviors::with_timers(move |inner_timer: TimerScheduler<String>| {
      inner_timer
        .start_timer_with_fixed_delay("inner-message", String::from("inner-message"), INTERVAL)
        .expect("the scheduler takes the timer");
      let monitor = monitor.clone();
      Behaviors::receive_message(move |message: String| {
        if message == "stop" {
          Behaviors::stopped()
        } else {
          monitor.tell(message);
          Behaviors::same()
        }
      })
    })
  }));
  SchedulerClock::run_until_idle(&kit);

  clock.elapse_and_run(&kit, INTERVAL);
  assert_eq!(receive_set(&probe, 2), BTreeSet::from(["inner-message", "outer-message"].map(String::from)));

  actor.tell(String::from("stop"));
}

/// Receives `count` messages, which have already arrived, in any order.
fn receive_set(probe: &TestProbe<String>, count: usize) -> BTreeSet<String> {
  let received = (0..count).map(|_| probe.receive_message()).collect();
  probe.expect_no_message_within(Duration::ZERO);
  received
}

fn new_behavior(probe: ActorRef<String>, n: u32, delay: Duration) -> Behavior<String> {
  Behaviors::with_timers(move |timers: TimerScheduler<String>| {
    timers
      .start_timer_with_fixed_delay(format!("message{n}"), format!("message{n}"), delay)
      .expect("the scheduler takes the timer");
    let probe = probe.clone();
    Behaviors::receive_message(move |message: String| {
      if message == "stop" {
        Behaviors::stopped()
      } else {
        probe.tell(message);
        new_behavior(probe.clone(), n + 1, delay)
      }
    })
  })
}

// "A timer" must "keep timers when behavior changes" (TimerSpec.scala:283-306).
#[test]
fn a_timer_must_keep_timers_when_behavior_changes() {
  let (kit, clock) = SchedulerClock::kit("TimerSpecBehaviorChanges");
  let probe = kit.create_test_probe::<String>();
  let actor = kit.spawn(new_behavior(probe.actor_ref().clone(), 1, INTERVAL));
  SchedulerClock::run_until_idle(&kit);

  // Every message starts a timer of its own and keeps the earlier ones, so
  // "message1" still comes after "message2" has.
  for messages in [&["message1"][..], &["message1", "message2"], &["message1", "message2", "message3", "message4"]] {
    clock.elapse_and_run(&kit, INTERVAL);
    let expected: BTreeSet<_> = messages.iter().map(|message| String::from(*message)).collect();
    assert_eq!(receive_set(&probe, messages.len()), expected);
  }

  actor.tell(String::from("stop"));
}

// "A timer" must "not leak timers when PostStop is used" (TimerSpec.scala:308-325).
#[test]
fn a_timer_must_not_leak_timers_when_post_stop_is_used() {
  let (kit, clock) = SchedulerClock::kit("TimerSpecNoLeak");
  let dead_letter_probe = kit.create_dead_letter_probe();
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  // The stop callback outlives the borrow of the context, and so of
  // `context.log()`. It takes the logger of the system instead.
  let log = kit.system().log();
  let actor = kit.spawn(Behaviors::with_timers(move |timers: TimerScheduler<String>| {
    let (monitor, log) = (monitor.clone(), log.clone());
    Behaviors::setup(move |_context| {
      timers
        .start_timer_with_fixed_delay("test", String::from("test"), INTERVAL)
        .expect("the scheduler takes the timer");
      let (monitor, log, timers) = (monitor.clone(), log.clone(), timers.clone());
      Behaviors::receive(move |_context, _message: String| {
        let (monitor, log, timers) = (monitor.clone(), log.clone(), timers.clone());
        Behaviors::stopped_with_post_stop(move || {
          let log: &dyn ActorLogger = &*log;
          log.info("stopping");
          monitor.tell(Event::GotPostStop(timers.is_timer_active("test")));
        })
      })
    })
  }));
  SchedulerClock::run_until_idle(&kit);
  LoggingTestKit::info("stopping").expect(kit.system(), || {
    actor.tell(String::from("stop"));
    SchedulerClock::run_until_idle(&kit);
  });
  // `postStop` cancels the timers before the callback runs (ActorAdapter.scala:329-338,352-364).
  probe.expect_message(Event::GotPostStop(false));
  probe.expect_terminated(&actor);
  clock.elapse_and_run(&kit, INTERVAL * 4);
  dead_letter_probe.expect_no_message_within(Duration::ZERO);
}

fn check_timer_message_dropped(
  name: &str,
  arm: impl Fn(ActorRef<Event>) -> Behavior<Command> + Send + Sync + 'static,
  ticks_before_failure: &[i32],
) {
  let (kit, clock) = SchedulerClock::kit(name);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let behavior = Behaviors::receive_message(move |command| match command {
    | Command::Tick(-1) => {
      monitor.tell(Event::Tock(-1));
      arm(monitor.clone())
    },
    | Command::Tick(n) => {
      monitor.tell(Event::Tock(n));
      Behaviors::same()
    },
    | Command::End => Behaviors::stopped(),
    | _ => Behaviors::unhandled(),
  });

  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    let actor = kit.spawn(Behaviors::supervise(behavior).on_failure::<TestError>(SupervisorStrategy::restart()));
    send(&kit, &actor, Command::Tick(-1));
    for &tick in ticks_before_failure {
      probe.expect_message(Event::Tock(tick));
      clock.elapse_and_run(&kit, INTERVAL);
    }
    probe.expect_no_message_within(Duration::ZERO);
    send(&kit, &actor, Command::Tick(100));
    probe.expect_message(Event::Tock(100));
    send(&kit, &actor, Command::End);
    probe.expect_terminated(&actor);
  });
}

// TimerSpec.scala:327-370.
#[test]
fn discards_timer_msg_on_restart() {
  check_timer_message_dropped(
    "TimerSpecDiscardTimerMsgOnRestart",
    |monitor| {
      Behaviors::with_timers(move |timer: TimerScheduler<Command>| {
        timer.start_single_timer("Tick(0)", Command::Tick(0), INTERVAL).expect("the scheduler takes the timer");
        let monitor = monitor.clone();
        Behaviors::receive_message(move |command| match command {
          | Command::Tick(0) => {
            monitor.tell(Event::Tock(0));
            // An inline timer reaches the mailbox before the handler unwinds.
            timer
              .start_single_timer("Tick(1)", Command::Tick(1), Duration::ZERO)
              .expect("the scheduler takes the timer");
            panic_any(TestError::new("boom"));
          },
          | _ => Behaviors::unhandled(),
        })
      })
    },
    &[-1, 0],
  );
}

// TimerSpec.scala:372-404.
#[test]
fn discards_timer_msg_when_with_timers_block_throws() {
  check_timer_message_dropped(
    "TimerSpecDiscardTimerMsgOnSetupFailure",
    |_| {
      Behaviors::with_timers(|timer: TimerScheduler<Command>| {
        timer.start_single_timer("Tick(0)", Command::Tick(0), Duration::ZERO).expect("the scheduler takes the timer");
        panic_any(TestError::new("boom"));
      })
    },
    &[-1],
  );
}

// TimerSchedulerImpl.scala:163-188: discarded timer messages emit debug logs.
#[test]
fn logs_debug_when_discarding_removed_and_old_generation_timers() {
  let (kit, clock) = SchedulerClock::kit("TimerSpecDiscardDebugLogs");
  kit.system().classic().event_stream().set_log_level(LogLevel::Debug);
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();

  let actor = kit.spawn(Behaviors::with_timers(move |timers: TimerScheduler<Command>| {
    let monitor = monitor.clone();
    Behaviors::receive_message(move |command| {
      match command {
        | Command::Cancel => {
          // Schedule a zero-delay timer so its TimerMsg is enqueued before cancel runs.
          timers.start_single_timer("k", Command::Tick(1), Duration::ZERO).expect("the scheduler takes the timer");
          timers.cancel("k");
        },
        | Command::Bump => {
          // Schedule a zero-delay timer, then replace it with a new generation.
          timers.start_single_timer("k", Command::Tick(2), Duration::ZERO).expect("the scheduler takes the timer");
          timers.start_single_timer("k", Command::Tick(3), INTERVAL).expect("the scheduler takes the timer");
        },
        | Command::Tick(n) => monitor.tell(Event::Tock(n)),
        | Command::End => return Behaviors::stopped(),
        | _ => return Behaviors::unhandled(),
      }
      Behaviors::same()
    })
  }));

  LoggingTestKit::debug("that has been removed, discarding").expect(kit.system(), || {
    send(&kit, &actor, Command::Cancel);
  });
  probe.expect_no_message_within(Duration::ZERO);

  LoggingTestKit::debug("from old generation").expect(kit.system(), || {
    send(&kit, &actor, Command::Bump);
  });
  clock.elapse_and_run(&kit, INTERVAL);
  probe.expect_message(Event::Tock(3));

  send(&kit, &actor, Command::End);
  probe.expect_terminated(&actor);
}
