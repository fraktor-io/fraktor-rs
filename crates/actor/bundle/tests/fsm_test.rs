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

// Regression cases for `Fsm`.
//
// These are not ported from a Pekko test file and are not counted in the
// ledger. They pin parts of Pekko's `FSM` contract that the two ported cases
// (AbstractFSMActorTest and AbstractFSMWithStashActorTest) do not reach:
//
// - `stay().using(data)` replaces the data without telling the transition
//   handlers, and `goto` into the current state tells them.
// - A `goto` into a state with no state function keeps the machine running in
//   its current state: Pekko's `makeTransition` records the failure through
//   `terminate` but does not stop the actor.
// - The state timeout mark is matched by its generation alone (#356): the
//   case 8 shapes of FSMTimingSpec on a manual clock, with the next state
//   arming no timeout and arming its own.
// - `terminate` works only while no stop reason is recorded (#357,
//   `FSM.scala:933-948`). A move into a state with no state function records
//   the reason, and only a transition that succeeds clears it. The timer
//   operations a handler queued before it panicked reach the scheduler before
//   the cleanup, as Pekko's `startTimer` and `cancelTimer` act at once. A timer
//   left behind by a stopped machine fires once into a dead letter whose
//   sender is `deadLetters`. The expectations are the Pekko values of
//   docs/design/issue-198-fsm-timing-actor-ref.md, sections 11.3 and 11.8.
// - A restart whose new instance fails to start after its machine started a
//   timer leaves no dead letter, as Pekko runs the new instance's `postStop`;
//   a timer the old instance left with the reason recorded still fires once.
//   A machine whose initial state has no state function records the reason
//   in `pre_start`.

use core::time::Duration;

use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::fsm::CurrentState;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmStopReason;
use fraktor_actor_kernel::kernel::actor::fsm::FsmTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::SubscribeTransitionCallBack;
use fraktor_actor_kernel::kernel::actor::fsm::Transition;
use fraktor_actor_kernel::kernel::actor::fsm::FSM_TIMER_MAX_DELAY;
use fraktor_actor_kernel::kernel::actor::logging::{Error, EventSink, LogEvent, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::test_support::fsm::{FsmControl, FsmTimerKind};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::Clock;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use fraktor_testkit::test_kit::TestProbe;

use core::any::Any;
use core::fmt;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "FsmTest";

// In `start`: `stay` adds one to the data, `same` reports the data and goes to
// `start` again, `nowhere` goes to a state with no state function, and `next`
// goes to `next`. Every transition is reported to the probe.
fn counting_fsm(context: &mut ActorContext<'_>, probe: ActorRef) -> Fsm<&'static str, u32> {
  let mut fsm = Fsm::new(context);
  let notices = probe.clone();
  fsm.on_transition(move |context: &mut ActorContext<'_>, from: &&'static str, to: &&'static str| {
    notices.tell(format!("{from}->{to}"), context.self_ref());
  });
  fsm.start_with("start", 0);
  fsm.when(
    "start",
    move |context: &mut ActorContext<'_>, _view: &FsmView<&'static str>, event: &Message, data: &u32| {
      let Some(&received) = event.downcast_ref::<&'static str>() else {
        return Ok(None);
      };
      match received {
        | "stay" => Ok(Some(FsmState::stay().using(data + 1))),
        | "same" => {
          probe.tell(format!("data={data}"), context.self_ref());
          Ok(Some(FsmState::goto("start")))
        },
        | "nowhere" => Ok(Some(FsmState::goto("nowhere"))),
        | "next" => Ok(Some(FsmState::goto("next"))),
        | _ => Ok(None),
      }
    },
  );
  fsm.when("next", |_context: &mut ActorContext<'_>, _view: &FsmView<&'static str>, _event: &Message, _data: &u32| {
    Ok(None)
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

fn expect_text(probe: &mut TestProbe, expected: &str) {
  let received: String = probe.expect_msg_type();
  assert_eq!(received, expected);
}

#[test]
fn stay_using_replaces_the_data_silently_and_goto_the_same_state_notifies() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let probe_ref = probe.ref_handle();
  let fsm = spec.system_mut().actor_of(Props::with_context(move |context| counting_fsm(context, probe_ref.clone())));
  expect_text(&mut probe, "start->start");
  let sender = spec.system().dead_letters();

  fsm.tell("stay", sender.clone());
  fsm.tell("same", sender);

  expect_text(&mut probe, "data=1");
  expect_text(&mut probe, "start->start");
  spec.terminate();
}

#[test]
fn a_goto_into_an_unknown_state_keeps_the_machine_running_in_its_state() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  let probe_ref = probe.ref_handle();
  let fsm = spec.system_mut().actor_of(Props::with_context(move |context| counting_fsm(context, probe_ref.clone())));
  expect_text(&mut probe, "start->start");
  let sender = spec.system().dead_letters();

  fsm.tell("nowhere", sender.clone());
  fsm.tell("next", sender);

  expect_text(&mut probe, "start->next");
  spec.terminate();
}

// ---------------------------------------------------------------------------
// A manual clock and a system whose failures reach the supervisor.
// ---------------------------------------------------------------------------

const CLOCK_SYSTEM_NAME: &str = "FsmClockTest";

/// A clock the test moves by hand. It starts at one second, as the
/// measurements of the design did.
#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64)))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

type Log = Arc<Mutex<Vec<String>>>;

/// A system with `UnwindCatcher`, so a panicking state function fails the
/// actor and its parent's strategy decides, a manual clock, a tester that
/// sends every event and records what it is sent back, and a record of
/// every `DeadLetter` by the name of its sender.
struct World {
  system: ActorSystem,
  clock: ManualClock,
  log: Log,
  dead: Log,
  tester: ActorRef,
}

impl World {
  fn new() -> Self {
    let clock = ManualClock::new();
    Self::with_clock(clock.clone(), Arc::new(clock))
  }

  fn with_clock(clock: ManualClock, installed_clock: Arc<dyn Clock>) -> Self {
    let setup = ActorSystemSetup::empty()
      .and(Dispatchers::new(vec![DispatcherConfig {
        id: CALLING_THREAD_DISPATCHER_ID.to_string(),
        kind: DispatcherKind::CallingThread,
      }]))
      .with_setup(ClockSetup::new(installed_clock));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      CLOCK_SYSTEM_NAME,
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let dead: Log = Log::default();
    let sink = dead.clone();
    let collector = system.function_ref("collector", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        sink.lock().unwrap().push(letter.sender().path().name().to_string());
      }
    });
    system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());
    let log: Log = Log::default();
    let replies = log.clone();
    let tester = system.function_ref("tester", move |_: Option<&ActorRef>, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        replies.lock().unwrap().push(format!("tester {text}"));
      }
    });
    Self { system, clock, log, dead, tester }
  }

  fn guardian(&self) -> ActorRef {
    let path = ActorPath::from_string(&format!("fraktor://{CLOCK_SYSTEM_NAME}"))
      .expect("the root path parses")
      .with_child("user");
    self.system.resolve_actor_ref(&path)
  }

  /// Spawns `factory`'s machine under the user guardian with `strategy`.
  fn spawn<F>(&mut self, factory: F, strategy: SupervisorStrategy) -> ActorRef
  where
    F: Fn(&mut ActorContext<'_>, Log) -> Fsm<u8, u32> + Send + Sync + 'static,
  {
    let log = self.log.clone();
    let props = Props::with_context(move |context| factory(context, log.clone()));
    let parent = self.guardian();
    let actor = self.system.downgrade().try_spawn_child(&parent, props, None, strategy).expect("the child spawns");
    self.system.run_until_idle();
    actor
  }

  /// Spawns `props` under the user guardian with `strategy`, for an actor
  /// that is not a bare machine.
  fn spawn_props(&mut self, props: Props, strategy: SupervisorStrategy) -> ActorRef {
    let parent = self.guardian();
    let actor = self.system.downgrade().try_spawn_child(&parent, props, None, strategy).expect("the child spawns");
    self.system.run_until_idle();
    actor
  }

  fn send(&mut self, actor: &ActorRef, event: &'static str) {
    actor.tell(event, self.tester.clone());
    self.system.run_until_idle();
  }

  fn advance(&mut self, by: Duration) {
    self.clock.advance(by);
    self.system.run_until_idle();
  }

  fn lines(&self, prefix: &str) -> Vec<String> {
    self.log.lock().unwrap().iter().filter(|line| line.starts_with(prefix)).cloned().collect()
  }

  /// The transitions the machine reported. `initialize()` reports `1->1`
  /// once per instance, so a second `1->1` means the actor restarted.
  fn transitions(&self) -> Vec<String> {
    self.lines("T ")
  }

  fn received(&self, event: &str) -> usize {
    let wanted = format!("recv {event}");
    self.log.lock().unwrap().iter().filter(|line| **line == wanted).count()
  }

  fn dead_letters(&self) -> Vec<String> {
    self.dead.lock().unwrap().clone()
  }
}

/// The sender name of a dead letter sent by `deadLetters` itself, as
/// Pekko's `Envelope` turns `noSender` into `deadLetters`.
const DEAD_LETTERS_NAME: &str = "deadLetters";

/// The state with no state function.
const NOWHERE: u8 = 9;

/// A delay one tick of 10 ms past the longest delay Pekko's scheduler
/// takes at its default tick (`FSM_TIMER_MAX_DELAY` plus 1 ns). The #362
/// cases use the constant itself; here only the start failure of `f1`
/// needs a delay over the limit.
const OVER_THE_LIMIT: Duration = Duration::from_nanos(21_474_836_470_000_001);

/// The machine of section 11.3: state 1 has a state function, state 9 has
/// none. Every event is recorded as `recv <event>` and every reported
/// transition as `T <from>-><to>`. The names of the events say what the
/// handler does; a `PoisonPill` timer is sent unwrapped, so when it fires
/// the instance it reaches stops, which is how a test sees from outside
/// that a timer was left behind.
fn reason_machine_uninitialized(context: &mut ActorContext<'_>, log: Log) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, 0);
  let handler_log = log.clone();
  fsm.when(1, move |context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    let text = event.downcast_ref::<&'static str>().copied().unwrap_or("?");
    handler_log.lock().unwrap().push(format!("recv {text}"));
    let start =
      |name: &str, message: &'static str, delay: Duration| view.start_single_timer(name, Message::new(message), delay);
    match text {
      | "miss" => Ok(Some(FsmState::goto(NOWHERE))),
      | "stay" => Ok(Some(FsmState::stay())),
      | "arm-miss" => {
        start("t", "tick", Duration::from_millis(100))?;
        Ok(Some(FsmState::goto(NOWHERE)))
      },
      | "arm-repeat-miss" => {
        view.start_timer_with_fixed_delay("t", Message::new("tick"), Duration::from_millis(100))?;
        Ok(Some(FsmState::goto(NOWHERE)))
      },
      | "active?" => {
        handler_log.lock().unwrap().push(format!("t active={}", view.is_timer_active("t")));
        Ok(Some(FsmState::goto(NOWHERE)))
      },
      | "stop-arm-miss" => {
        start("t", "tick", Duration::from_millis(100))?;
        context.stop(&context.self_ref());
        Ok(Some(FsmState::goto(NOWHERE)))
      },
      | "arm-x-pp" => {
        view.start_single_timer("x", Message::new(PoisonPill), Duration::from_millis(100))?;
        Ok(Some(FsmState::stay()))
      },
      | "arm-x-pp-miss" => {
        view.start_single_timer("x", Message::new(PoisonPill), Duration::from_millis(100))?;
        Ok(Some(FsmState::goto(NOWHERE)))
      },
      | "arm-x" => {
        start("x", "tick-x", Duration::from_millis(100))?;
        Ok(Some(FsmState::stay()))
      },
      | "start-x-panic" => {
        start("x", "tick-x", Duration::from_millis(100))?;
        panic!("the handler fails after it starts x");
      },
      | "start-x-pp-panic" => {
        view.start_single_timer("x", Message::new(PoisonPill), Duration::from_millis(100))?;
        panic!("the handler fails after it starts x");
      },
      | "cancel-x-panic" => {
        view.cancel_timer("x");
        panic!("the handler fails after it cancels x");
      },
      | "arm-p-pp-miss" => {
        view.start_single_timer("p", Message::new(PoisonPill), Duration::from_secs(1))?;
        Ok(Some(FsmState::goto(NOWHERE)))
      },
      | "new-arm-p" => {
        start("p", "tick-p", Duration::from_secs(5))?;
        Ok(Some(FsmState::stay()))
      },
      | "new-cancel-p" => {
        view.cancel_timer("p");
        Ok(Some(FsmState::stay()))
      },
      | "fail" => panic!("the handler fails"),
      | _ => Ok(Some(FsmState::stay())),
    }
  });
  fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
    log.lock().unwrap().push(format!("T {from}->{to}"));
  });
  fsm
}

fn reason_machine(context: &mut ActorContext<'_>, log: Log) -> Fsm<u8, u32> {
  let mut fsm = reason_machine_uninitialized(context, log);
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

fn restarting() -> SupervisorStrategy {
  SupervisorStrategy::default_strategy()
}

fn stopping() -> SupervisorStrategy {
  SupervisorStrategy::stopping_strategy()
}

const RESTARTED: [&str; 2] = ["T 1->1", "T 1->1"];

// ---------------------------------------------------------------------------
// #356: the state timeout mark is matched by its generation alone.
// ---------------------------------------------------------------------------

/// The `Tock` of FSMTimingSpec case 8, the named timer's message.
const TOCK: &str = "tock";

// Case 8 of FSMTimingSpec on a manual clock (section 10.2 and 11.2). In
// state 0, which has no timeout, `go` starts the named single timer "named"
// (`tock`, 100 ms) and goes to state 1, whose own timeout is also 100 ms,
// so the named timer is reserved first and fires first. In state 1,
// `tock` goes to state 2: with `rearm` it enters with state 2's own timeout
// of 300 ms, otherwise with `for_max(Infinite)`. A state timeout in state 1
// or 2 is recorded as `timed-out <state>`; state 2 then goes to state 0.
fn case_8_machine(context: &mut ActorContext<'_>, log: Log, rearm: bool) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, 0);
  fsm.when(0, |_context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
    if event.downcast_ref::<&'static str>() == Some(&"go") {
      view.start_single_timer("named", Message::new(TOCK), Duration::from_millis(100))?;
      return Ok(Some(FsmState::goto(1)));
    }
    Ok(Some(FsmState::stay()))
  });
  let in_one = log.clone();
  fsm.when_with_state_timeout(
    1,
    Some(Duration::from_millis(100)),
    move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
      if event.is::<StateTimeout>() {
        in_one.lock().unwrap().push("timed-out 1".to_string());
        return Ok(Some(FsmState::stay()));
      }
      if event.downcast_ref::<&'static str>() == Some(&TOCK) {
        let next = FsmState::goto(2);
        return Ok(Some(if rearm { next } else { next.for_max(FsmTimeout::Infinite) }));
      }
      Ok(Some(FsmState::stay()))
    },
  );
  let in_two = log;
  fsm.when_with_state_timeout(
    2,
    Some(Duration::from_millis(300)),
    move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
      if event.is::<StateTimeout>() {
        in_two.lock().unwrap().push("timed-out 2".to_string());
        return Ok(Some(FsmState::goto(0)));
      }
      Ok(Some(FsmState::stay()))
    },
  );
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

// #356, the shape that arms nothing: the stale state timeout mark of state
// 1 arrives after `tock` moved the machine to state 2 for `Infinite`, and
// is dropped. Green before and after the fix; it fails on a machine that
// forgets to advance the generation on a named mark once the
// `state_timer_armed` guard is gone (mutation M05, section 11.2).
#[test]
fn case_8_a_stale_state_timeout_is_dropped_when_the_next_state_arms_nothing() {
  let mut world = World::new();
  let actor = world.spawn(|context: &mut ActorContext<'_>, log| case_8_machine(context, log, false), restarting());
  world.send(&actor, "go");

  world.advance(Duration::from_millis(100));
  assert!(world.lines("timed-out").is_empty(), "a stale state timeout was accepted: {:?}", world.lines("timed-out"));

  world.advance(Duration::from_secs(1));
  assert!(world.lines("timed-out").is_empty(), "a state timeout fired for Infinite: {:?}", world.lines("timed-out"));
}

// #356, the shape that arms again: the stale mark is dropped, and state 2's
// own timeout fires exactly once at its deadline (the positive control that
// state 2 really armed).
#[test]
fn case_8_a_stale_state_timeout_is_dropped_and_the_new_one_fires_once() {
  let mut world = World::new();
  let actor = world.spawn(|context: &mut ActorContext<'_>, log| case_8_machine(context, log, true), restarting());
  world.send(&actor, "go");

  world.advance(Duration::from_millis(100));
  assert!(world.lines("timed-out").is_empty(), "a stale state timeout was accepted: {:?}", world.lines("timed-out"));

  world.advance(Duration::from_millis(300));
  assert_eq!(world.lines("timed-out"), ["timed-out 2"]);

  world.advance(Duration::from_millis(300));
  assert_eq!(world.lines("timed-out"), ["timed-out 2"]);
}

// ---------------------------------------------------------------------------
// #357: `terminate` and the stop reason.
// ---------------------------------------------------------------------------

// 0 (control): the first move into a state with no state function runs
// `terminate`, which cancels the timer the same handler started.
#[test]
fn the_first_move_into_a_missing_state_cancels_the_timers() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "arm-miss");
  world.send(&actor, "active?");
  assert_eq!(world.lines("t active"), ["t active=false"]);

  world.advance(Duration::from_millis(200));
  assert_eq!(world.received("tick"), 0);
}

// 1: once a move into a missing state has recorded the stop reason, a
// second one does not run `terminate`, so the timer started before it stays
// active and fires into the state function.
#[test]
fn a_second_move_into_a_missing_state_keeps_the_timers() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-miss");
  world.send(&actor, "active?");
  assert_eq!(world.lines("t active"), ["t active=true"]);

  world.advance(Duration::from_millis(100));
  assert_eq!(world.received("tick"), 1);
}

// The reason clears on a transition that succeeds: after a `stay`, the next
// move into a missing state runs `terminate` again. Paired with 1.
#[test]
fn a_successful_transition_clears_the_stop_reason() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-miss");
  world.send(&actor, "stay");
  world.send(&actor, "miss");
  world.send(&actor, "active?");
  assert_eq!(world.lines("t active"), ["t active=false"]);

  world.advance(Duration::from_millis(200));
  assert_eq!(world.received("tick"), 0);
}

// 2 and c2: with the reason recorded, `postStop`'s `terminate` does nothing
// either, so the timer fires once after the stop. The dead letter's sender
// is `deadLetters`, not the tester whose event armed the timer.
#[test]
fn a_timer_left_by_a_stop_with_the_reason_recorded_fires_once_into_a_dead_letter() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "stop-arm-miss");
  assert!(world.system.is_actor_terminated(&actor));
  assert!(world.dead_letters().is_empty(), "{:?}", world.dead_letters());

  world.advance(Duration::from_millis(200));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// 3 and c3: the same after `system.stop`. The events come from the tester,
// and the dead letter's sender is still `deadLetters`.
#[test]
fn a_timer_left_by_system_stop_with_the_reason_recorded_fires_once_into_a_dead_letter() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-miss");
  world.system.stop(&actor);
  world.system.run_until_idle();
  assert!(world.system.is_actor_terminated(&actor));
  assert!(world.dead_letters().is_empty(), "{:?}", world.dead_letters());

  world.advance(Duration::from_millis(200));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// 3r: a repeating timer left behind fires once into a dead letter and stops
// there, as Pekko's repeating task ends when its receiver is terminated.
#[test]
fn a_repeating_timer_left_by_a_stop_fires_only_once() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-repeat-miss");
  world.system.stop(&actor);
  world.system.run_until_idle();

  for _ in 0..5 {
    world.advance(Duration::from_millis(100));
  }
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// 4 and b3: with the reason recorded, the restart's `postStop` does not
// cancel the old instance's `PoisonPill` timer, which then stops the new
// instance.
#[test]
fn a_timer_left_by_a_restart_with_the_reason_recorded_reaches_the_new_instance() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-p-pp-miss");
  world.send(&actor, "fail");
  assert_eq!(world.transitions(), RESTARTED);
  assert!(!world.system.is_actor_terminated(&actor));

  world.advance(Duration::from_secs(1));
  assert!(world.system.is_actor_terminated(&actor), "the old instance's PoisonPill did not fire");
}

// b1: the old instance's timer runs apart from the new instance's timer of
// the same name: the new instance starting "p" does not replace it.
#[test]
fn a_new_instance_starting_the_same_name_leaves_the_old_instances_timer() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-p-pp-miss");
  world.send(&actor, "fail");
  world.send(&actor, "new-arm-p");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_secs(1));
  assert!(world.system.is_actor_terminated(&actor), "the new instance's start replaced the old instance's timer");
}

// b2: nor does the new instance cancelling "p" cancel it.
#[test]
fn a_new_instance_cancelling_the_same_name_leaves_the_old_instances_timer() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-p-pp-miss");
  world.send(&actor, "fail");
  world.send(&actor, "new-cancel-p");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_secs(1));
  assert!(world.system.is_actor_terminated(&actor), "the new instance's cancel cancelled the old instance's timer");
}

// a1: a cancel queued before the handler panicked takes effect, as Pekko's
// `cancelTimer` cancels at once: the `PoisonPill` timer does not reach the
// restarted instance.
#[test]
fn a_cancel_before_a_panic_takes_effect() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "arm-x-pp");
  world.send(&actor, "cancel-x-panic");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_millis(200));
  assert!(!world.system.is_actor_terminated(&actor), "a cancelled PoisonPill timer stopped the new instance");
}

// a3: the same with the reason recorded; the cancel does not depend on it.
#[test]
fn a_cancel_before_a_panic_takes_effect_with_the_reason_recorded() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-x-pp-miss");
  world.send(&actor, "cancel-x-panic");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_millis(200));
  assert!(!world.system.is_actor_terminated(&actor), "a cancelled PoisonPill timer stopped the new instance");
}

// a2p (control of a6p): a cancel before a panic under the stopping strategy
// leaves no timer to fire after the stop.
#[test]
fn a_cancel_before_a_panic_leaves_no_dead_letter_after_the_stop() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, stopping());
  world.send(&actor, "arm-x");
  world.send(&actor, "cancel-x-panic");
  assert!(world.system.is_actor_terminated(&actor));

  world.advance(Duration::from_millis(200));
  assert!(world.dead_letters().is_empty(), "{:?}", world.dead_letters());
}

// a4: a start queued before the handler panicked reaches the scheduler, as
// Pekko's `startTimer` schedules at once, and with the reason recorded the
// restart's `terminate` does not cancel it: the `PoisonPill` stops the new
// instance.
#[test]
fn a_start_before_a_panic_with_the_reason_recorded_survives_the_restart() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "start-x-pp-panic");
  assert_eq!(world.transitions(), RESTARTED);

  world.advance(Duration::from_millis(200));
  assert!(world.system.is_actor_terminated(&actor), "the PoisonPill timer started before the panic was lost");
}

// a6p: the same under the stopping strategy, with an ordinary message: the
// timer fires once after the stop into a dead letter from `deadLetters`.
#[test]
fn a_start_before_a_panic_with_the_reason_recorded_fires_after_the_stop() {
  let mut world = World::new();
  let actor = world.spawn(reason_machine, stopping());
  world.send(&actor, "miss");
  world.send(&actor, "start-x-panic");
  assert!(world.system.is_actor_terminated(&actor));

  world.advance(Duration::from_millis(200));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// f1: a machine that fails to start does not run `postStop`, as Pekko clears
// the actor of a failed creation (`clearOutActorIfNonNull`), so the timer the
// initial transition started is left behind and fires once into a dead
// letter from `deadLetters`. The start fails because state 1's own timeout
// is over the limit Pekko's scheduler takes (#362).
#[test]
fn a_timer_started_before_a_failed_start_fires_once_into_a_dead_letter() {
  let mut world = World::new();
  let actor = world.spawn(
    |context: &mut ActorContext<'_>, log| {
      let mut fsm = reason_machine_uninitialized(context, log);
      fsm.on_transition_with_view(|_context: &mut ActorContext<'_>, view: &FsmView<u8>, _from: &u8, _to: &u8| {
        view.start_single_timer("s", Message::new("tick-s"), Duration::from_millis(100))?;
        Ok(())
      });
      fsm.when_with_state_timeout(
        1,
        Some(OVER_THE_LIMIT),
        |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| Ok(None),
      );
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    },
    restarting(),
  );
  assert!(world.system.is_actor_terminated(&actor), "the machine started with a state timeout over the limit");

  world.advance(Duration::from_millis(200));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME]);
}

// ---------------------------------------------------------------------------
// #357: a restart whose new instance fails to start.
// ---------------------------------------------------------------------------

/// `reason_machine` with the timer `s` (300 ms) started on every reported
/// transition, the initial one of each instance included.
fn reason_machine_arming_s(context: &mut ActorContext<'_>, log: Log) -> Fsm<u8, u32> {
  let mut fsm = reason_machine_uninitialized(context, log);
  fsm.on_transition_with_view(|_context: &mut ActorContext<'_>, view: &FsmView<u8>, _from: &u8, _to: &u8| {
    view.start_single_timer("s", Message::new("tick-s"), Duration::from_millis(300))?;
    Ok(())
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

/// An actor that wraps a machine and hands it every lifecycle call. Its
/// own `pre_start` panics after the machine has started when `fail_start`
/// is set, so the machine's start, and the timer `s` it started, have
/// already happened when the start fails.
struct Wrapper {
  machine: Fsm<u8, u32>,
  fail_start: bool,
}

impl Actor for Wrapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.machine.pre_start(context)?;
    assert!(!self.fail_start, "the wrapper fails to start after the machine started s");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.machine.receive(context, message)?;
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.machine.post_stop_with_context(context)?;
    Ok(())
  }
}

/// The props of a `Wrapper` whose second and later instances fail to
/// start, so a restart fails.
fn failing_restart_props(log: Log) -> Props {
  let instances = Arc::new(AtomicUsize::new(0));
  Props::with_context(move |context| {
    let instance = instances.fetch_add(1, Ordering::SeqCst) + 1;
    Wrapper { machine: reason_machine_arming_s(context, log.clone()), fail_start: instance >= 2 }
  })
}

// r1: the new instance of a restart started `s`, then its start failed.
// Pekko has already put the new instance in the cell (`ActorCell.newActor`,
// `ActorCell.scala:652`) when `postRestart` throws, so the stop runs its
// `postStop` (`FaultHandling.scala:254`), whose `terminate` cancels `s`:
// no dead letter.
#[test]
fn a_timer_started_by_the_new_instance_of_a_failed_restart_does_not_fire() {
  let mut world = World::new();
  let props = failing_restart_props(world.log.clone());
  let actor = world.spawn_props(props, restarting());
  world.send(&actor, "fail");
  assert_eq!(world.transitions(), RESTARTED, "the new instance's machine did not start");
  assert!(world.system.is_actor_terminated(&actor), "the failed restart did not stop the actor");

  world.advance(Duration::from_millis(450));
  assert!(world.dead_letters().is_empty(), "{:?}", world.dead_letters());
}

// r2: the old instance left `t` (100 ms) behind with the stop reason
// recorded, then the restart failed after the new instance started `s`
// (300 ms). `t` fires once into a dead letter, as the old instance's
// `terminate` did nothing; `s` is cancelled by the new instance's
// `postStop`, so no second dead letter follows.
#[test]
fn a_failed_restart_leaves_only_the_timer_the_old_instance_left_with_the_reason_recorded() {
  let mut world = World::new();
  let props = failing_restart_props(world.log.clone());
  let actor = world.spawn_props(props, restarting());
  world.send(&actor, "miss");
  world.send(&actor, "arm-miss");
  world.send(&actor, "fail");
  assert_eq!(world.transitions(), RESTARTED, "the new instance's machine did not start");
  assert!(world.system.is_actor_terminated(&actor), "the failed restart did not stop the actor");

  world.advance(Duration::from_millis(150));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME], "the old instance's t did not fire once");

  world.advance(Duration::from_millis(300));
  assert_eq!(world.dead_letters(), [DEAD_LETTERS_NAME], "the new instance's s fired after the failed restart");
}

const RESTART_TIMER: &str = "restart-instance-2-tick";
const RESTART_TIMER_DELAY: Duration = Duration::from_millis(300);

#[derive(Clone, Copy)]
enum RestartTimerPayload {
  Ordinary,
  PoisonPill,
}

fn numbered_restart_fsm_uninitialized(
  context: &mut ActorContext<'_>,
  log: &Log,
  number: usize,
  timer: RestartTimerPayload,
) -> Fsm<u8, u32> {
  let mut fsm = reason_machine_uninitialized(context, log.clone());
  let log = log.clone();
  fsm.on_transition_with_view(move |_: &mut ActorContext<'_>, view: &FsmView<u8>, _: &u8, _: &u8| {
    log.lock().unwrap().push(format!("initial transition({number})"));
    if number == 2 {
      let message = match timer {
        | RestartTimerPayload::Ordinary => Message::new(RESTART_TIMER),
        | RestartTimerPayload::PoisonPill => Message::new(PoisonPill),
      };
      view.start_single_timer("restart-instance-2", message, RESTART_TIMER_DELAY)?;
    }
    Ok(())
  });
  fsm
}

fn numbered_restart_fsm(
  context: &mut ActorContext<'_>,
  log: &Log,
  number: usize,
  timer: RestartTimerPayload,
) -> Fsm<u8, u32> {
  let mut fsm = numbered_restart_fsm_uninitialized(context, log, number, timer);
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

// The ordinary timer is reported with its named marker. The suppressed
// control keeps its special payload and names the dead letters handle.
fn observe_restart_timer(
  world: &mut World,
  target: &ActorRef,
  payload: RestartTimerPayload,
) -> Arc<Mutex<(usize, usize)>> {
  let seen = Arc::new(Mutex::new((0, 0)));
  let recorded = Arc::clone(&seen);
  let target = target.clone();
  let dead_letters = world.system.dead_letters();
  let listener = world.system.function_ref("restart-timer", move |_: Option<&ActorRef>, message: Message| {
    if message.downcast_ref::<DeadLetter>().is_some_and(|letter| {
      letter.recipient() == &target
        && letter.sender() == &dead_letters
        && match payload {
          | RestartTimerPayload::PoisonPill => letter.message().downcast_ref::<PoisonPill>() == Some(&PoisonPill),
          | RestartTimerPayload::Ordinary => letter.message().payload_type_name().ends_with("::FsmTimerMark"),
        }
    }) {
      recorded.lock().unwrap().0 += 1;
    }
    if message.downcast_ref::<SuppressedDeadLetter>().is_some_and(|letter| {
      letter.recipient() == &dead_letters
        && letter.sender() == &dead_letters
        && match payload {
          | RestartTimerPayload::PoisonPill => letter.message().downcast_ref::<PoisonPill>() == Some(&PoisonPill),
          | RestartTimerPayload::Ordinary => letter.message() == RESTART_TIMER,
        }
    }) {
      recorded.lock().unwrap().1 += 1;
    }
  });
  let stream = world.system.event_stream();
  stream.subscribe(Some(listener.clone()), EventClass::of::<DeadLetter>());
  stream.subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>());
  seen
}

struct FailClockRead {
  clock: ManualClock,
  reads_until_failure: Arc<Mutex<usize>>,
}

impl Clock for FailClockRead {
  fn monotonic(&self) -> Duration {
    let fail = {
      let mut reads = self.reads_until_failure.lock().unwrap();
      let fail = *reads == 1;
      *reads = reads.saturating_sub(1);
      fail
    };
    assert!(!fail, "injected failure after the new FSM's timer was reserved");
    self.clock.monotonic()
  }
}

fn reserved_timer_reports_after_failed_restart(payload: RestartTimerPayload) -> (usize, usize) {
  let clock = ManualClock::new();
  let reads_until_failure = Arc::new(Mutex::new(0));
  let installed =
    Arc::new(FailClockRead { clock: clock.clone(), reads_until_failure: Arc::clone(&reads_until_failure) });
  let mut world = World::with_clock(clock, installed);
  let arming = Arc::clone(&reads_until_failure);
  let instances = AtomicUsize::new(0);
  let actor = world.spawn(
    move |context: &mut ActorContext<'_>, log| {
      let number = instances.fetch_add(1, Ordering::SeqCst) + 1;
      let mut fsm = numbered_restart_fsm_uninitialized(context, &log, number, payload);
      if number == 2 {
        let arming = Arc::clone(&arming);
        fsm.on_transition(move |_: &mut ActorContext<'_>, _: &u8, _: &u8| {
          // The call that started the named timer has read the clock. The next
          // read is the one for the state timeout, outside the callback.
          *arming.lock().unwrap() = 1;
        });
        fsm.when_with_state_timeout(1, Some(Duration::from_secs(1)), |_, _, _, _| Ok(None));
      }
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    },
    restarting(),
  );
  let timer = observe_restart_timer(&mut world, &actor, payload);
  assert_eq!(world.lines("initial transition"), ["initial transition(1)"]);

  world.send(&actor, "fail");
  assert_eq!(world.lines("initial transition"), ["initial transition(1)", "initial transition(2)"]);
  assert_eq!(*reads_until_failure.lock().unwrap(), 0, "the injected initialization failure was reached");
  assert!(world.system.is_actor_terminated(&actor));
  assert_eq!(*timer.lock().unwrap(), (0, 0));
  world.advance(RESTART_TIMER_DELAY);
  world.advance(RESTART_TIMER_DELAY);
  let reports = *timer.lock().unwrap();
  reports
}

#[test]
fn issue301_uninstalled_fsm_leaves_its_reserved_timer_to_dead_letters() {
  assert_eq!(reserved_timer_reports_after_failed_restart(RestartTimerPayload::Ordinary), (1, 0));
}

#[test]
fn issue301_failed_restart_keeps_the_suppression_of_a_reserved_poison_pill() {
  assert_eq!(
    reserved_timer_reports_after_failed_restart(RestartTimerPayload::PoisonPill),
    (0, 1),
    "a stopped actor's reserved PoisonPill must follow normal dead-letter suppression"
  );
}

#[test]
fn issue301_failed_restart_flushes_a_timer_queued_by_bare_fsm_initialization() {
  let mut world = World::new();
  let instances = AtomicUsize::new(0);
  let actor = world.spawn(
    move |context: &mut ActorContext<'_>, log| {
      let number = instances.fetch_add(1, Ordering::SeqCst) + 1;
      let mut fsm = numbered_restart_fsm_uninitialized(context, &log, number, RestartTimerPayload::Ordinary);
      if number == 2 {
        fsm.on_transition(|_: &mut ActorContext<'_>, _: &u8, _: &u8| {
          panic!("instance 2 initialization fails with a timer queued")
        });
      }
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    },
    restarting(),
  );
  let timer = observe_restart_timer(&mut world, &actor, RestartTimerPayload::Ordinary);
  world.send(&actor, "fail");
  assert_eq!(world.lines("initial transition"), ["initial transition(1)", "initial transition(2)"]);
  assert!(world.system.is_actor_terminated(&actor));
  assert_eq!(*timer.lock().unwrap(), (0, 0));
  world.advance(RESTART_TIMER_DELAY);
  world.advance(RESTART_TIMER_DELAY);
  assert_eq!(*timer.lock().unwrap(), (1, 0), "the initialization unwind must retain one named timer");
}

struct NumberedRestartWrapper {
  machine: Fsm<u8, u32>,
  number: usize,
  log: Log,
}

impl Actor for NumberedRestartWrapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.machine.pre_start(context)?;
    assert!(self.number != 2, "instance 2 wrapper fails after FSM startup returned");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.machine.receive(context, message)?;
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.lock().unwrap().push(format!("wrapper post_stop({})", self.number));
    self.machine.post_stop_with_context(context)?;
    Ok(())
  }
}

#[test]
fn issue301_installed_fsm_wrapper_stops_and_cancels_its_reserved_timer() {
  let mut world = World::new();
  let log = world.log.clone();
  let instances = AtomicUsize::new(0);
  let actor = world.spawn_props(
    Props::with_context(move |context| {
      let number = instances.fetch_add(1, Ordering::SeqCst) + 1;
      NumberedRestartWrapper {
        machine: numbered_restart_fsm(context, &log, number, RestartTimerPayload::Ordinary),
        number,
        log: log.clone(),
      }
    }),
    restarting(),
  );
  let timer = observe_restart_timer(&mut world, &actor, RestartTimerPayload::Ordinary);

  world.send(&actor, "fail");
  assert_eq!(world.lines("initial transition"), ["initial transition(1)", "initial transition(2)"]);
  assert!(world.system.is_actor_terminated(&actor));
  world.advance(RESTART_TIMER_DELAY);
  world.advance(RESTART_TIMER_DELAY);
  assert_eq!(*timer.lock().unwrap(), (0, 0), "instance 2's timer must be cancelled");
  assert_eq!(
    world.lines("wrapper post_stop"),
    ["wrapper post_stop(1)", "wrapper post_stop(2)"],
    "cancelling the reserved timer must come from the installed wrapper's final hook"
  );
}

// 5 (`TestFsmRef`): `set_state` into a missing state runs `terminate` as a
// transition from inside does, with the same stop reason.
#[test]
fn test_fsm_ref_set_state_into_a_missing_state_follows_the_stop_reason() {
  let mut world = World::new();
  let fsm = TestFsmRef::new(&mut world.system, |context| reason_machine(context, Log::default()));
  world.system.run_until_idle();
  fsm.start_single_timer("x", Message::new("tick-x"), Duration::from_secs(60));
  world.system.run_until_idle();
  fsm.tell("miss", world.tester.clone());
  world.system.run_until_idle();
  assert!(!fsm.is_timer_active("x"), "the first move into a missing state left x active");

  fsm.start_single_timer("y", Message::new("tick-y"), Duration::from_secs(60));
  fsm.set_state(Some(NOWHERE), None, None);
  world.system.run_until_idle();
  assert!(fsm.is_timer_active("y"), "a move with the reason recorded cancelled y");

  fsm.set_state(Some(1), None, None);
  fsm.set_state(Some(NOWHERE), None, None);
  world.system.run_until_idle();
  assert!(!fsm.is_timer_active("y"), "a move after a successful transition left y active");
}

// The initial state has no state function: `pre_start` records the stop
// reason through `terminate`, as `initialize()` goes through
// `makeTransition` in Pekko (`FSM.scala:886-888`). With the reason
// recorded, a later `set_state` into the same missing state does not run
// `terminate`, so the timer started in between stays active.
#[test]
fn a_machine_starting_in_a_missing_state_records_the_stop_reason() {
  let mut world = World::new();
  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<u8, u32> = Fsm::new(context);
    fsm.start_with(NOWHERE, 0);
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
      Ok(Some(FsmState::stay()))
    });
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  world.system.run_until_idle();
  fsm.start_single_timer("x", Message::new("tick-x"), Duration::from_secs(60));
  world.system.run_until_idle();
  assert!(fsm.is_timer_active("x"), "x did not start");

  fsm.set_state(Some(NOWHERE), None, None);
  world.system.run_until_idle();
  assert!(fsm.is_timer_active("x"), "a move with the reason recorded at the start cancelled x");
}

// ---------------------------------------------------------------------------
// #448: events in a state with no state function fail to the supervisor
// before `when_unhandled` or the default unhandled warning.
// ---------------------------------------------------------------------------

struct UnregisteredStateParent {
  strategy: SupervisorStrategy,
  child_props: Option<Props>,
  child_slot: Arc<Mutex<Option<ActorRef>>>,
  terminated: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for UnregisteredStateParent {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let props = self.child_props.take().expect("parent spawns its child once");
    let child = context.actor_of(props, "fsm").expect("parent spawns its child");
    context.watch(&child)?;
    *self.child_slot.lock().unwrap() = Some(child);
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      self.terminated.lock().unwrap().push(terminated.target().clone());
    };
    Ok(())
  }
}

fn spawn_under_parent(
  world: &mut World,
  strategy: SupervisorStrategy,
  child_props: Props,
) -> (ActorRef, Arc<Mutex<Vec<ActorRef>>>) {
  let child_slot = Arc::new(Mutex::new(None));
  let terminated = Arc::new(Mutex::new(Vec::new()));
  let props_slot = Arc::new(Mutex::new(Some(child_props)));
  let slot_for_parent = Arc::clone(&child_slot);
  let terminated_for_parent = Arc::clone(&terminated);
  let _parent = world.system.actor_of(Props::new(move || UnregisteredStateParent {
    strategy: strategy.clone(),
    child_props: props_slot.lock().unwrap().take(),
    child_slot: Arc::clone(&slot_for_parent),
    terminated: Arc::clone(&terminated_for_parent),
  }));
  world.system.run_until_idle();
  let child = child_slot.lock().unwrap().clone().expect("parent pre_start spawned the child");
  (child, terminated)
}

fn subscribe_log_events(world: &mut World) -> (Log, Log) {
  let warnings: Log = Log::default();
  let errors: Log = Log::default();
  let warning_sink = Arc::clone(&warnings);
  let error_sink = Arc::clone(&errors);
  let listener = world.system.function_ref("log-events", move |_: Option<&ActorRef>, message: Message| {
    if let Some(warning) = message.downcast_ref::<Warning>() {
      warning_sink.lock().unwrap().push(warning.message().expect("the event carries a message").to_string());
    }
    if let Some(error) = message.downcast_ref::<Error>() {
      error_sink.lock().unwrap().push(error.message().expect("the event carries a message").to_string());
    }
  });
  let stream = world.system.event_stream();
  stream.subscribe(Some(listener.clone()), EventClass::of::<Warning>());
  stream.subscribe(Some(listener), EventClass::of::<Error>());
  (warnings, errors)
}

struct UnregisteredRestartWrapper {
  machine: Fsm<u8, u32>,
  post_stop_calls: Arc<AtomicUsize>,
}

impl Actor for UnregisteredRestartWrapper {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.machine.pre_start(context)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.machine.receive(context, message)?;
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.post_stop_calls.fetch_add(1, Ordering::SeqCst);
    self.machine.post_stop_with_context(context)?;
    Ok(())
  }
}

#[derive(Clone, PartialEq, Eq)]
struct MissingState;

#[test]
fn event_in_unregistered_state_with_when_unhandled_fails_to_supervisor_without_calling_when_unhandled() {
  for call_initialize in [false, true] {
    let mut world = World::new();
    let (_warnings, errors) = subscribe_log_events(&mut world);
    let unhandled_calls = Arc::new(AtomicUsize::new(0));
    let transitions = Arc::new(AtomicUsize::new(0));
    let unhandled_for_fsm = Arc::clone(&unhandled_calls);
    let transitions_for_fsm = Arc::clone(&transitions);

    let (child, terminated) = spawn_under_parent(
      &mut world,
      stopping(),
      Props::with_context(move |context| {
        let mut fsm: Fsm<u8, u32> = Fsm::new(context);
        fsm.start_with(NOWHERE, 0);
        fsm.with_state_display();
        fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
          Ok(Some(FsmState::stay()))
        });
        let unhandled = Arc::clone(&unhandled_for_fsm);
        fsm.when_unhandled(
          move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
            unhandled.fetch_add(1, Ordering::SeqCst);
            Ok(Some(FsmState::goto(1)))
          },
        );
        let transition_count = Arc::clone(&transitions_for_fsm);
        fsm.on_transition(move |_context: &mut ActorContext<'_>, _from: &u8, _to: &u8| {
          transition_count.fetch_add(1, Ordering::SeqCst);
        });
        if call_initialize {
          fsm.initialize(context).expect("the machine enters its first state");
        }
        fsm
      }),
    );

    world.send(&child, "go");

    assert_eq!(
      unhandled_calls.load(Ordering::SeqCst),
      0,
      "when_unhandled must not run in unregistered state (initialize={call_initialize})"
    );
    assert_eq!(
      transitions.load(Ordering::SeqCst),
      0,
      "no transition may occur from unregistered state (initialize={call_initialize})"
    );
    let recorded_errors = errors.lock().unwrap().clone();
    if call_initialize {
      assert_eq!(
        recorded_errors.len(),
        2,
        "expected initialize missing-state Error followed by supervision Error, got {recorded_errors:?}"
      );
      assert_eq!(recorded_errors[0], "Next state 9 does not exist");
      assert!(
        recorded_errors[1].contains("key not found: 9"),
        "expected 'key not found: 9' in supervision Error (initialize=true), got {:?}",
        recorded_errors[1]
      );
    } else {
      assert_eq!(
        recorded_errors.len(),
        1,
        "expected one supervision Error (initialize=false), got {recorded_errors:?}"
      );
      assert!(
        recorded_errors[0].contains("key not found: 9"),
        "expected 'key not found: 9' in supervision Error (initialize=false), got {:?}",
        recorded_errors[0]
      );
    }
    assert!(
      world.system.is_actor_terminated(&child),
      "parent Stop strategy must stop the FSM child (initialize={call_initialize})"
    );
    assert_eq!(
      *terminated.lock().unwrap(),
      vec![child],
      "parent must receive Terminated for the stopped FSM child (initialize={call_initialize})"
    );
  }
}

#[test]
fn event_in_unregistered_state_without_when_unhandled_fails_without_warning() {
  let mut world = World::new();
  let (warnings, errors) = subscribe_log_events(&mut world);

  let (child, terminated) = spawn_under_parent(
    &mut world,
    stopping(),
    Props::with_context(|context| {
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(NOWHERE, 0);
      fsm.with_state_display();
      fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
        Ok(Some(FsmState::stay()))
      });
      fsm
    }),
  );

  world.send(&child, "go");

  let recorded_warnings = warnings.lock().unwrap().clone();
  assert!(recorded_warnings.is_empty(), "default unhandled Warning must not be published, got {recorded_warnings:?}");
  let recorded_errors = errors.lock().unwrap().clone();
  assert_eq!(recorded_errors.len(), 1, "expected one supervision Error, got {recorded_errors:?}");
  assert!(
    recorded_errors[0].contains("key not found: 9"),
    "expected 'key not found: 9' in supervision Error, got {:?}",
    recorded_errors[0]
  );
  assert!(world.system.is_actor_terminated(&child), "parent Stop strategy must stop the FSM child");
  assert_eq!(*terminated.lock().unwrap(), vec![child]);
}

#[test]
fn event_in_unregistered_state_triggers_supervisor_restart() {
  let mut world = World::new();
  let (_warnings, errors) = subscribe_log_events(&mut world);
  let creations = Arc::new(AtomicUsize::new(0));
  let post_stop_calls = Arc::new(AtomicUsize::new(0));
  let unhandled_calls = Arc::new(AtomicUsize::new(0));
  let creations_for_factory = Arc::clone(&creations);
  let post_stop_for_factory = Arc::clone(&post_stop_calls);
  let unhandled_for_factory = Arc::clone(&unhandled_calls);

  let (child, _terminated) = spawn_under_parent(
    &mut world,
    SupervisorStrategy::one_for_one(3),
    Props::with_context(move |context| {
      creations_for_factory.fetch_add(1, Ordering::SeqCst);
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(NOWHERE, 0);
      fsm.with_state_display();
      fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
        Ok(Some(FsmState::stay()))
      });
      let unhandled = Arc::clone(&unhandled_for_factory);
      fsm.when_unhandled(move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
        unhandled.fetch_add(1, Ordering::SeqCst);
        Ok(Some(FsmState::goto(1)))
      });
      UnregisteredRestartWrapper { machine: fsm, post_stop_calls: Arc::clone(&post_stop_for_factory) }
    }),
  );

  // Arm a timer while `stop_reason_recorded == false` (no `initialize()`), so
  // `post_stop_with_context` -> `terminate` on restart cancels it.
  child.tell(
    FsmControl::<u8, u32>::StartTimer {
      sequence: 1,
      name: "pending".to_string(),
      kind: FsmTimerKind::Single,
      message: Message::new("tick-pending"),
      delay: Duration::from_millis(100),
    },
    world.tester.clone(),
  );
  world.system.run_until_idle();

  world.send(&child, "go");

  assert_eq!(creations.load(Ordering::SeqCst), 2, "supervisor Restart must recreate the FSM");
  assert_eq!(post_stop_calls.load(Ordering::SeqCst), 1, "old instance must run post_stop_with_context during Restart");
  assert_eq!(unhandled_calls.load(Ordering::SeqCst), 0, "when_unhandled must not run");
  let recorded_errors = errors.lock().unwrap().clone();
  assert_eq!(recorded_errors.len(), 1, "expected one supervision Error, got {recorded_errors:?}");
  assert!(
    recorded_errors[0].contains("key not found: 9"),
    "expected 'key not found: 9' in supervision Error, got {:?}",
    recorded_errors[0]
  );
  assert!(!world.system.is_actor_terminated(&child), "Restart must keep the child alive");

  world.advance(Duration::from_millis(200));
  assert!(world.dead_letters().is_empty(), "timer started before restart must have been cancelled by terminate");
  assert_eq!(creations.load(Ordering::SeqCst), 2, "cancelled timer must not fire and trigger another restart");
  assert_eq!(unhandled_calls.load(Ordering::SeqCst), 0);
}

#[test]
fn event_in_unregistered_state_without_state_display_fails_with_type_name() {
  let mut world = World::new();
  let (_warnings, errors) = subscribe_log_events(&mut world);

  let (child, terminated) = spawn_under_parent(
    &mut world,
    stopping(),
    Props::with_context(|context| {
      let mut fsm: Fsm<MissingState, u32> = Fsm::new(context);
      fsm.start_with(MissingState, 0);
      fsm
    }),
  );

  world.send(&child, "go");

  let recorded_errors = errors.lock().unwrap().clone();
  assert_eq!(recorded_errors.len(), 1, "expected one supervision Error, got {recorded_errors:?}");
  assert!(
    recorded_errors[0].contains("key not found: ")
      && recorded_errors[0].contains(core::any::type_name::<MissingState>()),
    "expected 'key not found: {}' in supervision Error, got {:?}",
    core::any::type_name::<MissingState>(),
    recorded_errors[0]
  );
  assert!(world.system.is_actor_terminated(&child), "parent Stop strategy must stop the FSM child");
  assert_eq!(*terminated.lock().unwrap(), vec![child]);
}

#[test]
fn test_fsm_ref_tell_in_unregistered_state_fails_and_restarts_under_guardian() {
  let mut world = World::new();
  let (_warnings, errors) = subscribe_log_events(&mut world);
  let creations = Arc::new(AtomicUsize::new(0));
  let unhandled_calls = Arc::new(AtomicUsize::new(0));
  let creations_for_factory = Arc::clone(&creations);
  let unhandled_for_factory = Arc::clone(&unhandled_calls);

  let fsm = TestFsmRef::new(&mut world.system, move |context| {
    creations_for_factory.fetch_add(1, Ordering::SeqCst);
    let mut fsm: Fsm<u8, u32> = Fsm::new(context);
    fsm.start_with(NOWHERE, 0);
    fsm.with_state_display();
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
      Ok(Some(FsmState::stay()))
    });
    let unhandled = Arc::clone(&unhandled_for_factory);
    fsm.when_unhandled(move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
      unhandled.fetch_add(1, Ordering::SeqCst);
      Ok(Some(FsmState::goto(1).using(99)))
    });
    fsm
  });
  world.system.run_until_idle();

  let dead_letters = world.system.dead_letters();
  fsm.tell("go", dead_letters);
  world.system.run_until_idle();

  assert_eq!(unhandled_calls.load(Ordering::SeqCst), 0, "when_unhandled must not run");
  let recorded_errors = errors.lock().unwrap().clone();
  assert_eq!(recorded_errors.len(), 1, "expected one supervision Error, got {recorded_errors:?}");
  assert!(
    recorded_errors[0].contains("key not found: 9"),
    "expected 'key not found: 9' in supervision Error, got {:?}",
    recorded_errors[0]
  );
  assert_eq!(fsm.state_name(), NOWHERE);
  assert_eq!(fsm.state_data(), 0);
  assert_eq!(creations.load(Ordering::SeqCst), 2, "guardian default Restart must recreate the FSM");
}

#[test]
fn named_timer_firing_in_unregistered_state_fails_to_supervisor() {
  let mut world = World::new();
  let (_warnings, errors) = subscribe_log_events(&mut world);
  let unhandled_calls = Arc::new(AtomicUsize::new(0));
  let unhandled_for_factory = Arc::clone(&unhandled_calls);

  let (child, terminated) = spawn_under_parent(
    &mut world,
    stopping(),
    Props::with_context(move |context| {
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(NOWHERE, 0);
      fsm.with_state_display();
      fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
        Ok(Some(FsmState::stay()))
      });
      let unhandled = Arc::clone(&unhandled_for_factory);
      fsm.when_unhandled(move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
        unhandled.fetch_add(1, Ordering::SeqCst);
        Ok(Some(FsmState::goto(1)))
      });
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  child.tell(
    FsmControl::<u8, u32>::StartTimer {
      sequence: 1,
      name: "t".to_string(),
      kind: FsmTimerKind::Single,
      message: Message::new("tick-t"),
      delay: Duration::from_millis(100),
    },
    world.tester.clone(),
  );
  child.tell(
    FsmControl::<u8, u32>::StartTimer {
      sequence: 2,
      name: "keep".to_string(),
      kind: FsmTimerKind::Single,
      message: Message::new("tick-keep"),
      delay: Duration::from_millis(500),
    },
    world.tester.clone(),
  );
  world.system.run_until_idle();

  world.advance(Duration::from_millis(100));

  assert_eq!(unhandled_calls.load(Ordering::SeqCst), 0, "when_unhandled must not run on timer firing");
  let recorded_errors = errors.lock().unwrap().clone();
  assert_eq!(
    recorded_errors.len(),
    2,
    "expected initialize missing-state Error followed by supervision Error, got {recorded_errors:?}"
  );
  assert_eq!(recorded_errors[0], "Next state 9 does not exist");
  assert!(
    recorded_errors[1].contains("key not found: 9"),
    "expected 'key not found: 9' in supervision Error, got {:?}",
    recorded_errors[1]
  );
  assert!(world.system.is_actor_terminated(&child), "parent Stop strategy must stop the FSM child");
  assert_eq!(*terminated.lock().unwrap(), vec![child]);
  assert!(world.dead_letters().is_empty(), "single timer 't' was consumed before failing");

  world.advance(Duration::from_millis(500));

  assert_eq!(unhandled_calls.load(Ordering::SeqCst), 0);
  assert_eq!(errors.lock().unwrap().len(), 2, "consumed timer 't' must not refire");
  assert_eq!(
    world.dead_letters(),
    vec![DEAD_LETTERS_NAME],
    "only 'keep' should fire into dead letters because initialize() recorded the stop reason"
  );
}

#[test]
fn subscribe_transition_callback_in_unregistered_state_still_replies_current_state() {
  let mut world = World::new();
  let (_warnings, errors) = subscribe_log_events(&mut world);
  let creations = Arc::new(AtomicUsize::new(0));
  let creations_for_factory = Arc::clone(&creations);

  let (child, _terminated) = spawn_under_parent(
    &mut world,
    SupervisorStrategy::one_for_one(3),
    Props::with_context(move |context| {
      creations_for_factory.fetch_add(1, Ordering::SeqCst);
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(NOWHERE, 0);
      fsm.with_state_display();
      fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
        Ok(Some(FsmState::stay()))
      });
      fsm
    }),
  );

  let received = Arc::new(Mutex::new(Vec::<CurrentState<u8>>::new()));
  let sink = Arc::clone(&received);
  let listener = world.system.function_ref("listener", move |_: Option<&ActorRef>, message: Message| {
    if let Some(current) = message.downcast_ref::<CurrentState<u8>>() {
      sink.lock().unwrap().push(current.clone());
    }
  });

  child.tell(SubscribeTransitionCallBack(listener), world.tester.clone());
  world.system.run_until_idle();

  assert_eq!(*received.lock().unwrap(), vec![CurrentState { fsm: child.clone(), state: NOWHERE }]);
  assert!(errors.lock().unwrap().is_empty());
  assert_eq!(creations.load(Ordering::SeqCst), 1);
  assert!(!world.system.is_actor_terminated(&child));
}

#[test]
fn when_unhandled_still_handles_events_in_registered_state() {
  // With `when_unhandled` registered: falls back to `when_unhandled` and transitions.
  let mut world = World::new();
  let (warnings, errors) = subscribe_log_events(&mut world);
  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<u8, u32> = Fsm::new(context);
    fsm.start_with(1, 0);
    fsm.with_state_display();
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| Ok(None));
    fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
      Ok(Some(FsmState::stay()))
    });
    fsm.when_unhandled(|_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| {
      Ok(Some(FsmState::goto(2).using(42)))
    });
    fsm
  });
  world.system.run_until_idle();
  let dead_letters = world.system.dead_letters();
  fsm.tell("unhandled", dead_letters);
  world.system.run_until_idle();

  assert_eq!(fsm.state_name(), 2);
  assert_eq!(fsm.state_data(), 42);
  assert!(warnings.lock().unwrap().is_empty());
  assert!(errors.lock().unwrap().is_empty());

  // Without `when_unhandled`: publishes a Warning and stays in state 1.
  let mut world = World::new();
  let (warnings, errors) = subscribe_log_events(&mut world);
  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<u8, u32> = Fsm::new(context);
    fsm.start_with(1, 0);
    fsm.with_state_display();
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &u32| Ok(None));
    fsm
  });
  world.system.run_until_idle();
  let dead_letters = world.system.dead_letters();
  fsm.tell("unhandled", dead_letters);
  world.system.run_until_idle();

  assert_eq!(fsm.state_name(), 1);
  assert_eq!(fsm.state_data(), 0);
  let recorded_warnings = warnings.lock().unwrap().clone();
  assert_eq!(recorded_warnings.len(), 1, "expected one unhandled Warning, got {recorded_warnings:?}");
  assert!(
    recorded_warnings[0].contains("unhandled event") && recorded_warnings[0].contains("in state 1"),
    "unexpected warning text: {:?}",
    recorded_warnings[0]
  );
  assert!(errors.lock().unwrap().is_empty());
}

// ---------------------------------------------------------------------------
// #424: `StateTimeout` mark matches by generation alone (Pekko FSM.scala:818-821),
// while named timer marks also need their owner (`owner eq this`, :822-823).
// ---------------------------------------------------------------------------

#[test]
fn issue424_stale_state_timeout_after_restart_is_accepted_when_generation_matches_one() {
  let mut world = World::new();
  let creations = Arc::new(AtomicUsize::new(0));
  let bump_seen = Arc::new(AtomicUsize::new(0));
  let state_timeouts = Arc::new(AtomicUsize::new(0));

  let creations_for_factory = Arc::clone(&creations);
  let bump_for_factory = Arc::clone(&bump_seen);
  let timeouts_for_factory = Arc::clone(&state_timeouts);

  let (child, _terminated) = spawn_under_parent(
    &mut world,
    restarting(),
    Props::with_context(move |context| {
      let instance = creations_for_factory.fetch_add(1, Ordering::SeqCst) + 1;
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(1, 0);

      let bump_in_one = Arc::clone(&bump_for_factory);
      let timeouts_in_one = Arc::clone(&timeouts_for_factory);
      fsm.when(1, move |context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
        if event.is::<StateTimeout>() {
          timeouts_in_one.fetch_add(1, Ordering::SeqCst);
          return Ok(Some(FsmState::stay()));
        }
        match event.downcast_ref::<&'static str>().copied() {
          | Some("arm") => {
            // Queue "boom" and "bump" before returning so that the Duration::ZERO
            // StateTimeout(inst=1, gen=1) lands behind them in the mailbox:
            // [ "boom", "bump", StateTimeout(inst=1, gen=1) ].
            let self_ref = context.self_ref();
            self_ref.tell("boom", self_ref.clone());
            self_ref.tell("bump", self_ref.clone());
            Ok(Some(FsmState::goto(2).for_max(FsmTimeout::After(Duration::ZERO))))
          },
          | Some("bump") => {
            if instance >= 2 {
              bump_in_one.fetch_add(1, Ordering::SeqCst);
            }
            // Advances the restarted instance's generation 0 -> 1 without arming a state timer.
            Ok(Some(FsmState::stay()))
          },
          | _ => Ok(Some(FsmState::stay())),
        }
      });

      let timeouts_in_two = Arc::clone(&timeouts_for_factory);
      fsm.when(2, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
        if event.is::<StateTimeout>() {
          timeouts_in_two.fetch_add(1, Ordering::SeqCst);
          return Ok(Some(FsmState::stay()));
        }
        assert!(
          event.downcast_ref::<&'static str>() != Some(&"boom"),
          "trigger restart while StateTimeout(gen=1) is queued"
        );
        Ok(Some(FsmState::stay()))
      });

      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  world.send(&child, "arm");

  assert_eq!(creations.load(Ordering::SeqCst), 2, "supervisor must have restarted the FSM");
  assert_eq!(bump_seen.load(Ordering::SeqCst), 1, "restarted instance must have processed bump (gen 0 -> 1)");
  assert_eq!(
    state_timeouts.load(Ordering::SeqCst),
    1,
    "queued StateTimeout(gen=1) from prior instance must be accepted when restarted instance has gen == 1"
  );
}

#[test]
fn issue424_stale_state_timeout_after_restart_is_accepted_when_generation_matches_zero() {
  let mut world = World::new();
  let creations = Arc::new(AtomicUsize::new(0));
  let state_timeouts = Arc::new(AtomicUsize::new(0));

  let creations_for_factory = Arc::clone(&creations);
  let timeouts_for_factory = Arc::clone(&state_timeouts);

  let (_child, _terminated) = spawn_under_parent(
    &mut world,
    restarting(),
    Props::with_context(move |context| {
      let instance = creations_for_factory.fetch_add(1, Ordering::SeqCst) + 1;
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(1, 0);

      if instance == 1 {
        fsm.on_transition(|context: &mut ActorContext<'_>, _from: &u8, _to: &u8| {
          // Runs during initialize() before the initial state timeout is armed,
          // so mailbox order is [ "boom", StateTimeout(inst=1, gen=0) ].
          let self_ref = context.self_ref();
          self_ref.tell("boom", self_ref.clone());
        });
      }

      let timeouts_in_one = Arc::clone(&timeouts_for_factory);
      let default_timeout = if instance == 1 { Some(Duration::ZERO) } else { None };
      fsm.when_with_state_timeout(
        1,
        default_timeout,
        move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
          if event.is::<StateTimeout>() {
            timeouts_in_one.fetch_add(1, Ordering::SeqCst);
            return Ok(Some(FsmState::stay()));
          }
          assert!(
            event.downcast_ref::<&'static str>() != Some(&"boom"),
            "trigger restart while StateTimeout(gen=0) is queued"
          );
          Ok(Some(FsmState::stay()))
        },
      );

      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  assert_eq!(creations.load(Ordering::SeqCst), 2, "supervisor must have restarted the FSM");
  assert_eq!(
    state_timeouts.load(Ordering::SeqCst),
    1,
    "queued StateTimeout(gen=0) from prior instance must be accepted by restarted instance at initial gen == 0"
  );
}

#[test]
fn issue424_stale_state_timeout_after_restart_is_dropped_when_generation_differs() {
  let mut world = World::new();
  let creations = Arc::new(AtomicUsize::new(0));
  let state_timeouts = Arc::new(AtomicUsize::new(0));

  let creations_for_factory = Arc::clone(&creations);
  let timeouts_for_factory = Arc::clone(&state_timeouts);

  let (child, _terminated) = spawn_under_parent(
    &mut world,
    restarting(),
    Props::with_context(move |context| {
      creations_for_factory.fetch_add(1, Ordering::SeqCst);
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(1, 0);

      let timeouts_in_one = Arc::clone(&timeouts_for_factory);
      fsm.when(1, move |context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
        if event.is::<StateTimeout>() {
          timeouts_in_one.fetch_add(1, Ordering::SeqCst);
          return Ok(Some(FsmState::stay()));
        }
        if event.downcast_ref::<&'static str>() == Some(&"arm") {
          // Mailbox order: [ "boom", StateTimeout(inst=1, gen=1) ].
          let self_ref = context.self_ref();
          self_ref.tell("boom", self_ref.clone());
          return Ok(Some(FsmState::goto(2).for_max(FsmTimeout::After(Duration::ZERO))));
        }
        Ok(Some(FsmState::stay()))
      });

      let timeouts_in_two = Arc::clone(&timeouts_for_factory);
      fsm.when(2, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
        if event.is::<StateTimeout>() {
          timeouts_in_two.fetch_add(1, Ordering::SeqCst);
          return Ok(Some(FsmState::stay()));
        }
        assert!(
          event.downcast_ref::<&'static str>() != Some(&"boom"),
          "trigger restart while StateTimeout(gen=1) is queued"
        );
        Ok(Some(FsmState::stay()))
      });

      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  world.send(&child, "arm");

  assert_eq!(creations.load(Ordering::SeqCst), 2, "supervisor must have restarted the FSM");
  assert_eq!(
    state_timeouts.load(Ordering::SeqCst),
    0,
    "queued StateTimeout(gen=1) must be dropped when restarted instance is at gen == 0"
  );
}

#[test]
fn issue424_stale_named_timer_after_restart_is_still_dropped_despite_matching_name_and_generation() {
  let mut world = World::new();
  let creations = Arc::new(AtomicUsize::new(0));
  let ticks = Arc::new(AtomicUsize::new(0));

  let creations_for_factory = Arc::clone(&creations);
  let ticks_for_factory = Arc::clone(&ticks);

  let (child, _terminated) = spawn_under_parent(
    &mut world,
    restarting(),
    Props::with_context(move |context| {
      let instance = creations_for_factory.fetch_add(1, Ordering::SeqCst) + 1;
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(1, 0);

      if instance == 2 {
        // Register the same timer name "t" (gen = 1) on the restarted instance
        // before the queued Named(inst=1, name="t", gen=1) mark is processed.
        fsm.on_transition_with_view(|_context: &mut ActorContext<'_>, view: &FsmView<u8>, _from: &u8, _to: &u8| {
          view.start_single_timer("t", Message::new("new-tick"), Duration::from_secs(60))?;
          Ok(())
        });
      }

      let ticks_in_one = Arc::clone(&ticks_for_factory);
      fsm.when(1, move |context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
        match event.downcast_ref::<&'static str>().copied() {
          | Some("arm") => {
            // A delay of zero sends the message at the call, so it waits behind
            // "boom": [ "boom", Named(inst=1, name="t", gen=1) ].
            let self_ref = context.self_ref();
            self_ref.tell("boom", self_ref.clone());
            view.start_single_timer("t", Message::new("old-tick"), Duration::ZERO)?;
            Ok(Some(FsmState::stay()))
          },
          | Some("boom") => panic!("trigger restart while Named(name=\"t\", gen=1) is queued"),
          | Some("old-tick") => {
            ticks_in_one.fetch_add(1, Ordering::SeqCst);
            Ok(Some(FsmState::stay()))
          },
          | Some("new-tick") => {
            ticks_in_one.fetch_add(10, Ordering::SeqCst);
            Ok(Some(FsmState::stay()))
          },
          | _ => Ok(Some(FsmState::stay())),
        }
      });

      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  world.send(&child, "arm");

  assert_eq!(creations.load(Ordering::SeqCst), 2, "supervisor must have restarted the FSM");
  assert_eq!(
    ticks.load(Ordering::SeqCst),
    0,
    "queued Named(inst=1, name=\"t\", gen=1) must be dropped by restarted instance despite matching name and gen"
  );

  world.advance(Duration::from_secs(60));
  assert_eq!(
    ticks.load(Ordering::SeqCst),
    10,
    "restarted instance's own timer \"t\" (gen=1) must remain active and fire once"
  );
}

// ---------------------------------------------------------------------------
// #368: `FsmState::stop()` / `stop_with_reason` / `stop_with_reason_and_data`
// ---------------------------------------------------------------------------

#[test]
fn issue368_r1_fsm_state_stop_terminates_without_transition_or_listener() {
  let mut world = World::new();
  let log = world.log.clone();
  let (child, terminated) = spawn_under_parent(
    &mut world,
    stopping(),
    Props::with_context(move |context| {
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(1, 0);
      fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
        let Some(&received) = event.downcast_ref::<&'static str>() else {
          return Ok(None);
        };
        if received == "stop" {
          return Ok(Some(FsmState::stop()));
        }
        Ok(Some(FsmState::stay()))
      });
      let tlog = log.clone();
      fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
        tlog.lock().unwrap().push(format!("T {from}->{to}"));
      });
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  let transitions = Arc::new(Mutex::new(Vec::<Transition<u8>>::new()));
  let sink = Arc::clone(&transitions);
  let listener = world.system.function_ref("r1-listener", move |_: Option<&ActorRef>, message: Message| {
    if let Some(transition) = message.downcast_ref::<Transition<u8>>() {
      sink.lock().unwrap().push(transition.clone());
    }
  });
  child.tell(SubscribeTransitionCallBack(listener), world.tester.clone());
  world.system.run_until_idle();

  world.send(&child, "stop");

  assert!(world.system.is_actor_terminated(&child));
  assert_eq!(*terminated.lock().unwrap(), vec![child]);
  assert_eq!(world.transitions(), vec!["T 1->1"]);
  assert!(transitions.lock().unwrap().is_empty(), "FsmState::stop() must not notify Transition listeners");
}

#[test]
fn issue368_r2_stop_with_reason_and_data_and_using_stop_without_transition() {
  type StopCase = (&'static str, fn() -> FsmState<u8, u32>);
  let cases: [StopCase; 5] = [
    ("normal", || FsmState::stop_with_reason(FsmStopReason::Normal)),
    ("shutdown", || FsmState::stop_with_reason(FsmStopReason::Shutdown)),
    ("failure", || FsmState::stop_with_reason(FsmStopReason::failure("boom"))),
    ("failure-with-data", || FsmState::stop_with_reason_and_data(FsmStopReason::failure(42u32), 99)),
    ("stop-using", || FsmState::stop().using(77)),
  ];

  for (label, build_stop) in cases {
    let mut world = World::new();
    let log = world.log.clone();
    let (child, terminated) = spawn_under_parent(
      &mut world,
      stopping(),
      Props::with_context(move |context| {
        let mut fsm: Fsm<u8, u32> = Fsm::new(context);
        fsm.start_with(1, 0);
        fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
          let Some(&received) = event.downcast_ref::<&'static str>() else {
            return Ok(None);
          };
          if received == "stop" {
            return Ok(Some(build_stop()));
          }
          Ok(Some(FsmState::stay()))
        });
        let tlog = log.clone();
        fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
          tlog.lock().unwrap().push(format!("T {from}->{to}"));
        });
        fsm.initialize(context).expect("the machine enters its first state");
        fsm
      }),
    );

    world.send(&child, "stop");

    assert!(world.system.is_actor_terminated(&child), "case {label} did not stop");
    assert_eq!(*terminated.lock().unwrap(), vec![child], "case {label} missing Terminated");
    assert_eq!(world.transitions(), vec!["T 1->1"], "case {label} must not fire on_transition");
  }
}

#[test]
fn issue368_r3_stop_replying_delivers_replies_in_order_before_stopping() {
  let mut world = World::new();
  let log = world.log.clone();
  let (child, terminated) = spawn_under_parent(
    &mut world,
    stopping(),
    Props::with_context(move |context| {
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(1, 0);
      fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
        let Some(&received) = event.downcast_ref::<&'static str>() else {
          return Ok(None);
        };
        if received == "stop-reply" {
          return Ok(Some(FsmState::stop().replying("r1").replying("r2")));
        }
        Ok(Some(FsmState::stay()))
      });
      let tlog = log.clone();
      fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
        tlog.lock().unwrap().push(format!("T {from}->{to}"));
      });
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  world.send(&child, "stop-reply");

  assert_eq!(world.lines("tester "), vec!["tester r1", "tester r2"]);
  assert!(world.system.is_actor_terminated(&child));
  assert_eq!(*terminated.lock().unwrap(), vec![child]);
  assert_eq!(world.transitions(), vec!["T 1->1"]);
}

#[test]
fn issue368_r4_stop_cancels_active_and_same_handler_timers_without_dead_letters() {
  let mut world = World::new();
  let (child, _terminated) = spawn_under_parent(
    &mut world,
    stopping(),
    Props::with_context(|context| {
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(1, 0);
      fsm.when_with_state_timeout(
        1,
        Some(Duration::from_millis(200)),
        |_context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
          let Some(&received) = event.downcast_ref::<&'static str>() else {
            return Ok(None);
          };
          match received {
            | "arm" => {
              view.start_single_timer("existing", Message::new("tick-existing"), Duration::from_millis(150))?;
              Ok(Some(FsmState::stay()))
            },
            | "stop-with-timer" => {
              view.start_single_timer("inline", Message::new("tick-inline"), Duration::from_millis(100))?;
              Ok(Some(FsmState::stop()))
            },
            | _ => Ok(Some(FsmState::stay())),
          }
        },
      );
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  world.send(&child, "arm");
  world.send(&child, "stop-with-timer");

  assert!(world.system.is_actor_terminated(&child));
  world.advance(Duration::from_secs(1));
  assert!(world.dead_letters().is_empty(), "expected no dead letters, got {:?}", world.dead_letters());
}

#[test]
fn issue368_r5_stop_with_recorded_stop_reason_replies_and_leaves_timer_to_dead_letter() {
  let mut world = World::new();
  let (child, _terminated) = spawn_under_parent(
    &mut world,
    stopping(),
    Props::with_context(|context| {
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(1, 0);
      fsm.when(1, |_context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &u32| {
        let Some(&received) = event.downcast_ref::<&'static str>() else {
          return Ok(None);
        };
        match received {
          | "nowhere" => Ok(Some(FsmState::goto(NOWHERE))),
          | "arm-and-stop" => {
            view.start_single_timer("t", Message::new("tick"), Duration::from_millis(100))?;
            Ok(Some(FsmState::stop().replying("bye")))
          },
          | _ => Ok(Some(FsmState::stay())),
        }
      });
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  world.send(&child, "nowhere");
  assert!(!world.system.is_actor_terminated(&child));

  world.send(&child, "arm-and-stop");

  assert_eq!(world.lines("tester "), vec!["tester bye"]);
  assert!(world.system.is_actor_terminated(&child));
  world.advance(Duration::from_millis(99));
  assert!(world.dead_letters().is_empty());
  world.advance(Duration::from_millis(1));
  assert_eq!(world.dead_letters(), vec![DEAD_LETTERS_NAME]);
  world.advance(Duration::from_secs(1));
  assert_eq!(world.dead_letters(), vec![DEAD_LETTERS_NAME]);
}

#[test]
fn issue368_r6_stop_with_over_limit_for_max_does_not_panic() {
  let mut world = World::new();
  let (_warnings, errors) = subscribe_log_events(&mut world);
  let log = world.log.clone();
  let (child, terminated) = spawn_under_parent(
    &mut world,
    restarting(),
    Props::with_context(move |context| {
      let mut fsm: Fsm<u8, u32> = Fsm::new(context);
      fsm.start_with(1, 0);
      fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
        let Some(&received) = event.downcast_ref::<&'static str>() else {
          return Ok(None);
        };
        if received == "stop-over-limit" {
          return Ok(Some(FsmState::stop().for_max(FsmTimeout::After(FSM_TIMER_MAX_DELAY + Duration::from_secs(1)))));
        }
        Ok(Some(FsmState::stay()))
      });
      let tlog = log.clone();
      fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
        tlog.lock().unwrap().push(format!("T {from}->{to}"));
      });
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    }),
  );

  world.send(&child, "stop-over-limit");

  assert!(world.system.is_actor_terminated(&child));
  assert_eq!(*terminated.lock().unwrap(), vec![child]);
  assert!(errors.lock().unwrap().is_empty(), "unexpected supervision errors: {:?}", errors.lock().unwrap());
  assert_eq!(world.transitions(), vec!["T 1->1"]);
}

#[test]
fn transition_to_nonexistent_state_publishes_error_log() {
  type ErrorRecord = (String, String, Option<String>);
  let mut world = World::new();
  let recorded: Arc<Mutex<Vec<ErrorRecord>>> = Arc::new(Mutex::new(Vec::new()));
  let recorded_sink = Arc::clone(&recorded);
  let listener = world.system.function_ref("error-listener", move |_: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      recorded_sink.lock().unwrap().push((
        error.log_source().to_string(),
        error.message().expect("the event carries a message").to_string(),
        error.cause_name().map(ToString::to_string),
      ));
    }
  });
  world.system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());

  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<u8, ()> = Fsm::new(context);
    fsm.start_with(1, ());
    fsm.with_state_display();
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
      if event.downcast_ref::<&'static str>() == Some(&"go") {
        return Ok(Some(FsmState::goto(2)));
      }
      Ok(None)
    });
    fsm
  });
  world.system.run_until_idle();

  let dead_letters = world.system.dead_letters();
  fsm.tell("go", dead_letters);
  world.system.run_until_idle();

  let expected_source = fsm.actor_ref().path().to_string();
  let entries = recorded.lock().unwrap().clone();
  assert_eq!(entries, vec![(expected_source, "Next state 2 does not exist".to_string(), None)]);
  assert_eq!(fsm.state_name(), 1);
  assert!(!world.system.is_actor_terminated(&fsm.actor_ref()));

  // Without `with_state_display()`: falls back to `core::any::type_name::<S>()`.
  let mut world = World::new();
  let (_warnings, errors) = subscribe_log_events(&mut world);
  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<MissingState, ()> = Fsm::new(context);
    fsm.start_with(MissingState, ());
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  world.system.run_until_idle();
  assert!(!world.system.is_actor_terminated(&fsm.actor_ref()));
  let expected_message = format!("Next state {} does not exist", core::any::type_name::<MissingState>());
  assert_eq!(*errors.lock().unwrap(), vec![expected_message]);
}

#[test]
fn transition_to_nonexistent_state_deduplicates_until_successful_transition() {
  let mut world = World::new();
  let (_warnings, errors) = subscribe_log_events(&mut world);

  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<u8, ()> = Fsm::new(context);
    fsm.start_with(1, ());
    fsm.with_state_display();
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
      match event.downcast_ref::<&'static str>().copied() {
        | Some("missing") => Ok(Some(FsmState::goto(2))),
        | Some("recover") => Ok(Some(FsmState::goto(1))),
        | _ => Ok(None),
      }
    });
    fsm
  });
  world.system.run_until_idle();

  let dead_letters = world.system.dead_letters();
  fsm.tell("missing", dead_letters.clone());
  fsm.tell("missing", dead_letters.clone());
  world.system.run_until_idle();
  assert_eq!(
    *errors.lock().unwrap(),
    vec!["Next state 2 does not exist".to_string()],
    "consecutive failures must not log a second time while stop_reason_recorded is set"
  );

  fsm.tell("recover", dead_letters.clone());
  fsm.tell("missing", dead_letters);
  world.system.run_until_idle();
  assert_eq!(
    *errors.lock().unwrap(),
    vec!["Next state 2 does not exist".to_string(), "Next state 2 does not exist".to_string()],
    "a successful transition clears stop_reason_recorded so a later failure logs again"
  );
}

#[test]
fn normal_transition_and_stop_do_not_publish_error_log() {
  let mut world = World::new();
  let (_warnings, errors) = subscribe_log_events(&mut world);

  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<u8, ()> = Fsm::new(context);
    fsm.start_with(1, ());
    fsm.with_state_display();
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
      if event.downcast_ref::<&'static str>() == Some(&"next") {
        return Ok(Some(FsmState::goto(2)));
      }
      Ok(None)
    });
    fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| {
      Ok(Some(FsmState::stay()))
    });
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  world.system.run_until_idle();

  let dead_letters = world.system.dead_letters();
  fsm.tell("next", dead_letters);
  world.system.run_until_idle();
  assert_eq!(fsm.state_name(), 2);

  world.system.stop(&fsm.actor_ref());
  world.system.run_until_idle();
  assert!(world.system.is_actor_terminated(&fsm.actor_ref()));
  assert!(errors.lock().unwrap().is_empty(), "normal transition and stop must not emit Error logs");
}

#[test]
fn transition_to_nonexistent_state_is_captured_by_event_filter_error() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = spec.system_mut().actor_of(Props::with_context(|context| {
    let mut fsm: Fsm<u8, ()> = Fsm::new(context);
    fsm.start_with(1, ());
    fsm.with_state_display();
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
      if event.downcast_ref::<&'static str>() == Some(&"go") {
        return Ok(Some(FsmState::goto(2)));
      }
      Ok(None)
    });
    fsm
  }));
  let path = fsm.path().to_string();
  let filters =
    [EventFilter::error().with_message("Next state 2 does not exist").with_source(&path).with_occurrences(1)];
  let test_actor = spec.test_actor();
  spec.filter_events(&filters, |spec| {
    fsm.tell("go", test_actor);
    spec.system_mut().run_until_idle();
  });
  spec.terminate();
}

// Explicit `stop(Failure(...))`: Pekko's `terminate` calls `logTermination`
// (`FSM.scala:933-956`), which publishes `log.error(msg.toString)` for a
// non-`Throwable` cause and nothing for `Normal` or `Shutdown`.

type ErrorRecord = (String, String, Option<String>);

fn subscribe_error_records(world: &mut World) -> Arc<Mutex<Vec<ErrorRecord>>> {
  let recorded: Arc<Mutex<Vec<ErrorRecord>>> = Arc::new(Mutex::new(Vec::new()));
  let recorded_sink = Arc::clone(&recorded);
  let listener = world.system.function_ref("error-records", move |_: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      recorded_sink.lock().unwrap().push((
        error.log_source().to_string(),
        error.message().expect("the event carries a message").to_string(),
        error.cause_name().map(ToString::to_string),
      ));
    }
  });
  world.system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  recorded
}

struct DisplayedCause;

impl fmt::Display for DisplayedCause {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("displayed cause")
  }
}

#[test]
fn explicit_failure_stop_publishes_one_error_without_cause() {
  type FailureCase = (&'static str, fn() -> FsmStopReason);
  let cases: [FailureCase; 4] = [
    ("boom", || FsmStopReason::failure("boom")),
    ("owned text", || FsmStopReason::failure(String::from("owned text"))),
    ("42", || FsmStopReason::failure(42u32)),
    ("displayed cause", || FsmStopReason::Failure(Message::with_display(DisplayedCause))),
  ];

  for (expected_message, build_reason) in cases {
    let mut world = World::new();
    let recorded = subscribe_error_records(&mut world);
    let fsm = TestFsmRef::new(&mut world.system, move |context| {
      let mut fsm: Fsm<u8, ()> = Fsm::new(context);
      fsm.start_with(1, ());
      fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
        if event.downcast_ref::<&'static str>() == Some(&"fail") {
          return Ok(Some(FsmState::stop_with_reason(build_reason())));
        }
        Ok(None)
      });
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    });
    world.system.run_until_idle();

    let dead_letters = world.system.dead_letters();
    fsm.tell("fail", dead_letters);
    world.system.run_until_idle();

    assert!(world.system.is_actor_terminated(&fsm.actor_ref()), "case {expected_message} did not stop");
    let expected_source = fsm.actor_ref().path().to_string();
    assert_eq!(
      *recorded.lock().unwrap(),
      vec![(expected_source, expected_message.to_string(), None)],
      "case {expected_message}: one Error without a cause, and post_stop's Shutdown must not add another"
    );
  }
}

#[test]
fn set_state_with_failure_stop_reason_publishes_one_error() {
  let mut world = World::new();
  let recorded = subscribe_error_records(&mut world);
  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<u8, ()> = Fsm::new(context);
    fsm.start_with(1, ());
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| Ok(None));
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  world.system.run_until_idle();

  fsm.set_state_with_stop_reason(None, None, None, Some(FsmStopReason::failure("boom")));
  world.system.run_until_idle();

  assert!(world.system.is_actor_terminated(&fsm.actor_ref()));
  let expected_source = fsm.actor_ref().path().to_string();
  assert_eq!(*recorded.lock().unwrap(), vec![(expected_source, "boom".to_string(), None)]);
}

#[test]
fn explicit_normal_and_shutdown_stop_publish_no_error() {
  type StopCase = (&'static str, fn() -> FsmStopReason);
  let cases: [StopCase; 2] = [("normal", || FsmStopReason::Normal), ("shutdown", || FsmStopReason::Shutdown)];

  for (label, build_reason) in cases {
    let mut world = World::new();
    let recorded = subscribe_error_records(&mut world);
    let fsm = TestFsmRef::new(&mut world.system, move |context| {
      let mut fsm: Fsm<u8, ()> = Fsm::new(context);
      fsm.start_with(1, ());
      fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
        if event.downcast_ref::<&'static str>() == Some(&"stop") {
          return Ok(Some(FsmState::stop_with_reason(build_reason())));
        }
        Ok(None)
      });
      fsm.initialize(context).expect("the machine enters its first state");
      fsm
    });
    world.system.run_until_idle();

    let dead_letters = world.system.dead_letters();
    fsm.tell("stop", dead_letters);
    world.system.run_until_idle();

    assert!(world.system.is_actor_terminated(&fsm.actor_ref()), "case {label} did not stop");
    assert!(recorded.lock().unwrap().is_empty(), "case {label} must not publish an Error");
  }
}

#[test]
fn explicit_failure_stop_after_missing_state_keeps_the_first_error_only() {
  let mut world = World::new();
  let recorded = subscribe_error_records(&mut world);
  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<u8, ()> = Fsm::new(context);
    fsm.start_with(1, ());
    fsm.with_state_display();
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
      match event.downcast_ref::<&'static str>().copied() {
        | Some("missing") => Ok(Some(FsmState::goto(2))),
        | Some("fail") => Ok(Some(FsmState::stop_with_reason(FsmStopReason::failure("boom")))),
        | _ => Ok(None),
      }
    });
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  world.system.run_until_idle();

  let dead_letters = world.system.dead_letters();
  fsm.tell("missing", dead_letters.clone());
  fsm.tell("fail", dead_letters);
  world.system.run_until_idle();

  // The recorded missing-state reason keeps `terminate` from running again,
  // so the explicit failure stops the actor without a second Error.
  assert!(world.system.is_actor_terminated(&fsm.actor_ref()));
  let expected_source = fsm.actor_ref().path().to_string();
  assert_eq!(*recorded.lock().unwrap(), vec![(expected_source, "Next state 2 does not exist".to_string(), None)]);
}

#[test]
fn explicit_failure_stop_after_recovery_publishes_its_own_error() {
  let mut world = World::new();
  let recorded = subscribe_error_records(&mut world);
  let fsm = TestFsmRef::new(&mut world.system, |context| {
    let mut fsm: Fsm<u8, ()> = Fsm::new(context);
    fsm.start_with(1, ());
    fsm.with_state_display();
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
      match event.downcast_ref::<&'static str>().copied() {
        | Some("missing") => Ok(Some(FsmState::goto(2))),
        | Some("recover") => Ok(Some(FsmState::goto(1))),
        | Some("fail") => Ok(Some(FsmState::stop_with_reason(FsmStopReason::failure("boom")))),
        | _ => Ok(None),
      }
    });
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  world.system.run_until_idle();

  let dead_letters = world.system.dead_letters();
  fsm.tell("missing", dead_letters.clone());
  fsm.tell("recover", dead_letters.clone());
  fsm.tell("fail", dead_letters);
  world.system.run_until_idle();

  assert!(world.system.is_actor_terminated(&fsm.actor_ref()));
  let expected_source = fsm.actor_ref().path().to_string();
  assert_eq!(
    *recorded.lock().unwrap(),
    vec![
      (expected_source.clone(), "Next state 2 does not exist".to_string(), None),
      (expected_source, "boom".to_string(), None),
    ]
  );
}

// Explicit `Failure` stop of a machine that has a child, with
// `pekko.actor.debug.lifecycle` on: the Error comes from `terminate` while the
// handler runs, and the `Debug("stopping")` comes later, when the executor
// starts the stop that waits for the child. Both reach the event sink once, in
// that order, and neither path publishes the other's event.

type LogRecord = (LogLevel, String, String);

struct OrderedLogSink {
  records: Arc<Mutex<Vec<LogRecord>>>,
}

impl EventSink for OrderedLogSink {
  fn publish(&self, event: &dyn LogEvent) {
    if matches!(event.level(), LogLevel::Error | LogLevel::Debug) {
      let record = (
        event.level(),
        event.log_source().to_string(),
        event.message().expect("the event carries a message").to_string(),
      );
      self.records.lock().unwrap().push(record);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct IdleChild;

impl Actor for IdleChild {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn machine_with_child(context: &mut ActorContext<'_>, reason: fn() -> FsmStopReason) -> Fsm<u8, ()> {
  let mut fsm: Fsm<u8, ()> = Fsm::new(context);
  fsm.start_with(1, ());
  fsm.when(1, move |context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
    match event.downcast_ref::<&'static str>().copied() {
      | Some("spawn") => {
        context.actor_of(Props::new(|| IdleChild), "child").expect("the child spawns");
        Ok(Some(FsmState::stay()))
      },
      | Some("stop") => Ok(Some(FsmState::stop_with_reason(reason()))),
      | _ => Ok(None),
    }
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

/// Stops a machine that has a child and returns the Error and Debug events
/// the event sink received from the machine itself, in order.
fn stop_machine_with_child(lifecycle: bool, reason: fn() -> FsmStopReason) -> Vec<(LogLevel, String)> {
  let setup = ActorSystemSetup::empty().and(DebugSettings::defaults().with_lifecycle(lifecycle));
  let mut system = ActorSystem::with_setup("FsmFailureStoppingDebug", Arc::new(ChannelBoundary::new()), setup);
  let records: Arc<Mutex<Vec<LogRecord>>> = Arc::new(Mutex::new(Vec::new()));
  system.set_event_sink(Arc::new(OrderedLogSink { records: Arc::clone(&records) }));
  let fsm = system
    .actor_of_named(Props::with_context(move |context| machine_with_child(context, reason)), "machine")
    .expect("the machine spawns");
  system.run_until_idle();

  let dead_letters = system.dead_letters();
  fsm.tell("spawn", dead_letters.clone());
  system.run_until_idle();
  fsm.tell("stop", dead_letters);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&fsm), "the machine must stop once its child has stopped");
  let source = fsm.path().to_string();
  let recorded = records.lock().unwrap().clone();
  recorded.into_iter().filter(|(_, from, _)| *from == source).map(|(level, _, message)| (level, message)).collect()
}

/// Drops the `started` and `now supervising` lifecycle lines the machine logs
/// before it is told to stop, checking that they come first.
fn after_start(mut recorded: Vec<(LogLevel, String)>) -> Vec<(LogLevel, String)> {
  let start: Vec<_> = recorded.drain(..2).collect();
  assert_eq!(start[0].0, LogLevel::Debug);
  assert!(start[0].1.starts_with("started ("), "{start:?}");
  assert_eq!(start[1].0, LogLevel::Debug);
  assert!(start[1].1.starts_with("now supervising "), "{start:?}");
  recorded
}

#[test]
fn explicit_failure_stop_with_child_publishes_error_then_stopping_debug() {
  let failure_with_lifecycle = after_start(stop_machine_with_child(true, || FsmStopReason::failure("boom")));
  let expected = vec![
    (LogLevel::Error, "boom".to_string()),
    (LogLevel::Debug, "stopping".to_string()),
    (LogLevel::Debug, "stopped".to_string()),
  ];
  assert_eq!(failure_with_lifecycle, expected, "Error from terminate first, then the stopping and stopped Debug");

  let failure_without_lifecycle = stop_machine_with_child(false, || FsmStopReason::failure("boom"));
  assert_eq!(failure_without_lifecycle, vec![(LogLevel::Error, "boom".to_string())]);

  let normal_with_lifecycle = after_start(stop_machine_with_child(true, || FsmStopReason::Normal));
  assert_eq!(
    normal_with_lifecycle,
    vec![(LogLevel::Debug, "stopping".to_string()), (LogLevel::Debug, "stopped".to_string())]
  );
}
