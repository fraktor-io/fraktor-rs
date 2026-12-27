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

use core::time::Duration;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::DeadLetter,
  fsm::{Fsm, FsmState, FsmView, FSM_TIMER_MAX_DELAY},
  ActorContext, Kill, PoisonPill, Props,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::supervision::RunOutcome;
use fraktor_actor_port::Clock;

const SPEC_SYSTEM_NAME: &str = "FsmTimerImmediateReflectionTest";
const OVER: Duration = FSM_TIMER_MAX_DELAY.checked_add(Duration::from_nanos(1)).unwrap();

#[derive(Clone)]
struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
  fn new() -> Self {
    Self(Arc::new(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64)))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(u64::try_from(by.as_nanos()).expect("clock stays in u64 nanoseconds"), Ordering::SeqCst);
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
  dead_letters: Arc<Mutex<Vec<ActorRef>>>,
  tester: ActorRef,
}

impl World {
  fn new() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let clock = ManualClock::new();
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(clock.clone())));
    let mut system =
      ActorSystem::with_setup_and_failure_catcher(SPEC_SYSTEM_NAME, boundary, setup, Arc::new(UnwindCatcher));
    let log: Log = Log::default();
    let dead_letters: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
    let dl_sink = dead_letters.clone();
    let collector = system.function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        dl_sink.lock().unwrap().push(letter.recipient().clone());
      }
    });
    system.event_stream().subscribe(Some(collector), EventClass::of::<DeadLetter>());
    let tester = system.function_ref("tester", |_: Option<&ActorRef>, _: Message| {});
    Self { system, clock, log, dead_letters, tester }
  }

  fn spawn(&mut self, strategy: SupervisorStrategy) -> ActorRef {
    let log = self.log.clone();
    let clock = self.clock.clone();
    let props = Props::with_context(move |context| timer_machine(context, log.clone(), clock.clone()));
    let path =
      ActorPath::from_string(&format!("fraktor://{SPEC_SYSTEM_NAME}")).expect("root path parses").with_child("user");
    let parent = self.system.resolve_actor_ref(&path);
    let actor = self.system.downgrade().try_spawn_child(&parent, props, None, strategy).expect("child spawns");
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

  fn received(&self, event: &str) -> usize {
    let wanted = format!("recv {event}");
    self.log.lock().unwrap().iter().filter(|line| **line == wanted).count()
  }

  fn lines(&self, prefix: &str) -> Vec<String> {
    self.log.lock().unwrap().iter().filter(|line| line.starts_with(prefix)).cloned().collect()
  }

  fn dead_letters_for(&self, actor: &ActorRef) -> usize {
    self.dead_letters.lock().unwrap().iter().filter(|recipient| *recipient == actor).count()
  }
}

fn timer_machine(context: &mut ActorContext<'_>, log: Log, clock: ManualClock) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, ());
  let handler_log = log.clone();
  let handler_clock = clock.clone();
  fsm.when(1, move |_context: &mut ActorContext<'_>, view: &FsmView<u8>, event: &Message, _data: &()| {
    let text = event.downcast_ref::<&'static str>().copied().unwrap_or("?");
    handler_log.lock().unwrap().push(format!("recv {text}"));
    match text {
      | "arm-kill" => {
        view.start_single_timer("k", Message::new(Kill), Duration::from_millis(50))?;
      },
      | "cancel-kill-advance-panic" => {
        view.cancel_timer("k");
        handler_clock.advance(Duration::from_millis(60));
        panic!("boom after cancel kill");
      },
      | "arm-pp" => {
        view.start_single_timer("p", Message::new(PoisonPill), Duration::from_millis(50))?;
      },
      | "cancel-pp-advance-panic" => {
        view.cancel_timer("p");
        handler_clock.advance(Duration::from_millis(60));
        panic!("boom after cancel pp");
      },
      | "check-pp-active" => {
        handler_log.lock().unwrap().push(format!("active {}", view.is_timer_active("p")));
      },
      | "start-tick-advance-panic" => {
        view.start_single_timer("t", Message::new("tick"), Duration::from_millis(100))?;
        handler_clock.advance(Duration::from_millis(40));
        panic!("boom after start tick");
      },
      | "start-tick-advance-ok" => {
        view.start_single_timer("t", Message::new("tick"), Duration::from_millis(100))?;
        handler_clock.advance(Duration::from_millis(60));
      },
      | "goto-2" => return Ok(Some(FsmState::goto(2))),
      | "goto-3" => return Ok(Some(FsmState::goto(3))),
      | "miss" => return Ok(Some(FsmState::goto(9))),
      | "arm-old-kill" => {
        view.start_single_timer("old", Message::new(Kill), Duration::from_millis(50))?;
      },
      | "advance-over-rearm-old" => {
        handler_clock.advance(Duration::from_millis(60));
        view.start_single_timer("old", Message::new("new"), OVER)?;
      },
      | "advance-zero-delay-rearm-old" => {
        handler_clock.advance(Duration::from_millis(60));
        view.start_timer_with_fixed_delay("old", Message::new("new"), Duration::ZERO)?;
      },
      | "advance-zero-rate-rearm-old" => {
        handler_clock.advance(Duration::from_millis(60));
        view.start_timer_at_fixed_rate("old", Message::new("new"), Duration::ZERO)?;
      },
      | _ => {},
    }
    Ok(Some(FsmState::stay()))
  });
  let state2_log = log.clone();
  fsm.when(2, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &()| {
    if let Some(text) = event.downcast_ref::<&'static str>() {
      state2_log.lock().unwrap().push(format!("recv {text}"));
    }
    Ok(Some(FsmState::stay()))
  });
  fsm.when(3, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| {
    Ok(Some(FsmState::stay()))
  });
  let trans_clock = clock;
  fsm.on_transition_with_view(move |_context: &mut ActorContext<'_>, view: &FsmView<u8>, from: &u8, to: &u8| {
    log.lock().unwrap().push(format!("T {from}->{to}"));
    match (*from, *to) {
      | (1, 2) => {
        view.start_single_timer("t", Message::new("tick"), Duration::from_millis(100))?;
        trans_clock.advance(Duration::from_millis(60));
      },
      | (1, 3) => {
        view.cancel_timer("k");
        trans_clock.advance(Duration::from_millis(60));
        panic!("boom in transition after cancel");
      },
      | _ => {},
    }
    Ok(())
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

#[test]
fn cancelled_kill_timer_before_panic_does_not_kill_restarted_instance() {
  let mut world = World::new();
  let actor = world.spawn(SupervisorStrategy::default_strategy());
  world.send(&actor, "arm-kill");
  world.send(&actor, "cancel-kill-advance-panic");

  assert!(!world.system.is_actor_terminated(&actor), "cancelled Kill timer terminated the restarted actor");
  world.send(&actor, "ping");
  assert_eq!(world.received("ping"), 1);
  assert!(!world.system.is_actor_terminated(&actor));
}

#[test]
fn cancelled_timer_before_panic_does_not_fire_when_actor_continues() {
  let mut world = World::new();
  let actor = world.spawn(SupervisorStrategy::default_strategy());
  world.send(&actor, "arm-pp");
  let outcome =
    world.system.downgrade().receive_directly(&actor, Message::new("cancel-pp-advance-panic"), world.tester.clone());
  assert!(matches!(outcome, RunOutcome::Failed { .. }));
  world.system.run_until_idle();

  assert!(!world.system.is_actor_terminated(&actor), "cancelled PoisonPill timer fired despite cancel before panic");
  world.send(&actor, "check-pp-active");
  assert_eq!(world.lines("active "), ["active false"]);
}

#[test]
fn started_timer_before_panic_fires_from_call_site_when_actor_continues() {
  let mut world = World::new();
  let actor = world.spawn(SupervisorStrategy::default_strategy());
  let outcome =
    world.system.downgrade().receive_directly(&actor, Message::new("start-tick-advance-panic"), world.tester.clone());
  assert!(matches!(outcome, RunOutcome::Failed { .. }));
  world.system.run_until_idle();

  assert_eq!(world.received("tick"), 0);
  world.advance(Duration::from_millis(59));
  assert_eq!(world.received("tick"), 0);
  world.advance(Duration::from_millis(1));
  assert_eq!(world.received("tick"), 1, "timer started before panic did not fire at call_site + 100ms");
}

#[test]
fn timer_started_in_state_function_counts_deadline_from_call_site() {
  let mut world = World::new();
  let actor = world.spawn(SupervisorStrategy::default_strategy());
  world.send(&actor, "start-tick-advance-ok");

  assert_eq!(world.received("tick"), 0);
  world.advance(Duration::from_millis(39));
  assert_eq!(world.received("tick"), 0);
  world.advance(Duration::from_millis(1));
  assert_eq!(world.received("tick"), 1, "timer did not fire at call_site + 100ms");
}

#[test]
fn timer_started_in_transition_handler_counts_deadline_from_call_site() {
  let mut world = World::new();
  let actor = world.spawn(SupervisorStrategy::default_strategy());
  world.send(&actor, "goto-2");

  assert_eq!(world.received("tick"), 0);
  world.advance(Duration::from_millis(39));
  assert_eq!(world.received("tick"), 0);
  world.advance(Duration::from_millis(1));
  assert_eq!(world.received("tick"), 1, "transition timer did not fire at call_site + 100ms");
}

#[test]
fn stopped_actor_with_stop_reason_delivers_timer_dead_letter_from_call_site() {
  let mut world = World::new();
  let actor = world.spawn(SupervisorStrategy::stopping_strategy());
  world.send(&actor, "miss");
  world.send(&actor, "start-tick-advance-panic");
  assert!(world.system.is_actor_terminated(&actor));
  assert_eq!(world.dead_letters_for(&actor), 0);

  world.advance(Duration::from_millis(59));
  assert_eq!(world.dead_letters_for(&actor), 0);
  world.advance(Duration::from_millis(1));
  assert_eq!(
    world.dead_letters_for(&actor),
    1,
    "timer did not deliver DeadLetter at call_site + 100ms after stop with stop_reason_recorded"
  );
}

#[test]
fn cancelled_kill_timer_in_transition_handler_before_panic_does_not_fire() {
  let mut world = World::new();
  let actor = world.spawn(SupervisorStrategy::default_strategy());
  world.send(&actor, "arm-kill");
  world.send(&actor, "goto-3");

  assert!(!world.system.is_actor_terminated(&actor), "cancelled Kill timer fired during transition panic");
  world.send(&actor, "ping");
  assert_eq!(world.received("ping"), 1);
}

fn assert_rearm_rejection_cancels_old_kill_immediately(event: &'static str) {
  let mut world = World::new();
  let actor = world.spawn(SupervisorStrategy::default_strategy());
  world.send(&actor, "arm-old-kill");
  world.send(&actor, event);

  assert!(
    !world.system.is_actor_terminated(&actor),
    "old Kill timer survived {event} and terminated the restarted actor"
  );
  world.send(&actor, "ping");
  assert_eq!(world.received("ping"), 1);
}

#[test]
fn over_limit_rearm_cancels_old_kill_timer_before_supervision_roundtrip() {
  assert_rearm_rejection_cancels_old_kill_immediately("advance-over-rearm-old");
}

#[test]
fn zero_fixed_delay_rearm_cancels_old_kill_timer_before_supervision_roundtrip() {
  assert_rearm_rejection_cancels_old_kill_immediately("advance-zero-delay-rearm-old");
}

#[test]
fn zero_fixed_rate_rearm_cancels_old_kill_timer_before_supervision_roundtrip() {
  assert_rearm_rejection_cancels_old_kill_immediately("advance-zero-rate-rearm-old");
}
