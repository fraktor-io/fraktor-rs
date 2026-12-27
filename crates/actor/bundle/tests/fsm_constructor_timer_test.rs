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

//! What a machine does in its constructor (#1209, #1688, #2761).
//!
//! In Pekko v2.0.0 the constructor has the context of the actor
//! (`actor/ActorCell.scala:641-645`, `actor/Actor.scala:499-507`). So
//! `startTimer` and `cancelTimer` (`actor/FSM.scala:596-618`) reach the
//! scheduler at the call, and `initialize` (`actor/FSM.scala:700-701`) makes its
//! transition there.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::support::SteppedScheduler;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_system::ActorSystem,
  actor::{
    actor_ref::ActorRef,
    dead_letter::DeadLetter,
    fsm::{Fsm, FsmState, StateTimeout},
    scheduler::Scheduler,
    setup::{ActorSystemSetup, SchedulerSetup},
    Props,
  },
  event::EventClass,
  message::Message,
};

use std::time::Instant;
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum State {
  Idle,
  Active,
}

#[test]
fn fsm_must_allow_starting_and_cancelling_named_timers_in_constructor_before_initialize() {
  let received = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let received_in_actor = Arc::clone(&received);

  let mut system = ActorSystem::new("FsmConstructorTimers", Arc::new(ChannelBoundary::new()));
  let props = Props::with_context(move |context| {
    let received = Arc::clone(&received_in_actor);
    let mut fsm = Fsm::new(context);
    fsm.start_with(State::Idle, ());
    fsm.when(State::Idle, move |_ctx, _view, message, ()| {
      if let Some(&text) = message.downcast_ref::<&'static str>() {
        received.lock().unwrap().push(text);
        return Ok(Some(FsmState::stay()));
      }
      Ok(None)
    });
    let delay = TestTimeFactor::from_env().dilated(Duration::from_millis(20));
    fsm.start_single_timer("T", Message::new("fired"), delay).expect("the scheduler takes the timer");
    fsm.start_timer_with_fixed_delay("C", Message::new("cancelled"), delay).expect("the scheduler takes the timer");
    fsm.cancel_timer("C");
    assert!(fsm.is_timer_active("T"));
    assert!(!fsm.is_timer_active("C"));
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });

  let _actor = system.actor_of(props);
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(2));
  while Instant::now() < deadline {
    system.run_until_idle();
    if !received.lock().unwrap().is_empty() {
      break;
    }
    system.await_envelope(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }

  assert_eq!(*received.lock().unwrap(), vec!["fired"]);
  let terminated = system.terminate();
  drop(terminated);
}

#[test]
fn fsm_must_allow_starting_named_timer_in_constructor_without_calling_initialize() {
  let received = Arc::new(Mutex::new(Vec::<&'static str>::new()));
  let received_in_actor = Arc::clone(&received);

  let mut system = ActorSystem::new("FsmConstructorTimerNoInit", Arc::new(ChannelBoundary::new()));
  let props = Props::with_context(move |context| {
    let received = Arc::clone(&received_in_actor);
    let mut fsm = Fsm::new(context);
    fsm.start_with(State::Idle, ());
    fsm.when(State::Idle, move |_ctx, _view, message, ()| {
      if let Some(&text) = message.downcast_ref::<&'static str>() {
        received.lock().unwrap().push(text);
        return Ok(Some(FsmState::stay()));
      }
      Ok(None)
    });
    let delay = TestTimeFactor::from_env().dilated(Duration::from_millis(20));
    fsm.start_single_timer("T", Message::new("no-init"), delay).expect("the scheduler takes the timer");
    assert!(fsm.is_timer_active("T"));
    fsm
  });

  let _actor = system.actor_of(props);
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(2));
  while Instant::now() < deadline {
    system.run_until_idle();
    if !received.lock().unwrap().is_empty() {
      break;
    }
    system.await_envelope(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }

  assert_eq!(*received.lock().unwrap(), vec!["no-init"]);
  let terminated = system.terminate();
  drop(terminated);
}

#[test]
fn fsm_transition_handler_registered_after_initialize_must_not_hear_initial_transition() {
  let transitions = Arc::new(Mutex::new(Vec::<(&'static str, State, State, i32, i32)>::new()));
  let transitions_in_actor = Arc::clone(&transitions);

  let mut system = ActorSystem::new("FsmLateTransitionHandler", Arc::new(ChannelBoundary::new()));
  let props = Props::with_context(move |context| {
    let before = Arc::clone(&transitions_in_actor);
    let after = Arc::clone(&transitions_in_actor);
    let after_view = Arc::clone(&transitions_in_actor);
    let mut fsm = Fsm::new(context);
    fsm.start_with(State::Idle, 10_i32);
    fsm.when(State::Idle, |_ctx, _view, message, _data| {
      if message.downcast_ref::<&'static str>() == Some(&"go") {
        return Ok(Some(FsmState::goto(State::Active).using(20)));
      }
      Ok(None)
    });
    fsm.when(State::Active, |_ctx, _view, _message, _data| Ok(Some(FsmState::stay())));
    fsm.on_transition_with_data(move |_ctx, from, to, prev, next| {
      before.lock().unwrap().push(("before", *from, *to, *prev, *next));
    });
    fsm.initialize(context).expect("the machine enters its first state");
    fsm.on_transition_with_data(move |_ctx, from, to, prev, next| {
      after.lock().unwrap().push(("after", *from, *to, *prev, *next));
    });
    fsm.on_transition_with_view(move |_ctx, _view, from, to| {
      after_view.lock().unwrap().push(("after_view", *from, *to, -1, -1));
      Ok(())
    });
    fsm
  });

  let actor = system.actor_of(props);
  system.run_until_idle();
  assert_eq!(
    *transitions.lock().unwrap(),
    vec![("before", State::Idle, State::Idle, 10, 10)],
    "handlers registered after initialize() must not hear the initial transition"
  );

  actor.tell("go", system.dead_letters());
  system.run_until_idle();
  assert_eq!(
    *transitions.lock().unwrap(),
    vec![
      ("before", State::Idle, State::Idle, 10, 10),
      ("before", State::Idle, State::Active, 10, 20),
      ("after", State::Idle, State::Active, 10, 20),
      ("after_view", State::Idle, State::Active, -1, -1),
    ],
    "handlers registered after initialize() must still hear later transitions"
  );
  let terminated = system.terminate();
  drop(terminated);
}

#[test]
fn fsm_state_timeout_registered_after_initialize_must_not_arm_on_initial_transition() {
  let timeouts = Arc::new(Mutex::new(0_usize));
  let timeouts_in_actor = Arc::clone(&timeouts);

  let mut system = ActorSystem::new("FsmLateStateTimeout", Arc::new(ChannelBoundary::new()));
  let props = Props::with_context(move |context| {
    let timeouts = Arc::clone(&timeouts_in_actor);
    let mut fsm = Fsm::new(context);
    fsm.start_with(State::Idle, ());
    fsm.when(State::Idle, move |_ctx, _view, message, ()| {
      if message.downcast_ref::<StateTimeout>().is_some() {
        *timeouts.lock().unwrap() += 1;
        return Ok(Some(FsmState::stay()));
      }
      if message.downcast_ref::<&'static str>() == Some(&"stay") {
        return Ok(Some(FsmState::stay()));
      }
      Ok(None)
    });
    fsm.initialize(context).expect("the machine enters its first state");
    let timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(20));
    fsm.when_with_state_timeout(State::Idle, Some(timeout), |_ctx, _view, _message, ()| Ok(None));
    fsm
  });

  let actor = system.actor_of(props);
  let wait_until = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_millis(80));
  while Instant::now() < wait_until {
    system.run_until_idle();
    system.await_envelope(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }
  system.run_until_idle();
  assert_eq!(
    *timeouts.lock().unwrap(),
    0,
    "state timeout registered after initialize() must not arm during the initial transition"
  );

  actor.tell("stay", system.dead_letters());
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(2));
  while Instant::now() < deadline {
    system.run_until_idle();
    if *timeouts.lock().unwrap() > 0 {
      break;
    }
    system.await_envelope(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  }
  assert!(
    *timeouts.lock().unwrap() >= 1,
    "subsequent transition must arm the state timeout registered after initialize()"
  );
  let terminated = system.terminate();
  drop(terminated);
}

#[test]
fn fsm_start_with_after_initialize_must_not_change_initial_transition_state_and_data() {
  let transitions = Arc::new(Mutex::new(Vec::<(State, State, i32, i32)>::new()));
  let observed_state = Arc::new(Mutex::new(Vec::<(State, i32)>::new()));
  let transitions_in_actor = Arc::clone(&transitions);
  let observed_in_actor = Arc::clone(&observed_state);

  let mut system = ActorSystem::new("FsmLateStartWith", Arc::new(ChannelBoundary::new()));
  let props = Props::with_context(move |context| {
    let transitions = Arc::clone(&transitions_in_actor);
    let observed_idle = Arc::clone(&observed_in_actor);
    let observed_active = Arc::clone(&observed_in_actor);
    let mut fsm = Fsm::new(context);
    fsm.start_with(State::Idle, 10_i32);
    fsm.when(State::Idle, move |_ctx, _view, message, data| {
      if message.downcast_ref::<&'static str>() == Some(&"probe") {
        observed_idle.lock().unwrap().push((State::Idle, *data));
        return Ok(Some(FsmState::stay()));
      }
      Ok(None)
    });
    fsm.when(State::Active, move |_ctx, _view, message, data| {
      if message.downcast_ref::<&'static str>() == Some(&"probe") {
        observed_active.lock().unwrap().push((State::Active, *data));
        return Ok(Some(FsmState::stay()));
      }
      Ok(None)
    });
    fsm.on_transition_with_data(move |_ctx, from, to, prev, next| {
      transitions.lock().unwrap().push((*from, *to, *prev, *next));
    });
    fsm.initialize(context).expect("the machine enters its first state");
    fsm.start_with(State::Active, 99_i32);
    fsm
  });

  let actor = system.actor_of(props);
  system.run_until_idle();
  assert_eq!(
    *transitions.lock().unwrap(),
    vec![(State::Idle, State::Idle, 10, 10)],
    "start_with() after initialize() must not change the initial transition state or data"
  );

  actor.tell("probe", system.dead_letters());
  system.run_until_idle();
  assert_eq!(
    *observed_state.lock().unwrap(),
    vec![(State::Active, 99)],
    "start_with() after initialize() must still set the current state and data for subsequent events"
  );
  let terminated = system.terminate();
  drop(terminated);
}

const DELAY: Duration = Duration::from_millis(100);

/// A system whose timers come due when the test moves the clock of the scheduler.
fn stepped_system(name: &str) -> (ActorSystem, Arc<SteppedScheduler>) {
  let scheduler = SteppedScheduler::new();
  let supplied = Arc::clone(&scheduler);
  let setup = SchedulerSetup::new(move |_, _, _| Arc::clone(&supplied) as Arc<dyn Scheduler>);
  let setup = ActorSystemSetup::empty().with_setup(setup);
  (ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup), scheduler)
}

/// The recipients of the dead letters from here on.
fn recipients_of_dead_letters(system: &mut ActorSystem) -> Arc<Mutex<Vec<ActorRef>>> {
  let recipients = Arc::new(Mutex::new(Vec::new()));
  let noted = Arc::clone(&recipients);
  let listener = system.function_ref("dead-letters", move |_, message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      noted.lock().unwrap().push(letter.recipient().clone());
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
  recipients
}

#[test]
fn a_timer_outlives_the_failure_of_the_constructor_that_started_it() {
  let (mut system, scheduler) = stepped_system("FsmConstructorFailsAfterTimer");
  let dead = recipients_of_dead_letters(&mut system);
  let actor = system.actor_of(Props::with_context(|context| -> Fsm<State, ()> {
    let mut fsm = Fsm::new(context);
    fsm.start_with(State::Idle, ());
    fsm.start_single_timer("T", Message::new("fired"), DELAY).expect("the scheduler takes the timer");
    panic!("the constructor fails after it has started a timer")
  }));
  system.run_until_idle();
  assert!(system.is_actor_terminated(&actor));

  scheduler.advance_until(DELAY);
  system.run_until_idle();
  assert_eq!(*dead.lock().unwrap(), [actor], "the timer fires and finds no actor");
}

#[test]
fn a_constructor_timer_that_comes_due_is_ahead_of_a_later_message() {
  let (mut system, scheduler) = stepped_system("FsmConstructorTimerFirst");
  let heard = Arc::new(Mutex::new(Vec::new()));
  let (time, heard_by_actor) = (Arc::clone(&scheduler), Arc::clone(&heard));
  let _actor = system.actor_of(Props::with_context(move |context| {
    let heard = Arc::clone(&heard_by_actor);
    let mut fsm = Fsm::new(context);
    fsm.start_with(State::Idle, ());
    fsm.when(State::Idle, move |_ctx, _view, message, ()| {
      heard.lock().unwrap().extend(message.downcast_ref::<&'static str>().copied());
      Ok(Some(FsmState::stay()))
    });
    fsm.start_single_timer("T", Message::new("timer"), DELAY).expect("the scheduler takes the timer");
    time.advance_until(DELAY);
    context.self_ref().tell("message", context.dead_letters());
    fsm
  }));
  system.run_until_idle();
  scheduler.advance_until(DELAY * 2);
  system.run_until_idle();
  assert_eq!(*heard.lock().unwrap(), ["timer", "message"]);
}

#[test]
fn an_initialize_stands_when_its_constructor_fails_afterwards() {
  let (mut system, scheduler) = stepped_system("FsmConstructorFailsAfterInitialize");
  let dead = recipients_of_dead_letters(&mut system);
  let moves = Arc::new(Mutex::new(Vec::new()));
  let moves_in_actor = Arc::clone(&moves);
  let actor = system.actor_of(Props::with_context(move |context| -> Fsm<State, ()> {
    let moves = Arc::clone(&moves_in_actor);
    let mut fsm = Fsm::new(context);
    fsm.start_with(State::Idle, ());
    fsm.when_with_state_timeout(State::Idle, Some(DELAY), |_ctx, _view, _message, ()| Ok(None));
    fsm.on_transition(move |_ctx, from, to| moves.lock().unwrap().push((*from, *to)));
    fsm.initialize(context).expect("the machine enters its first state");
    panic!("the constructor fails after `initialize`")
  }));
  system.run_until_idle();
  assert!(system.is_actor_terminated(&actor));
  assert_eq!(*moves.lock().unwrap(), [(State::Idle, State::Idle)], "the handler heard the initial transition");

  scheduler.advance_until(DELAY);
  system.run_until_idle();
  assert_eq!(*dead.lock().unwrap(), [actor], "the state timeout fires and finds no actor");
}

#[test]
fn initialize_makes_its_transition_before_the_constructor_goes_on() {
  let (mut system, scheduler) = stepped_system("FsmConstructorInitializeOrder");
  let steps = Arc::new(Mutex::new(Vec::new()));
  let (booked, steps_in_actor) = (Arc::clone(&scheduler), Arc::clone(&steps));
  let _actor = system.actor_of(Props::with_context(move |context| {
    let heard = Arc::clone(&steps_in_actor);
    let mut fsm = Fsm::new(context);
    fsm.start_with(State::Idle, ());
    fsm.when_with_state_timeout(State::Idle, Some(DELAY), |_ctx, _view, _message, ()| Ok(None));
    fsm.on_transition(move |_ctx, _from, _to| heard.lock().unwrap().push("transition"));
    fsm.initialize(context).expect("the machine enters its first state");
    steps_in_actor.lock().unwrap().push("after initialize");
    assert_eq!(booked.scheduled(), [(0, DELAY)], "the state timeout stands");
    fsm
  }));
  system.run_until_idle();
  assert_eq!(*steps.lock().unwrap(), ["transition", "after initialize"]);
}
