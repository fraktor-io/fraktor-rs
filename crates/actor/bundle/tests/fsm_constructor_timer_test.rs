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

// RED tests for #1209 (docs/pekko-differences.md row 186):
// Pekko v2.0.0 `FSM.scala:553` (`startTimerWithFixedDelay`), `:593`
// (`startSingleTimer`), `:611` (`cancelTimer`), and `:690-701` (`initialize`)
// allow starting and cancelling named timers directly on `Fsm` outside state
// functions and transition handlers (e.g. in the actor constructor before
// `initialize()`, or even without calling `initialize()`).

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::actor_system::ActorSystem,
  actor::{
    fsm::{Fsm, FsmState, StateTimeout},
    Props,
  },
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
  let props = Props::new(move || {
    let received = Arc::clone(&received_in_actor);
    let mut fsm = Fsm::new();
    fsm.start_with(State::Idle, ());
    fsm.when(State::Idle, move |_ctx, _view, message, ()| {
      if let Some(&text) = message.downcast_ref::<&'static str>() {
        received.lock().unwrap().push(text);
        return Some(FsmState::stay());
      }
      None
    });
    let delay = TestTimeFactor::from_env().dilated(Duration::from_millis(20));
    fsm.start_single_timer("T", Message::new("fired"), delay);
    fsm.start_timer_with_fixed_delay("C", Message::new("cancelled"), delay);
    fsm.cancel_timer("C");
    assert!(fsm.is_timer_active("T"));
    assert!(!fsm.is_timer_active("C"));
    fsm.initialize();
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
  let props = Props::new(move || {
    let received = Arc::clone(&received_in_actor);
    let mut fsm = Fsm::new();
    fsm.start_with(State::Idle, ());
    fsm.when(State::Idle, move |_ctx, _view, message, ()| {
      if let Some(&text) = message.downcast_ref::<&'static str>() {
        received.lock().unwrap().push(text);
        return Some(FsmState::stay());
      }
      None
    });
    let delay = TestTimeFactor::from_env().dilated(Duration::from_millis(20));
    fsm.start_single_timer("T", Message::new("no-init"), delay);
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
  let props = Props::new(move || {
    let before = Arc::clone(&transitions_in_actor);
    let after = Arc::clone(&transitions_in_actor);
    let after_view = Arc::clone(&transitions_in_actor);
    let mut fsm = Fsm::new();
    fsm.start_with(State::Idle, 10_i32);
    fsm.when(State::Idle, |_ctx, _view, message, _data| {
      if message.downcast_ref::<&'static str>() == Some(&"go") {
        return Some(FsmState::goto(State::Active).using(20));
      }
      None
    });
    fsm.when(State::Active, |_ctx, _view, _message, _data| Some(FsmState::stay()));
    fsm.on_transition_with_data(move |_ctx, from, to, prev, next| {
      before.lock().unwrap().push(("before", *from, *to, *prev, *next));
    });
    fsm.initialize();
    fsm.on_transition_with_data(move |_ctx, from, to, prev, next| {
      after.lock().unwrap().push(("after", *from, *to, *prev, *next));
    });
    fsm.on_transition_with_view(move |_ctx, _view, from, to| {
      after_view.lock().unwrap().push(("after_view", *from, *to, -1, -1));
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
  let props = Props::new(move || {
    let timeouts = Arc::clone(&timeouts_in_actor);
    let mut fsm = Fsm::new();
    fsm.start_with(State::Idle, ());
    fsm.when(State::Idle, move |_ctx, _view, message, ()| {
      if message.downcast_ref::<StateTimeout>().is_some() {
        *timeouts.lock().unwrap() += 1;
        return Some(FsmState::stay());
      }
      if message.downcast_ref::<&'static str>() == Some(&"stay") {
        return Some(FsmState::stay());
      }
      None
    });
    fsm.initialize();
    let timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(20));
    fsm.when_with_state_timeout(State::Idle, Some(timeout), |_ctx, _view, _message, ()| None);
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
  let props = Props::new(move || {
    let transitions = Arc::clone(&transitions_in_actor);
    let observed_idle = Arc::clone(&observed_in_actor);
    let observed_active = Arc::clone(&observed_in_actor);
    let mut fsm = Fsm::new();
    fsm.start_with(State::Idle, 10_i32);
    fsm.when(State::Idle, move |_ctx, _view, message, data| {
      if message.downcast_ref::<&'static str>() == Some(&"probe") {
        observed_idle.lock().unwrap().push((State::Idle, *data));
        return Some(FsmState::stay());
      }
      None
    });
    fsm.when(State::Active, move |_ctx, _view, message, data| {
      if message.downcast_ref::<&'static str>() == Some(&"probe") {
        observed_active.lock().unwrap().push((State::Active, *data));
        return Some(FsmState::stay());
      }
      None
    });
    fsm.on_transition_with_data(move |_ctx, from, to, prev, next| {
      transitions.lock().unwrap().push((*from, *to, *prev, *next));
    });
    fsm.initialize();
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
