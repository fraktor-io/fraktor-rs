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

// The termination contract of `Fsm::on_termination` beyond the three cases
// ported in `fsm_actor_spec.rs` (#302). These are not ported from a Pekko test
// file and are not counted in the ledger. Each case names the lines of
// Pekko v2.0.0's `FSM.scala` it pins:
//
// - `terminate` (`:933-946`) calls the handler once per recorded stop reason,
//   after the error a failure logs and with the state and data it put in place.
// - A stop from a state function sends its replies first and stops the actor
//   after the handler (`:874-884`); no transition handler or listener hears it.
// - A `goto` into a state with no state function calls the handler with the
//   failure and keeps the actor running (`:886-888`); the next stop calls it
//   again only after a transition, a `stay` included, clears the reason
//   (`:893-899`).
// - `postStop` (`:924-931`) calls it with `Shutdown`, also from the old
//   instance of a restart, as the default `preRestart` runs `postStop`.
// - `onTermination` replaces the handler set before (`:679-680`).
// - `TestFSMRef.setState` with a stop reason (`TestFSMRef.scala:66-72`) names
//   the state and data the handler receives, a state with no function included.
// - The tail of "unlock the lock" (`FSMActorSpec.scala:96-99`, `:163-168`) and
//   the reason of "log events and transitions if asked to do so" (`:263-313`).

use core::time::Duration;

use std::sync::{Arc, Mutex, Weak};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{
  fsm::{CurrentState, Fsm, FsmState, FsmStopReason, FsmView, SubscribeTransitionCallBack, Transition},
  ActorContext, Props,
};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

use core::any::Any;
const SYSTEM_NAME: &str = "FsmTermination";

/// A state with no state function.
const NOWHERE: u8 = 9;

type Log = Arc<Mutex<Vec<String>>>;

/// Records the errors the system logs into the log the handler writes to, so
/// the two keep their order.
struct ErrorSink {
  log: Log,
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.log.lock().unwrap().push(format!("error {}", event.message().expect("the event carries a message")));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

fn reason_name(reason: &FsmStopReason) -> String {
  match reason {
    | FsmStopReason::Normal => "Normal".to_string(),
    | FsmStopReason::Shutdown => "Shutdown".to_string(),
    | FsmStopReason::Failure(cause) => match cause.downcast_ref::<String>() {
      | Some(text) => format!("Failure({text})"),
      | None => match cause.downcast_ref::<&'static str>() {
        | Some(text) => format!("Failure({text})"),
        | None => "Failure(?)".to_string(),
      },
    },
  }
}

/// The handler line a stop writes.
fn stopped(reason: &str, state: u8, data: u32) -> String {
  format!("stop {reason} {state} {data}")
}

/// A system whose actors run when `run_until_idle` drives them, whose state
/// function panics reach the supervisor, and whose errors go to the log.
struct World {
  system: ActorSystem,
  log: Log,
  tester: ActorRef,
}

impl World {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty().and(Dispatchers::new(vec![DispatcherConfig {
      id: CALLING_THREAD_DISPATCHER_ID.to_string(),
      kind: DispatcherKind::CallingThread,
    }]));
    let mut system = ActorSystem::with_setup_and_failure_catcher(
      SYSTEM_NAME,
      Arc::new(ChannelBoundary::new()),
      setup,
      Arc::new(UnwindCatcher),
    );
    let log = Log::default();
    system.set_event_sink(Arc::new(ErrorSink { log: log.clone() }));
    let replies = log.clone();
    let tester = system.function_ref("tester", move |_: Option<&ActorRef>, message: Message| {
      if let Some(text) = message.downcast_ref::<&'static str>() {
        replies.lock().unwrap().push(format!("reply {text}"));
      } else if let Some(current) = message.downcast_ref::<CurrentState<u8>>() {
        replies.lock().unwrap().push(format!("current {}", current.state));
      } else if let Some(transition) = message.downcast_ref::<Transition<u8>>() {
        replies.lock().unwrap().push(format!("transition {}->{}", transition.from, transition.to));
      }
    });
    Self { system, log, tester }
  }

  fn spawn(
    &mut self,
    factory: fn(&mut ActorContext<'_>, Log) -> Fsm<u8, u32>,
    strategy: SupervisorStrategy,
  ) -> ActorRef {
    let log = self.log.clone();
    let props = Props::with_context(move |context| factory(context, log.clone()));
    let path =
      ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("the root path parses").with_child("user");
    let parent = self.system.resolve_actor_ref(&path);
    let actor = self.system.downgrade().try_spawn_child(&parent, props, None, strategy).expect("the child spawns");
    self.system.run_until_idle();
    actor
  }

  fn send(&mut self, actor: &ActorRef, event: &'static str) {
    actor.tell(event, self.tester.clone());
    self.system.run_until_idle();
  }

  fn stop(&mut self, actor: &ActorRef) {
    self.system.stop(actor);
    self.system.run_until_idle();
  }

  fn lines(&self) -> Vec<String> {
    self.log.lock().unwrap().clone()
  }
}

fn word(event: &Message) -> Option<&'static str> {
  event.downcast_ref::<&'static str>().copied()
}

/// State 1 holds a counter. `bump` adds one with a `stay`, `go` moves to state
/// 2, `miss` goes to a state with no state function, `stop`, `shutdown`,
/// `fail`, and `fail-with-data` stop, `bye` stops with a reply, and `panic`
/// panics. State 2 answers `back` by going to state 1.
fn machine(context: &mut ActorContext<'_>, log: Log) -> Fsm<u8, u32> {
  let mut fsm = Fsm::new(context);
  fsm.with_state_display();
  fsm.start_with(1, 0);
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, data: &u32| {
    let Some(received) = word(event) else {
      return Ok(None);
    };
    match received {
      | "bump" => Ok(Some(FsmState::stay().using(data + 1))),
      | "go" => Ok(Some(FsmState::goto(2))),
      | "miss" => Ok(Some(FsmState::goto(NOWHERE))),
      | "stop" => Ok(Some(FsmState::stop())),
      | "shutdown" => Ok(Some(FsmState::stop_with_reason(FsmStopReason::Shutdown))),
      | "fail" => Ok(Some(FsmState::stop_with_reason(FsmStopReason::failure("boom")))),
      | "fail-with-data" => Ok(Some(FsmState::stop_with_reason_and_data(FsmStopReason::failure("boom"), 77))),
      | "bye" => Ok(Some(FsmState::stop().replying("bye"))),
      | "panic" => panic!("the state function fails"),
      | _ => Ok(None),
    }
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &u32| {
    let Some(received) = word(event) else {
      return Ok(None);
    };
    match received {
      | "back" => Ok(Some(FsmState::goto(1))),
      | _ => Ok(None),
    }
  });
  let transitions = log.clone();
  fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
    transitions.lock().unwrap().push(format!("on_transition {from}->{to}"));
  });
  fsm.on_termination(move |_context, reason, state, data| {
    log.lock().unwrap().push(stopped(&reason_name(reason), *state, *data));
  });
  fsm
}

fn restarting() -> SupervisorStrategy {
  SupervisorStrategy::default_strategy()
}

// The tail of "unlock the lock": `stop(FSM.Shutdown)` from a state function
// reaches the handler with `Shutdown` and the state it stopped in.
#[test]
fn a_shutdown_stop_from_a_state_function_reaches_the_handler() {
  let mut world = World::new();
  let fsm = world.spawn(machine, restarting());
  world.send(&fsm, "shutdown");
  assert!(world.system.is_actor_terminated(&fsm));
  assert_eq!(world.lines(), [stopped("Shutdown", 1, 0)]);
}

// The reason of "log events and transitions if asked to do so": `stop()` is
// `Normal`, after a move to another state.
#[test]
fn a_plain_stop_reaches_the_handler_with_normal_in_the_state_it_stopped_in() {
  let mut world = World::new();
  let fsm = world.spawn(machine, restarting());
  world.send(&fsm, "bump");
  world.send(&fsm, "go");
  world.send(&fsm, "back");
  world.send(&fsm, "stop");
  assert_eq!(world.lines(), ["on_transition 1->2", "on_transition 2->1", &stopped("Normal", 1, 1)]);
}

// A failure stop logs its error before the handler runs, and the handler
// receives the data the stop names.
#[test]
fn a_failure_stop_logs_the_error_before_the_handler_with_the_new_data() {
  let mut world = World::new();
  let fsm = world.spawn(machine, restarting());
  world.send(&fsm, "fail-with-data");
  assert_eq!(world.lines(), ["error boom", &stopped("Failure(boom)", 1, 77)]);
}

// Replies go out before the handler runs, the actor stops after it, and
// neither a transition handler nor a listener hears the stop.
#[test]
fn a_stop_replies_first_and_tells_no_listener() {
  let mut world = World::new();
  let fsm = world.spawn(machine, restarting());
  fsm.tell(SubscribeTransitionCallBack(world.tester.clone()), world.tester.clone());
  world.system.run_until_idle();
  world.send(&fsm, "bye");
  assert!(world.system.is_actor_terminated(&fsm));
  assert_eq!(world.lines(), ["current 1", "reply bye", &stopped("Normal", 1, 0)]);
}

// A `goto` into a state with no state function calls the handler with the
// failure and keeps the machine running. A later stop that no transition
// preceded finds the reason still recorded and calls nothing.
#[test]
fn a_missing_state_calls_the_handler_once_and_keeps_the_reason() {
  let mut world = World::new();
  let fsm = world.spawn(machine, restarting());
  world.send(&fsm, "miss");
  assert!(!world.system.is_actor_terminated(&fsm), "the machine keeps running");
  fsm.tell(SubscribeTransitionCallBack(world.tester.clone()), world.tester.clone());
  world.system.run_until_idle();
  world.stop(&fsm);
  assert!(world.system.is_actor_terminated(&fsm));
  assert_eq!(
    world.lines(),
    ["error Next state 9 does not exist", &stopped("Failure(Next state 9 does not exist)", 1, 0), "current 1"]
  );
}

// A transition after the failure clears the reason, a `stay` that keeps the
// state included, so the next stop calls the handler again.
#[test]
fn a_stay_after_a_missing_state_rearms_the_handler() {
  let mut world = World::new();
  let fsm = world.spawn(machine, restarting());
  world.send(&fsm, "miss");
  world.send(&fsm, "bump");
  world.stop(&fsm);
  assert_eq!(
    world.lines(),
    [
      "error Next state 9 does not exist",
      &stopped("Failure(Next state 9 does not exist)", 1, 0),
      &stopped("Shutdown", 1, 1),
    ]
  );
}

// A stop from outside reaches the handler once, with `Shutdown`.
#[test]
fn a_stop_from_outside_reaches_the_handler_with_shutdown() {
  let mut world = World::new();
  let fsm = world.spawn(machine, restarting());
  world.send(&fsm, "bump");
  world.stop(&fsm);
  world.stop(&fsm);
  assert_eq!(world.lines(), [stopped("Shutdown", 1, 1)]);
}

// The old instance of a restart hears `Shutdown` with its own data, after the
// supervisor logs the failure; the new instance starts over and is not
// stopped.
#[test]
fn a_restart_calls_the_old_instances_handler_only() {
  let mut world = World::new();
  let fsm = world.spawn(machine, restarting());
  world.send(&fsm, "bump");
  world.send(&fsm, "bump");
  world.send(&fsm, "panic");
  assert!(!world.system.is_actor_terminated(&fsm), "the machine restarts");
  let failed = ["error the state function fails".to_string(), stopped("Shutdown", 1, 2)];
  assert_eq!(world.lines(), failed);
  world.send(&fsm, "stop");
  assert_eq!(world.lines(), [&failed[..], &[stopped("Normal", 1, 0)]].concat());
}

// `onTermination` keeps one handler: a second registration replaces the first.
#[test]
fn a_second_handler_replaces_the_first() {
  fn replaced(context: &mut ActorContext<'_>, log: Log) -> Fsm<u8, u32> {
    let mut fsm = machine(context, log.clone());
    fsm.on_termination(move |_context, reason, state, data| {
      log.lock().unwrap().push(format!("second {}", stopped(&reason_name(reason), *state, *data)));
    });
    fsm
  }
  let mut world = World::new();
  let fsm = world.spawn(replaced, restarting());
  world.send(&fsm, "stop");
  assert_eq!(world.lines(), [format!("second {}", stopped("Normal", 1, 0))]);
}

/// A value whose drop is recorded, held by a handler.
struct Held {
  dropped: Log,
  name: &'static str,
}

impl Drop for Held {
  fn drop(&mut self) {
    self.dropped.lock().unwrap().push(self.name.to_string());
  }
}

// The replaced handler is released at once, and the one in place is released
// with the machine, so a handler that holds an `Arc` keeps nothing alive.
#[test]
fn handlers_are_released_when_replaced_and_when_the_machine_stops() {
  let dropped = Log::default();
  let held = Arc::new(Held { dropped: dropped.clone(), name: "kept" });
  let weak: Weak<Held> = Arc::downgrade(&held);
  let first = Held { dropped: dropped.clone(), name: "replaced" };

  let mut world = World::new();
  let slot = Mutex::new(Some((first, held)));
  let replaced = dropped.clone();
  let props = Props::with_context(move |context| {
    let mut fsm = machine(context, Log::default());
    let (first, held) = slot.lock().unwrap().take().expect("the machine is built once");
    fsm.on_termination(move |_context, _reason, _state, _data| {
      let _first = &first;
    });
    fsm.on_termination(move |_context, _reason, _state, _data| {
      let _held = &held;
    });
    assert_eq!(*replaced.lock().unwrap(), ["replaced"], "the replaced handler is released at once");
    fsm
  });
  let fsm = world.system.actor_of(props);
  world.system.run_until_idle();
  assert!(weak.upgrade().is_some(), "the handler in place holds its value while the machine runs");

  world.stop(&fsm);
  assert!(weak.upgrade().is_none(), "the stopped machine still holds its handler");
  assert_eq!(*dropped.lock().unwrap(), ["replaced", "kept"]);
}

// `TestFSMRef.setState` with a stop reason hands the handler the state and data
// it names, a state with no state function included.
#[test]
fn set_state_with_a_stop_reason_names_the_state_and_data_the_handler_receives() {
  use fraktor_testkit::fraktorspec::FraktorSpec;
  use fraktor_testkit::test_fsm_ref::TestFsmRef;

  let mut spec = FraktorSpec::new(SYSTEM_NAME);
  let log = Log::default();
  let handler_log = log.clone();
  let fsm = TestFsmRef::new(spec.system_mut(), move |context| machine(context, handler_log.clone()));
  fsm.set_state_with_stop_reason(Some(NOWHERE), Some(77), None, Some(FsmStopReason::Normal));
  spec.await_cond(|| !log.lock().unwrap().is_empty(), Duration::from_secs(3));
  assert_eq!(*log.lock().unwrap(), [stopped("Normal", NOWHERE, 77)]);
  spec.terminate();
}

// RED test for #1426 (docs/pekko-differences.md row 193):
// Pekko v2.0.0 `FSM.scala:679-680, 690-701, 886-888, 933-946`:
// `initialize()` runs `makeTransition(currentState)` immediately; when the
// initial state has no state function, `terminate` records `Failure` and calls
// only the handler already registered at that point. A handler registered via
// `onTermination` *after* `initialize()` is never called (not even in `postStop`,
// because `stopReason` is already set).
#[test]
fn on_termination_registered_after_initialize_is_not_called_on_missing_initial_state() {
  fn build(context: &mut ActorContext<'_>, log: Log) -> Fsm<u8, u32> {
    let mut fsm = Fsm::<u8, u32>::new(context);
    fsm.with_state_display();
    fsm.start_with(NOWHERE, 0);
    fsm.initialize(context).expect("the machine enters its first state");
    fsm.on_termination(move |_context, reason, state, data| {
      log.lock().unwrap().push(stopped(&reason_name(reason), *state, *data));
    });
    fsm
  }

  let mut world = World::new();
  let fsm = world.spawn(build, restarting());
  world.stop(&fsm);
  let handler_calls: Vec<String> = world.lines().into_iter().filter(|line| line.starts_with("stop ")).collect();
  assert!(
    handler_calls.is_empty(),
    "onTermination registered after initialize() must not be called when initial state is missing (FSM.scala:690-701, 886-888, 933-946), got {handler_calls:?}",
  );
}
