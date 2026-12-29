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

// Ported from Pekko (Apache Pekko, actor-tests):
//   actor-tests/src/test/scala/org/apache/pekko/actor/FSMActorSpec.scala
//   (Pekko v2.0.0)
// Original test names are kept as comments next to the ported cases.
//
// All nine cases are ported here: "unlock the lock" (`:120-169`), "log
// termination" (`:171-187`), the three `onTermination` cases (`:189-261`),
// the two `LoggingFSM` cases (`:263-313`, `:315-333`, #1658), "allow
// transforming of state results" (`:335-352`, #1659), and "allow cancelling
// stateTimeout by issuing forMax(Duration.Inf)" (`:354-386`). The
// termination contract of the first and of the `LoggingFSM` case is checked
// in `fsm_termination_test.rs`.
//
// The original's machines are `FSM[Int, Null]` and `FSM[String, Null]`, whose
// data type has the single value `null`; the port's data is `()`, which also
// has a single value. `FSM[Int, String]` starts with a `null` string, which is
// `None` of `Option<String>`.
//
// The original's handler sends the `StopEvent` itself. `FSM.Failure` carries
// any cause, so the port's `FsmStopReason` has no equality, and the handler
// sends a `StopEvent` of the test with the reason's name instead.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use std::sync::{Arc, OnceLock};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::fsm::logging::FsmLogEntry;
use fraktor_actor_kernel::kernel::actor::fsm::CurrentState;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmStopReason;
use fraktor_actor_kernel::kernel::actor::fsm::FsmTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::fsm::SubscribeTransitionCallBack;
use fraktor_actor_kernel::kernel::actor::fsm::Transition;
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Debug, Error as LoggingError, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use fraktor_testkit::test_kit::{TestLatch, TestProbe};

use core::fmt;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "FSMActorSpec";

/// How long a case waits for the machine to process what it was sent.
const SETTLE_MAX: Duration = Duration::from_secs(3);

/// The `FSM.Reason` a handler saw, by name.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Reason {
  Normal,
  Shutdown,
  Failure,
}

impl Reason {
  fn of(reason: &FsmStopReason) -> Self {
    match reason {
      | FsmStopReason::Normal => Self::Normal,
      | FsmStopReason::Shutdown => Self::Shutdown,
      | FsmStopReason::Failure(_) => Self::Failure,
    }
  }
}

/// Original: `StopEvent(reason, currentState, stateData)`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct StopEvent<S, D> {
  reason: Reason,
  state: S,
  data: D,
}

fn word(event: &Message) -> Option<&'static str> {
  event.downcast_ref::<&'static str>().copied()
}

// "run onTermination upon ActorRef.stop()" (`:189-207`)
//
// The original counts a latch down in `preStart` and waits for it before the
// stop. The port's machine has no `preStart` of its own to override, so the
// case waits for the `CurrentState` a subscription answers, which the machine
// sends only once it has started. The subscriber is a probe of its own, so the
// test actor receives only what the handler sends.
#[test]
fn runs_on_termination_upon_actor_ref_stop() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let props = Props::with_context(move |context| {
    let test_actor = test_actor.clone();
    let mut fsm: Fsm<i32, ()> = Fsm::new(context);
    fsm.start_with(1, ());
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &()| Ok(None));
    fsm.on_termination(move |_context, reason, state, data| {
      test_actor.tell(StopEvent { reason: Reason::of(reason), state: *state, data: *data }, test_actor.clone());
    });
    fsm
  });
  let fsm = spec.system_mut().actor_of(props);
  let mut started = TestProbe::new(spec.system_mut());
  fsm.tell(SubscribeTransitionCallBack(started.ref_handle()), started.ref_handle());
  let current: CurrentState<i32> = started.expect_msg_type();
  assert_eq!(current.state, 1, "the machine has started in state 1");

  spec.system_mut().stop(&fsm);

  let received: StopEvent<i32, ()> = spec.expect_msg_type();
  assert_eq!(received, StopEvent { reason: Reason::Shutdown, state: 1, data: () });
  spec.terminate();
}

// "run onTermination with updated state upon stop(reason, stateData)" (`:209-222`)
#[test]
fn runs_on_termination_with_updated_state_upon_stop_with_reason_and_data() {
  const EXPECTED: &str = "pigdog";
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let props = Props::with_context(move |context| {
    let test_actor = test_actor.clone();
    let mut fsm: Fsm<i32, Option<String>> = Fsm::new(context);
    fsm.start_with(1, None);
    fsm.when(
      1,
      |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, data: &Option<String>| match (
        event.downcast_ref::<i32>(),
        data,
      ) {
        | (Some(2), None) => {
          Ok(Some(FsmState::stop_with_reason_and_data(FsmStopReason::Normal, Some(EXPECTED.to_string()))))
        },
        | _ => Ok(None),
      },
    );
    fsm.on_termination(move |_context, reason, state, data| {
      if matches!(reason, FsmStopReason::Normal) && *state == 1 && data.as_deref() == Some(EXPECTED) {
        test_actor.tell("green", test_actor.clone());
      }
    });
    fsm
  });
  let actor = spec.system_mut().actor_of(props);
  actor.tell(2_i32, spec.test_actor());
  spec.expect_msg(&"green");
  spec.terminate();
}

// "cancel all timers when terminated" (`:224-261`)
//
// The original's handler reads the timers through the `TestFSMRef` it is
// built into, by a lazy value. The port keeps the reference in a cell the
// handler reads once the reference exists. The original's `TestActorRef`
// handles a tell before the next line runs; until #259 the case waits for the
// machine to process what it was sent before it reads the timers.
#[test]
fn cancels_all_timers_when_terminated() {
  const TIMER_NAMES: [&str; 3] = ["timer-1", "timer-2", "timer-3"];
  type Machine = TestFsmRef<&'static str, ()>;

  fn check_timers_active(fsm: &Machine, active: bool) {
    for timer in TIMER_NAMES {
      assert_eq!(fsm.is_timer_active(timer), active, "timer {timer}");
    }
    assert_eq!(fsm.is_state_timer_active(), active, "state timer");
  }

  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let test_actor = spec.test_actor();
  let cell: Arc<OnceLock<Machine>> = Arc::new(OnceLock::new());
  let handler_cell = Arc::clone(&cell);
  let fsm_ref = TestFsmRef::new(spec.system_mut(), move |context| {
    let test_actor = test_actor.clone();
    let handler_cell = Arc::clone(&handler_cell);
    let mut fsm: Fsm<&'static str, ()> = Fsm::new(context);
    fsm.start_with("not-started", ());
    fsm.when(
      "not-started",
      |_context: &mut ActorContext<'_>, _view: &FsmView<&'static str>, event: &Message, _: &()| {
        let Some(received) = word(event) else {
          return Ok(None);
        };
        match received {
          | "start" => Ok(Some(FsmState::goto("started").replying("starting"))),
          | _ => Ok(None),
        }
      },
    );
    fsm.when_with_state_timeout(
      "started",
      Some(Duration::from_secs(10)),
      |_context: &mut ActorContext<'_>, _view: &FsmView<&'static str>, event: &Message, _: &()| {
        let Some(received) = word(event) else {
          return Ok(None);
        };
        match received {
          | "stop" => Ok(Some(FsmState::stop())),
          | _ => Ok(None),
        }
      },
    );
    fsm.on_transition_with_view(|_context, view, from, to| {
      if (*from, *to) == ("not-started", "started") {
        for timer in TIMER_NAMES {
          view.start_single_timer(timer, Message::new(()), Duration::from_secs(10))?;
        }
      }
      Ok(())
    });
    fsm.on_termination(move |_context, _reason, _state, _data| {
      let fsm = handler_cell.get().expect("the reference exists before the machine stops");
      check_timers_active(fsm, false);
      test_actor.tell("stopped", test_actor.clone());
    });
    fsm
  });
  let fsm = cell.get_or_init(|| fsm_ref);

  check_timers_active(fsm, false);

  fsm.tell("start", spec.test_actor());
  spec.expect_msg_within(Duration::from_secs(1), &"starting");
  let sentinel = fsm.send_sentinel();
  spec.await_cond(|| fsm.processed_sequence() >= sentinel, SETTLE_MAX);
  check_timers_active(fsm, true);

  fsm.tell("stop", spec.test_actor());
  spec.expect_msg_within(Duration::from_secs(1), &"stopped");
  spec.terminate();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum LockState {
  Locked,
  Open,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CodeState {
  so_far: String,
  code: String,
}

#[derive(Clone, Copy, Debug)]
struct Hello;

#[derive(Clone, Copy, Debug)]
struct Bye;

struct LockLatches {
  unlocked: TestLatch,
  locked: TestLatch,
  unhandled: TestLatch,
  terminated: TestLatch,
  transition: TestLatch,
  initial_state: TestLatch,
  transition_callback: TestLatch,
}

impl LockLatches {
  fn new(spec: &FraktorSpec) -> Self {
    let settings = spec.test_kit_settings();
    Self {
      unlocked: TestLatch::new(1, settings),
      locked: TestLatch::new(1, settings),
      unhandled: TestLatch::new(1, settings),
      terminated: TestLatch::new(1, settings),
      transition: TestLatch::new(1, settings),
      initial_state: TestLatch::new(1, settings),
      transition_callback: TestLatch::new(1, settings),
    }
  }
}

struct TransitionTester {
  initial_state: TestLatch,
  transition_callback: TestLatch,
}

impl Actor for TransitionTester {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Transition<LockState>>().is_some() {
      self.transition_callback.open();
      return Ok(());
    }
    if let Some(current) = message.downcast_ref::<CurrentState<LockState>>() {
      if current.state == LockState::Locked {
        self.initial_state.open();
      }
    };
    Ok(())
  }
}

struct LockTester {
  lock: ActorRef,
  answer_latch: TestLatch,
}

impl Actor for LockTester {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<Hello>().is_some() {
      self.lock.tell("hello", context.self_ref());
    } else if word(&message) == Some("world") {
      self.answer_latch.open();
    } else if message.downcast_ref::<Bye>().is_some() {
      self.lock.tell("bye", context.self_ref());
    };
    Ok(())
  }
}

// "unlock the lock" (`:120-169`)
#[test]
fn unlocks_the_lock() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let timeout = Duration::from_secs(2);
  let latches = Arc::new(LockLatches::new(&spec));

  let lock_latches = Arc::clone(&latches);
  let lock = spec.system_mut().actor_of(Props::with_context(move |context| {
    let latches = Arc::clone(&lock_latches);
    let mut fsm: Fsm<LockState, CodeState> = Fsm::new(context);
    fsm.start_with(LockState::Locked, CodeState { so_far: String::new(), code: String::from("33221") });
    let unlocked = latches.unlocked.clone();
    fsm.when(
      LockState::Locked,
      move |_context: &mut ActorContext<'_>, _view: &FsmView<LockState>, event: &Message, data: &CodeState| {
        if let Some(&digit) = event.downcast_ref::<char>() {
          let mut next = data.so_far.clone();
          next.push(digit);
          if next.len() < data.code.len() {
            return Ok(Some(FsmState::stay().using(CodeState { so_far: next, code: data.code.clone() })));
          }
          if next == data.code {
            unlocked.open();
            return Ok(Some(
              FsmState::goto(LockState::Open)
                .using(CodeState { so_far: String::new(), code: data.code.clone() })
                .for_max(FsmTimeout::After(Duration::from_secs(1))),
            ));
          }
          return Ok(Some(FsmState::stay().using(CodeState { so_far: String::new(), code: data.code.clone() })));
        }
        let Some(received) = word(event) else {
          return Ok(None);
        };
        match received {
          | "hello" => Ok(Some(FsmState::stay().replying("world"))),
          | "bye" => Ok(Some(FsmState::stop_with_reason(FsmStopReason::Shutdown))),
          | _ => Ok(None),
        }
      },
    );
    let locked = latches.locked.clone();
    fsm.when(
      LockState::Open,
      move |_context: &mut ActorContext<'_>, _view: &FsmView<LockState>, event: &Message, _data: &CodeState| {
        if event.downcast_ref::<StateTimeout>().is_some() {
          locked.open();
          return Ok(Some(FsmState::goto(LockState::Locked)));
        }
        Ok(None)
      },
    );
    let unhandled = latches.unhandled.clone();
    fsm.when_unhandled(
      move |_context: &mut ActorContext<'_>, _view: &FsmView<LockState>, _event: &Message, _data: &CodeState| {
        unhandled.open();
        Ok(None)
      },
    );
    let transition = latches.transition.clone();
    fsm.on_transition(move |_context, from, to| {
      if (*from, *to) == (LockState::Locked, LockState::Open) {
        transition.open();
      }
    });
    let terminated = latches.terminated.clone();
    fsm.on_termination(move |_context, reason, state, _data| {
      if matches!(reason, FsmStopReason::Shutdown) && *state == LockState::Locked {
        terminated.open();
      }
    });
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  }));

  let initial_state = latches.initial_state.clone();
  let transition_callback = latches.transition_callback.clone();
  let transition_tester = spec.system_mut().actor_of(Props::new(move || TransitionTester {
    initial_state: initial_state.clone(),
    transition_callback: transition_callback.clone(),
  }));

  let sender = spec.test_actor();
  lock.tell(SubscribeTransitionCallBack(transition_tester), sender.clone());
  latches.initial_state.ready(spec.system(), timeout);

  for digit in ['3', '3', '2', '2', '1'] {
    lock.tell(digit, sender.clone());
  }

  latches.unlocked.ready(spec.system(), timeout);
  latches.transition.ready(spec.system(), timeout);
  latches.transition_callback.ready(spec.system(), timeout);
  latches.locked.ready(spec.system(), timeout);

  let warning = EventFilter::warning().start("unhandled event").with_occurrences(1);
  spec.intercept(&warning, |spec| {
    lock.tell("not_handled", sender.clone());
    latches.unhandled.ready(spec.system(), timeout);
  });

  let answer_latch = TestLatch::new(1, spec.test_kit_settings());
  let tester_lock = lock.clone();
  let tester_answer = answer_latch.clone();
  let tester = spec
    .system_mut()
    .actor_of(Props::new(move || LockTester { lock: tester_lock.clone(), answer_latch: tester_answer.clone() }));
  tester.tell(Hello, sender.clone());
  answer_latch.ready(spec.system(), timeout);

  tester.tell(Bye, sender);
  latches.terminated.ready(spec.system(), timeout);
  spec.terminate();
}

// "log termination" (`:171-187`)
#[test]
fn logs_termination() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = TestFsmRef::new(spec.system_mut(), |context| {
    let mut fsm: Fsm<i32, ()> = Fsm::new(context);
    fsm.with_state_display();
    fsm.start_with(1, ());
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _: &()| {
      let Some(received) = word(event) else {
        return Ok(None);
      };
      match received {
        | "go" => Ok(Some(FsmState::goto(2))),
        | _ => Ok(None),
      }
    });
    fsm
  });
  let name = fsm.actor_ref().path().to_string();
  let filter = EventFilter::error().with_message("Next state 2 does not exist").with_occurrences(1);
  let mut probe = TestProbe::new(spec.system_mut());
  spec.intercept(&filter, |spec| {
    let _ = spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<LoggingError>());
    fsm.tell("go", spec.test_actor());
    let expected_name = name.clone();
    let found = probe.fish_for_message(Duration::from_secs(1), |message| {
      message.downcast_ref::<LoggingError>().is_some_and(|error| {
        error.log_source() == expected_name && error.message() == Some("Next state 2 does not exist")
      })
    });
    assert!(found.downcast_ref::<LoggingError>().is_some(), "expected LoggingError from {name}");
    let _ = spec.system().event_stream().unsubscribe(Some(probe.ref_handle()), EventClass::of::<LoggingError>());
  });
  spec.terminate();
}

// "allow cancelling stateTimeout by issuing forMax(Duration.Inf)" (`:354-386`)
#[test]
fn allows_cancelling_state_timeout_by_issuing_for_max_infinite() {
  const OVERRIDE_TIMEOUT_TO_INF: &str = "override-timeout-to-inf";

  let mut spec = FraktorSpec::new("fsmEvent");
  let mut probe = TestProbe::new(spec.system_mut());
  let probe_ref = probe.ref_handle();

  let fsm = spec.system_mut().actor_of(Props::with_context(move |context| {
    let probe_ref = probe_ref.clone();
    let mut fsm: Fsm<&'static str, &'static str> = Fsm::new(context);
    fsm.start_with("init", "");
    fsm.when_with_state_timeout(
      "init",
      Some(Duration::from_millis(300)),
      move |context: &mut ActorContext<'_>, _view: &FsmView<&'static str>, event: &Message, _: &&'static str| {
        if event.downcast_ref::<StateTimeout>().is_some() {
          probe_ref.tell(StateTimeout, context.self_ref());
          return Ok(Some(FsmState::stay()));
        }
        if word(event) == Some(OVERRIDE_TIMEOUT_TO_INF) {
          probe_ref.tell(OVERRIDE_TIMEOUT_TO_INF, context.self_ref());
          return Ok(Some(FsmState::stay().for_max(FsmTimeout::Infinite)));
        }
        Ok(None)
      },
    );
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  }));

  let _ = probe.expect_msg_type::<StateTimeout>();

  fsm.tell(OVERRIDE_TIMEOUT_TO_INF, spec.test_actor());
  probe.expect_msg(&OVERRIDE_TIMEOUT_TO_INF);
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  spec.terminate();
}

/// The data of the original's `LoggingFSM[Int, Null]`: Scala's `Null`,
/// whose single value `null` prints as `null`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Null;

impl fmt::Display for Null {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("null")
  }
}

/// Receives the next message of the test actor within `max`, as one step
/// of the original's `expectMsg` and `expectMsgPF`.
fn receive_one(spec: &mut FraktorSpec, max: Duration) -> Message {
  spec.test_kit_mut().receive_n(1, max).remove(0).message().clone()
}

/// Returns the line of a debug event whose source is `name` and whose
/// class is `class`, as the original matches `Logging.Debug(name, fsmClass, _)`.
fn debug_line(message: &Message, name: &str, class: Option<ActorLogClass>) -> String {
  let event = message.downcast_ref::<Debug>().unwrap_or_else(|| panic!("a debug event, got {message:?}"));
  assert_eq!(event.log_source(), name);
  assert_eq!(event.actor_log_class(), class);
  event.message().expect("the event carries a message").to_string()
}

// "log events and transitions if asked to do so" (`:263-313`)
//
// The original's `TestActorRef` handles a tell before the next line runs;
// the port's lines come in the same order through the test actor's
// mailbox. `FSM.Shutdown` is sent with its `Display`, the port's form of
// a message whose `toString` a log line prints.
#[test]
fn logs_events_and_transitions_if_asked_to_do_so() {
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Debug))
    .and(DebugSettings::defaults().with_fsm(true));
  let mut spec = FraktorSpec::with_setup("fsmEvent", setup);
  let filter = EventFilter::debug().with_occurrences(5);
  spec.intercept(&filter, |spec| {
    let test_actor = spec.test_actor();
    let fsm = TestFsmRef::new(spec.system_mut(), move |context| {
      let test_actor = test_actor.clone();
      let mut fsm: Fsm<i32, Null> = Fsm::new(context);
      fsm.enable_logging_fsm();
      fsm.with_state_display();
      fsm.with_data_display();
      fsm.start_with(1, Null);
      fsm.when(1, |_context: &mut ActorContext<'_>, view: &FsmView<i32>, event: &Message, _: &Null| {
        let Some(received) = word(event) else {
          return Ok(None);
        };
        match received {
          | "go" => {
            view.start_single_timer(
              "t",
              Message::with_display(FsmStopReason::Shutdown),
              Duration::from_millis(1500),
            )?;
            Ok(Some(FsmState::goto(2)))
          },
          | _ => Ok(None),
        }
      });
      fsm.when(2, |_context: &mut ActorContext<'_>, view: &FsmView<i32>, event: &Message, _: &Null| {
        let Some(received) = word(event) else {
          return Ok(None);
        };
        match received {
          | "stop" => {
            view.cancel_timer("t");
            Ok(Some(FsmState::stop()))
          },
          | _ => Ok(None),
        }
      });
      fsm.on_termination(move |_context, reason, _, _| {
        test_actor.tell(Reason::of(reason), test_actor.clone());
      });
      fsm
    });
    let name = fsm.actor_ref().path().to_string();
    let fsm_class = Some(ActorLogClass::of::<Fsm<i32, Null>>());
    assert!(spec.system().event_stream().subscribe(Some(spec.test_actor()), EventClass::of::<Debug>()));

    fsm.tell("go", spec.test_actor());
    let line = debug_line(&receive_one(spec, Duration::from_secs(1)), &name, fsm_class);
    assert!(line.starts_with("processing Event(go,null) from Actor["), "{line}");
    let line = debug_line(&receive_one(spec, Duration::from_secs(1)), &name, fsm_class);
    assert_eq!(line, "setting timer 't'/1500 milliseconds: Shutdown");
    let line = debug_line(&receive_one(spec, Duration::from_secs(1)), &name, fsm_class);
    assert_eq!(line, "transition 1 -> 2");

    fsm.tell("stop", spec.test_actor());
    let line = debug_line(&receive_one(spec, Duration::from_secs(1)), &name, fsm_class);
    assert!(line.starts_with("processing Event(stop,null) from Actor["), "{line}");
    // `expectMsgAllOf`: the cancel line and the stop reason, in either order.
    let mut cancel_seen = false;
    let mut normal_seen = false;
    for _ in 0..2 {
      let message = receive_one(spec, Duration::from_secs(1));
      match message.downcast_ref::<Reason>() {
        | Some(reason) => {
          assert_eq!(reason, &Reason::Normal);
          normal_seen = true;
        },
        | None => {
          assert_eq!(debug_line(&message, &name, fsm_class), "canceling timer 't'");
          cancel_seen = true;
        },
      }
    }
    assert!(cancel_seen && normal_seen);
    spec.test_kit_mut().expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
    spec.system().event_stream().unsubscribe(Some(spec.test_actor()), EventClass::of::<Debug>());
  });
  spec.terminate();
}

// "fill rolling event log and hand it out" (`:315-333`)
//
// The original's subclass calls `getLog` on itself; the port's state
// function keeps the handle `with_log_depth` returns, which reads the same
// log.
#[test]
fn fills_rolling_event_log_and_hands_it_out() {
  type Entries = Vec<FsmLogEntry<i32, i32>>;

  fn as_tuples(entries: &Entries) -> Vec<(i32, i32, &'static str)> {
    entries
      .iter()
      .map(|entry| (*entry.state_name(), *entry.state_data(), word(entry.event()).expect("a text event")))
      .collect()
  }

  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsmref = TestFsmRef::new(spec.system_mut(), |context| {
    let mut fsm: Fsm<i32, i32> = Fsm::new(context);
    let log = fsm.with_log_depth(3);
    fsm.start_with(1, 0);
    fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, count: &i32| {
      let Some(received) = word(event) else {
        return Ok(None);
      };
      match received {
        | "count" => Ok(Some(FsmState::stay().using(*count + 1))),
        | "log" => Ok(Some(FsmState::stay().replying(log.get_log()))),
        | _ => Ok(None),
      }
    });
    fsm
  });

  fsmref.tell("log", spec.test_actor());
  let entries: Entries = spec.expect_msg_type();
  assert_eq!(as_tuples(&entries), vec![(1, 0, "log")]);
  fsmref.tell("count", spec.test_actor());
  fsmref.tell("log", spec.test_actor());
  let entries: Entries = spec.expect_msg_type();
  assert_eq!(as_tuples(&entries), vec![(1, 0, "log"), (1, 0, "count"), (1, 1, "log")]);
  fsmref.tell("count", spec.test_actor());
  fsmref.tell("log", spec.test_actor());
  let entries: Entries = spec.expect_msg_type();
  assert_eq!(as_tuples(&entries), vec![(1, 1, "log"), (1, 1, "count"), (1, 2, "log")]);
  spec.terminate();
}

// "allow transforming of state results" (`:335-352`)
//
// The original's `andThen` is the partial function `{ case _ => goto(1) }`;
// the port's is a total function, which here replaces every answer.
#[test]
fn allows_transforming_of_state_results() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsmref = spec.system_mut().actor_of(Props::with_context(|context| {
    let mut fsm: Fsm<i32, i32> = Fsm::new(context);
    fsm.start_with(0, 0);
    fsm.when(
      0,
      Fsm::transform(|_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _: &i32| {
        let Some(received) = word(event) else {
          return Ok(None);
        };
        match received {
          | "go" => Ok(Some(FsmState::stay())),
          | _ => Ok(None),
        }
      })
      .using(|_state| FsmState::goto(1)),
    );
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| {
      Ok(Some(FsmState::stay()))
    });
    fsm
  }));
  fsmref.tell(SubscribeTransitionCallBack(spec.test_actor()), spec.test_actor());
  fsmref.tell("go", spec.test_actor());
  let current: CurrentState<i32> = spec.expect_msg_type();
  assert_eq!((current.fsm, current.state), (fsmref.clone(), 0));
  let transition: Transition<i32> = spec.expect_msg_type();
  assert_eq!((transition.fsm, transition.from, transition.to), (fsmref, 0, 1));
  spec.terminate();
}
